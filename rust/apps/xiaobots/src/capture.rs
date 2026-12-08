//! Lossy recording observers and serialization live outside scheduler workers.
//! Exact invocation output IDs join publications to their consumed input IDs.
use crate::{
    Result,
    contracts::*,
    deployment::*,
    registry::{id_string, topic},
};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst},
    mpsc,
};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use xiaobots_data::*;
use xiaobots_runtime::{Bus, Envelope, InvocationRecord};

#[derive(Clone, Debug)]
pub struct CaptureConfig {
    pub observer_capacity: usize,
    pub image_observer_capacity: usize,
    pub invocation_queue_capacity: usize,
    pub max_batch_invocations: usize,
    pub max_batch_message_ids: usize,
    pub max_batch_bytes: usize,
    pub max_pending_records: usize,
    pub max_pending_bytes: usize,
    pub max_lineage_entries: usize,
    pub max_lineage_bytes: usize,
    pub drain_per_topic: usize,
}
impl Default for CaptureConfig {
    fn default() -> Self {
        Self {
            observer_capacity: 128,
            image_observer_capacity: 2,
            invocation_queue_capacity: 32,
            max_batch_invocations: 512,
            max_batch_message_ids: 8192,
            max_batch_bytes: 2 * 1024 * 1024,
            max_pending_records: 4096,
            max_pending_bytes: 128 * 1024 * 1024,
            max_lineage_entries: 8192,
            max_lineage_bytes: 16 * 1024 * 1024,
            drain_per_topic: 32,
        }
    }
}
impl CaptureConfig {
    fn validate(&self) -> Result<()> {
        if [
            self.observer_capacity,
            self.image_observer_capacity,
            self.invocation_queue_capacity,
            self.max_batch_invocations,
            self.max_batch_message_ids,
            self.max_batch_bytes,
            self.max_pending_records,
            self.max_pending_bytes,
            self.max_lineage_entries,
            self.max_lineage_bytes,
            self.drain_per_topic,
        ]
        .contains(&0)
        {
            return Err("capture bounds must be positive".into());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CaptureSubmission {
    Accepted,
    Empty,
    DroppedFull,
    RejectedOversize,
    Closed,
    Failed,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct CaptureReport {
    pub submitted_invocations: u64,
    pub recorded_invocations: u64,
    pub submission_drops: u64,
    pub captured_publications: u64,
    pub observer_drops: BTreeMap<String, u64>,
    pub camera_drops: BTreeMap<String, u64>,
    pub camera_errors: BTreeMap<String, String>,
    pub lifecycle_publications: u64,
    pub missing_lineage: u64,
    pub lineage_evictions: u64,
    pub recorder_rejections: u64,
}
#[derive(Default)]
struct Shared {
    closed: AtomicBool,
    failed: AtomicBool,
    in_flight: AtomicUsize,
    now: AtomicU64,
    submitted: AtomicU64,
    dropped: AtomicU64,
}
struct Batch {
    invocations: Vec<InvocationRecord>,
    submitted_ns: u64,
}

/// Only bounded queue submission occurs on the scheduler thread. Call finish
/// after runtime shutdown and its final take_records/submit.
pub struct CaptureWorker {
    sender: mpsc::SyncSender<Batch>,
    shared: Arc<Shared>,
    worker: Option<JoinHandle<Result<CaptureReport>>>,
    config: CaptureConfig,
}
impl CaptureWorker {
    pub fn start(bus: &Bus, d: &Deployment, producer: RecorderProducer) -> Result<Self> {
        Self::start_with_config(bus, d, producer, CaptureConfig::default())
    }
    pub fn start_with_config(
        bus: &Bus,
        d: &Deployment,
        producer: RecorderProducer,
        config: CaptureConfig,
    ) -> Result<Self> {
        config.validate()?;
        let mut pump = Pump::new(bus, d, producer.clone(), config.clone())?;
        let (sender, receiver) = mpsc::sync_channel(config.invocation_queue_capacity);
        let shared = Arc::new(Shared::default());
        let worker_shared = shared.clone();
        let worker = thread::Builder::new()
            .name("xiaobots-capture".into())
            .spawn(move || {
                let result = pump.run(receiver, &worker_shared);
                if let Err(error) = &result {
                    worker_shared.failed.store(true, SeqCst);
                    pump.gap(
                        None,
                        1,
                        format!("capture worker failed: {error}"),
                        worker_shared.now.load(SeqCst),
                    );
                }
                result
            })?;
        Ok(Self {
            sender,
            shared,
            worker: Some(worker),
            config,
        })
    }
    /// Checks only count/size bounds and moves the batch. No JSON conversion,
    /// observer draining, image copy, disk or socket operation happens here.
    pub fn submit(&self, invocations: Vec<InvocationRecord>, now: u64) -> CaptureSubmission {
        self.shared.now.fetch_max(now, SeqCst);
        if self.shared.failed.load(SeqCst) {
            return CaptureSubmission::Failed;
        }
        if self.shared.closed.load(SeqCst) {
            return CaptureSubmission::Closed;
        }
        if invocations.is_empty() {
            return CaptureSubmission::Empty;
        }
        self.shared.in_flight.fetch_add(1, SeqCst);
        let count = invocations.len() as u64;
        let outcome = if self.shared.closed.load(SeqCst) {
            CaptureSubmission::Closed
        } else if !within_batch_bounds(&invocations, &self.config) {
            self.shared.dropped.fetch_add(count, SeqCst);
            CaptureSubmission::RejectedOversize
        } else {
            match self.sender.try_send(Batch {
                invocations,
                submitted_ns: now,
            }) {
                Ok(()) => {
                    self.shared.submitted.fetch_add(count, SeqCst);
                    CaptureSubmission::Accepted
                }
                Err(mpsc::TrySendError::Full(_)) => {
                    self.shared.dropped.fetch_add(count, SeqCst);
                    CaptureSubmission::DroppedFull
                }
                Err(mpsc::TrySendError::Disconnected(_)) => CaptureSubmission::Failed,
            }
        };
        self.shared.in_flight.fetch_sub(1, SeqCst);
        outcome
    }
    pub fn finish(mut self, now: u64) -> Result<CaptureReport> {
        self.shared.now.fetch_max(now, SeqCst);
        self.join()
    }
    fn join(&mut self) -> Result<CaptureReport> {
        self.shared.closed.store(true, SeqCst);
        self.worker
            .take()
            .ok_or("capture worker already finished")?
            .join()
            .map_err(|_| crate::Error::from("capture worker panicked"))?
    }
}
impl Drop for CaptureWorker {
    fn drop(&mut self) {
        if self.worker.is_some() {
            let _ = self.join();
        }
    }
}
fn within_batch_bounds(records: &[InvocationRecord], config: &CaptureConfig) -> bool {
    if records.len() > config.max_batch_invocations {
        return false;
    }
    let mut ids = 0usize;
    let mut bytes = 0usize;
    for record in records {
        ids = ids
            .saturating_add(record.input_ids.len())
            .saturating_add(record.output_ids.len());
        if ids > config.max_batch_message_ids {
            return false;
        }
        bytes = bytes
            .saturating_add(record.component.len())
            .saturating_add(record.error.as_ref().map_or(0, String::len))
            .saturating_add(128);
        for id in record.input_ids.iter().chain(&record.output_ids) {
            bytes = bytes
                .saturating_add(id.source.len())
                .saturating_add(id.topic.len())
                .saturating_add(32);
        }
        if ids > config.max_batch_message_ids || bytes > config.max_batch_bytes {
            return false;
        }
    }
    true
}

struct Pending {
    source: String,
    record: Record,
    retained_bytes: usize,
}
struct DrainResult {
    records: Vec<Pending>,
    dropped: u64,
}
struct Drain {
    topic: String,
    poll: Box<dyn FnMut() -> Result<DrainResult> + Send>,
}
struct Lineage {
    inputs: Arc<Vec<String>>,
    replay_outputs: Option<Arc<Vec<xiaobots_runtime::MessageId>>>,
    retained_bytes: usize,
}
struct Pump {
    drains: Vec<Drain>,
    producer: RecorderProducer,
    config: CaptureConfig,
    lineage: BTreeMap<String, Lineage>,
    lineage_bytes: usize,
    pending: VecDeque<Pending>,
    pending_bytes: usize,
    report: CaptureReport,
    gap_sequence: u64,
    seen_submission_drops: u64,
    lifecycle_outputs: BTreeMap<(String, String), MessageType>,
    camera_status_topics: BTreeMap<String, String>,
    camera_drop_totals: BTreeMap<String, u64>,
    replay_sources: std::collections::BTreeSet<String>,
    replay_parent: Option<crate::replay::ReplayParent>,
}
impl Pump {
    fn new(
        bus: &Bus,
        d: &Deployment,
        producer: RecorderProducer,
        config: CaptureConfig,
    ) -> Result<Self> {
        let mut p = Self {
            drains: vec![],
            producer,
            config,
            lineage: BTreeMap::new(),
            lineage_bytes: 0,
            pending: VecDeque::new(),
            pending_bytes: 0,
            report: CaptureReport::default(),
            gap_sequence: 0,
            seen_submission_drops: 0,
            lifecycle_outputs: BTreeMap::new(),
            camera_status_topics: BTreeMap::new(),
            camera_drop_totals: BTreeMap::new(),
            replay_sources: d
                .components
                .iter()
                .filter(|c| c.component == "source.replay")
                .map(|c| c.name.clone())
                .collect(),
            replay_parent: if d.mode == ExecutionMode::Replay {
                Some(crate::replay::ReplayParent {
                    session_id: d
                        .metadata
                        .get("parent_session_id")
                        .cloned()
                        .ok_or("replay parent session absent")?,
                    manifest_sha256: d
                        .metadata
                        .get("parent_manifest_sha256")
                        .cloned()
                        .ok_or("replay parent manifest hash absent")?,
                    mcap_sha256: d
                        .metadata
                        .get("parent_mcap_sha256")
                        .cloned()
                        .ok_or("replay parent MCAP hash absent")?,
                })
            } else {
                None
            },
        };
        for component in &d.components {
            let lifecycle_source = format!("{}:lifecycle", component.name);
            if component.component == "source.v4l2" {
                let status = component.output("status")?;
                let image = component.output("image")?;
                p.camera_status_topics.insert(status.into(), image.into());
                p.lifecycle_outputs
                    .insert((status.into(), lifecycle_source), MessageType::Json);
            } else if matches!(
                component.component.as_str(),
                "gateway.jetcar_manual" | "gateway.jetcar_calibrated"
            ) {
                for port in ["feedback", "authority"] {
                    if let Some(name) = component.outputs.get(port) {
                        let kind = d.topic(name)?.message_type;
                        if matches!(kind, MessageType::JetcarFeedback | MessageType::Authority) {
                            p.lifecycle_outputs
                                .insert((name.clone(), lifecycle_source.clone()), kind);
                        }
                    }
                }
            }
        }
        for t in &d.topics {
            match t.message_type {
                MessageType::Image => {
                    p.add::<ImagePayload>(bus, d, &t.name, true, |v| Ok(Payload::Image(v.clone())))?
                }
                MessageType::Candidate => p.add::<Candidate>(bus, d, &t.name, false, |v| {
                    Ok(Payload::Action(action(
                        v,
                        ActionStage::Candidate,
                        v.origin_ns,
                    )))
                })?,
                MessageType::Selected => p.add::<SelectedAction>(bus, d, &t.name, false, |v| {
                    let mut sample = action(&v.candidate, v.stage, v.decision_ns);
                    sample.candidate_message_id = v.candidate_message_id.as_ref().map(id_string);
                    if let Some(id) = &v.command_id {
                        sample.command_id = id.clone();
                    }
                    Ok(Payload::Action(sample))
                })?,
                MessageType::Authority => p.add::<Authority>(bus, d, &t.name, false, |v| {
                    Ok(Payload::Authority(AuthorityEvent {
                        generation: v.generation,
                        source: Some(v.selected_source.clone()),
                        armed: v.armed,
                        reason: v.reason.clone(),
                    }))
                })?,
                MessageType::Observation => p.add_json::<Observation>(bus, d, &t.name)?,
                MessageType::Scene => p.add_json::<Scene>(bus, d, &t.name)?,
                MessageType::State => p.add_json::<StateEstimate>(bus, d, &t.name)?,
                MessageType::Trajectory => p.add_json::<Trajectory>(bus, d, &t.name)?,
                MessageType::Operator => p.add_json::<OperatorState>(bus, d, &t.name)?,
                MessageType::JetcarFeedback => {
                    p.add_json::<crate::robot::FeedbackMessage>(bus, d, &t.name)?
                }
                MessageType::JetcarControl => {
                    p.add::<crate::robot::ControlMessage>(bus, d, &t.name, false, |v| {
                        let mut sample =
                            action(&v.candidate, ActionStage::Candidate, v.candidate.origin_ns);
                        // Preserve the exact bus message identity used by the
                        // gateway while retaining controller state and feedback
                        // diagnostics outside the normalized action values.
                        sample.diagnostics = Some(serde_json::to_value(v)?);
                        Ok(Payload::Action(sample))
                    })?
                }
                MessageType::Json => p.add_json::<Value>(bus, d, &t.name)?,
            }
        }
        Ok(p)
    }
    fn add_json<T: Send + Sync + Serialize + 'static>(
        &mut self,
        bus: &Bus,
        d: &Deployment,
        name: &str,
    ) -> Result<()> {
        self.add::<T>(bus, d, name, false, |v| {
            Ok(Payload::Json(serde_json::to_value(v)?))
        })
    }
    fn add<T: Send + Sync + 'static>(
        &mut self,
        bus: &Bus,
        d: &Deployment,
        name: &str,
        image: bool,
        encode: impl Fn(&T) -> Result<Payload> + Send + 'static,
    ) -> Result<()> {
        let capacity = if image {
            self.config.image_observer_capacity
        } else {
            self.config.observer_capacity
        };
        let mut subscriber = topic::<T>(bus, d, name)?.subscribe_observer(capacity)?;
        let limit = self.config.drain_per_topic;
        let mut previous_drops = 0;
        self.drains.push(Drain {
            topic: name.into(),
            poll: Box::new(move || {
                let mut records = Vec::new();
                for _ in 0..limit {
                    let Some(envelope) = subscriber.try_recv()? else {
                        break;
                    };
                    // The bus synchronously fans out at published_time_ns. That is
                    // inbox receipt time; observer-worker delay is not sensor age.
                    let mut meta = metadata(&envelope);
                    let payload = encode(&envelope.value)?;
                    if let Payload::Image(image) = &payload
                        && let Some(domain) = image.capture_metadata.get("source_clock_domain")
                        && domain != "host_monotonic"
                    {
                        meta.clock_domain = domain.clone();
                        meta.source_ns = image
                            .capture_metadata
                            .get("source_clock_ns")
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(0);
                    }
                    let record = Record { meta, payload };
                    let retained_bytes =
                        serde_json::to_vec(&record)?
                            .len()
                            .saturating_add(match &record.payload {
                                Payload::Image(image) => image.bytes.len(),
                                _ => 0,
                            });
                    records.push(Pending {
                        source: envelope.id.source.clone(),
                        record,
                        retained_bytes,
                    });
                }
                // Poll counters even when no message follows an overflow. Sequence
                // gaps alone miss dropped tails and entirely dropped streams.
                let stats = subscriber.stats()?;
                let total = stats.dropped.saturating_add(stats.superseded);
                let dropped = total.saturating_sub(previous_drops);
                previous_drops = total;
                Ok(DrainResult { records, dropped })
            }),
        });
        Ok(())
    }
    fn run(&mut self, receiver: mpsc::Receiver<Batch>, shared: &Shared) -> Result<CaptureReport> {
        loop {
            // A bounded number of batches prevents observer starvation.
            for _ in 0..32 {
                match receiver.try_recv() {
                    Ok(batch) => self.invocations(batch)?,
                    Err(mpsc::TryRecvError::Empty | mpsc::TryRecvError::Disconnected) => break,
                }
            }
            let now = shared.now.load(SeqCst);
            self.submission_gaps(shared, now);
            self.drain(now)?;
            self.resolve();
            if shared.closed.load(SeqCst) && shared.in_flight.load(SeqCst) == 0 {
                // No publishers may still be running when finish is called.
                match receiver.try_recv() {
                    Ok(batch) => {
                        self.invocations(batch)?;
                        continue;
                    }
                    Err(mpsc::TryRecvError::Empty | mpsc::TryRecvError::Disconnected) => {}
                }
                // The earlier drain may have completed before the caller
                // published its final lifecycle messages and closed the worker.
                // Drain again *after observing closed*: finish's contract makes
                // the publishers quiescent at this point, so an empty result
                // now is reliable evidence that no tail remains.
                let now = shared.now.load(SeqCst);
                if self.drain(now)? != 0 {
                    continue;
                }
                self.submission_gaps(shared, now);
                self.resolve();
                while let Some(pending) = self.pending.pop_front() {
                    self.missing(pending, "invocation evidence absent at shutdown", now);
                }
                self.report.submitted_invocations = shared.submitted.load(SeqCst);
                self.report.submission_drops = shared.dropped.load(SeqCst);
                return Ok(self.report.clone());
            }
            match receiver.recv_timeout(Duration::from_millis(2)) {
                Ok(batch) => self.invocations(batch)?,
                Err(mpsc::RecvTimeoutError::Timeout | mpsc::RecvTimeoutError::Disconnected) => {}
            }
        }
    }
    fn invocations(&mut self, batch: Batch) -> Result<()> {
        for invocation in batch.invocations {
            let inputs: Vec<String> = invocation.input_ids.iter().map(id_string).collect();
            let shared_inputs = Arc::new(inputs.clone());
            let replay_outputs = if self.replay_sources.contains(&invocation.component) {
                Some(Arc::new(invocation.output_ids.clone()))
            } else {
                None
            };
            for output in &invocation.output_ids {
                if !invocation.accepted {
                    self.gap(
                        Some(output.topic.clone()),
                        1,
                        "rejected invocation claims a committed output".into(),
                        batch.submitted_ns,
                    );
                    continue;
                }
                let key = id_string(output);
                let outputs = if output.topic == crate::replay::PROVENANCE_TOPIC {
                    replay_outputs.clone()
                } else {
                    None
                };
                let retained_bytes = key
                    .len()
                    .saturating_add(
                        inputs
                            .iter()
                            .map(|s| s.len().saturating_add(32))
                            .sum::<usize>(),
                    )
                    .saturating_add(64)
                    .saturating_add(outputs.as_ref().map_or(0, |ids| {
                        ids.iter()
                            .map(|id| id.topic.len() + id.source.len() + 64)
                            .sum()
                    }));
                if retained_bytes > self.config.max_lineage_bytes {
                    self.report.lineage_evictions += 1;
                    self.gap(
                        Some(output.topic.clone()),
                        1,
                        format!("lineage exceeds memory bound: {key}"),
                        batch.submitted_ns,
                    );
                    continue;
                }
                if let Some(previous) = self.lineage.remove(&key) {
                    self.lineage_bytes = self.lineage_bytes.saturating_sub(previous.retained_bytes);
                    self.gap(
                        Some(output.topic.clone()),
                        1,
                        format!("duplicate invocation output evidence: {key}"),
                        batch.submitted_ns,
                    );
                }
                while self.lineage.len() >= self.config.max_lineage_entries
                    || self.lineage_bytes.saturating_add(retained_bytes)
                        > self.config.max_lineage_bytes
                {
                    if let Some((evicted, lineage)) = self.lineage.pop_first() {
                        self.lineage_bytes =
                            self.lineage_bytes.saturating_sub(lineage.retained_bytes);
                        self.report.lineage_evictions += 1;
                        self.gap(
                            None,
                            1,
                            format!("lineage retention limit evicted {evicted}"),
                            batch.submitted_ns,
                        );
                    } else {
                        break;
                    }
                }
                self.lineage_bytes = self.lineage_bytes.saturating_add(retained_bytes);
                self.lineage.insert(
                    key,
                    Lineage {
                        inputs: shared_inputs.clone(),
                        replay_outputs: outputs,
                        retained_bytes,
                    },
                );
            }
            let mut meta = MessageMeta::new(
                format!(
                    "invocation:{}:{}",
                    invocation.component, invocation.invocation_id
                ),
                "/runtime/invocations",
                invocation.scheduled_ns,
            );
            meta.published_ns = invocation.completed_ns;
            meta.received_ns = batch.submitted_ns;
            meta.input_ids = inputs;
            meta.cycle_id = Some(invocation.observation_id.to_string());
            if self.record(Record {
                meta,
                payload: Payload::Json(serde_json::to_value(&invocation)?),
            }) {
                self.report.recorded_invocations += 1;
            }
        }
        Ok(())
    }
    fn drain(&mut self, now: u64) -> Result<usize> {
        let mut count = 0;
        self.resolve();
        for i in 0..self.drains.len() {
            let result = (self.drains[i].poll)()?;
            if result.dropped != 0 {
                let topic = self.drains[i].topic.clone();
                *self.report.observer_drops.entry(topic.clone()).or_default() += result.dropped;
                self.gap(
                    Some(topic),
                    result.dropped,
                    "observer overflow; source-time bounds unavailable".into(),
                    now,
                );
            }
            for pending in result.records {
                count += 1;
                self.camera_evidence(&pending.record, now);
                if self
                    .lifecycle_outputs
                    .contains_key(&(pending.record.meta.topic.clone(), pending.source.clone()))
                {
                    self.lifecycle(pending.record, now);
                    continue;
                }
                let Some(pending) = self.emit_known(pending) else {
                    continue;
                };
                if pending.retained_bytes > self.config.max_pending_bytes {
                    self.missing(pending, "publication exceeds pending-memory bound", now);
                    continue;
                }
                while self.pending.len() >= self.config.max_pending_records
                    || self.pending_bytes.saturating_add(pending.retained_bytes)
                        > self.config.max_pending_bytes
                {
                    if let Some(old) = self.pending.pop_front() {
                        self.pending_bytes = self.pending_bytes.saturating_sub(old.retained_bytes);
                        self.missing(old, "pending lineage retention limit", now);
                    } else {
                        break;
                    }
                }
                self.pending_bytes = self.pending_bytes.saturating_add(pending.retained_bytes);
                self.pending.push_back(pending);
            }
        }
        Ok(count)
    }
    fn resolve(&mut self) {
        let n = self.pending.len();
        for _ in 0..n {
            let Some(pending) = self.pending.pop_front() else {
                break;
            };
            self.pending_bytes = self.pending_bytes.saturating_sub(pending.retained_bytes);
            if let Some(pending) = self.emit_known(pending) {
                self.pending_bytes = self.pending_bytes.saturating_add(pending.retained_bytes);
                self.pending.push_back(pending);
            }
        }
    }
    fn emit_known(&mut self, mut pending: Pending) -> Option<Pending> {
        let Some(lineage) = self.lineage.remove(&pending.record.meta.id) else {
            return Some(pending);
        };
        self.lineage_bytes = self.lineage_bytes.saturating_sub(lineage.retained_bytes);
        if pending.record.meta.topic == crate::replay::PROVENANCE_TOPIC {
            match self.resolve_replay_provenance(&pending, lineage.replay_outputs.as_deref()) {
                Ok(provenance) => {
                    pending.record.meta.input_ids = provenance
                        .mappings
                        .iter()
                        .filter_map(|m| m.replay_message_id.clone())
                        .collect();
                    match serde_json::to_value(provenance) {
                        Ok(value) => pending.record.payload = Payload::Json(value),
                        Err(error) => {
                            let now = pending.record.meta.received_ns;
                            self.missing(
                                pending,
                                &format!("replay provenance serialization failed: {error}"),
                                now,
                            );
                            return None;
                        }
                    }
                    if self.record(pending.record) {
                        self.report.captured_publications += 1;
                    }
                    return None;
                }
                Err(error) => {
                    let now = pending.record.meta.received_ns;
                    self.missing(pending, &format!("invalid replay provenance: {error}"), now);
                    return None;
                }
            }
        }
        pending.record.meta.input_ids = match &pending.record.payload {
            // Stage callbacks may observe newer candidates/ACK feedback. Their
            // invocation trace preserves those snapshots; action labels retain
            // the candidate that actually caused the original decision.
            Payload::Action(action)
                if action.stage != ActionStage::Candidate
                    && action.candidate_message_id.is_some() =>
            {
                action.candidate_message_id.iter().cloned().collect()
            }
            _ => (*lineage.inputs).clone(),
        };
        if self.record(pending.record) {
            self.report.captured_publications += 1;
        }
        None
    }
    fn resolve_replay_provenance(
        &self,
        pending: &Pending,
        outputs: Option<&Vec<xiaobots_runtime::MessageId>>,
    ) -> Result<crate::replay::ReplayProvenance> {
        use crate::replay::{PROVENANCE_SCHEMA, PROVENANCE_TOPIC, ReplayProvenance};
        if !self.replay_sources.contains(&pending.source) {
            return Err("unregistered replay provenance source".into());
        }
        let outputs = outputs.ok_or("accepted invocation output identities absent")?;
        let Payload::Json(value) = &pending.record.payload else {
            return Err("provenance must be JSON".into());
        };
        let mut provenance: ReplayProvenance = serde_json::from_value(value.clone())?;
        if provenance.schema != PROVENANCE_SCHEMA
            || self.replay_parent.as_ref() != Some(&provenance.parent)
            || provenance.mappings.is_empty()
            || provenance.mappings.len() > 32
            || outputs.len() != provenance.mappings.len() + 1
        {
            return Err(
                "provenance schema, parent content identity, or batch count mismatch".into(),
            );
        }
        let last = outputs.last().ok_or("invocation has no outputs")?;
        if last.topic != PROVENANCE_TOPIC || id_string(last) != pending.record.meta.id {
            return Err("provenance is not the invocation's final output".into());
        }
        for (index, mapping) in provenance.mappings.iter_mut().enumerate() {
            let output = &outputs[index];
            if mapping.output_index != index
                || mapping.replay_message_id.is_some()
                || output.source != pending.source
                || output.topic != mapping.original.topic
                || output.topic == PROVENANCE_TOPIC
            {
                return Err("provenance index, topic, or producer mismatch".into());
            }
            mapping.replay_message_id = Some(id_string(output));
        }
        Ok(provenance)
    }
    fn missing(&mut self, pending: Pending, reason: &str, now: u64) {
        self.report.missing_lineage += 1;
        // Do not manufacture [] input_ids for unknown provenance. Preserve the
        // identity/reason as explicit missing evidence and skip the sample.
        self.gap(
            Some(pending.record.meta.topic.clone()),
            1,
            format!("{reason}: {}", pending.record.meta.id),
            now,
        );
    }
    fn lifecycle(&mut self, mut record: Record, now: u64) {
        // Stop hooks execute outside scheduler invocations. The dedicated source
        // is allowed only for declared status/authority outputs, never actions.
        record.meta.cycle_id = Some("component_stop_hook".into());
        let mut meta = MessageMeta::new(
            format!("lifecycle-evidence:{}", record.meta.id),
            "/runtime/lifecycle",
            now,
        );
        meta.cycle_id = Some("component_stop_hook".into());
        self.record(Record {meta,payload:Payload::Json(serde_json::json!({"lineage_kind":"component_stop_hook","runtime_invocation":false,"output_id":record.meta.id}))});
        if self.record(record) {
            self.report.lifecycle_publications += 1;
            self.report.captured_publications += 1;
        }
    }
    fn camera_evidence(&mut self, record: &Record, now: u64) {
        let evidence = match &record.payload {
            Payload::Image(image) => image
                .capture_metadata
                .get("camera_dropped_total")
                .and_then(|v| v.parse::<u64>().ok())
                .map(|count| (record.meta.topic.clone(), count, None)),
            Payload::Json(value) => {
                self.camera_status_topics
                    .get(&record.meta.topic)
                    .and_then(|image_topic| {
                        let count = value
                            .get("camera_dropped_total")
                            .and_then(Value::as_u64)
                            .or_else(|| {
                                Some(
                                    value
                                        .get("dropped_queue")?
                                        .as_u64()?
                                        .saturating_add(
                                            value.get("driver_sequence_gaps")?.as_u64()?,
                                        )
                                        .saturating_add(value.get("invalid_frames")?.as_u64()?),
                                )
                            })?;
                        let error = value
                            .get("error")
                            .and_then(Value::as_str)
                            .map(str::to_string);
                        Some((image_topic.clone(), count, error))
                    })
            }
            _ => None,
        };
        if let Some((topic, total, error)) = evidence {
            let previous = self
                .camera_drop_totals
                .insert(topic.clone(), total)
                .unwrap_or(0);
            if total > previous {
                let delta = total - previous;
                *self.report.camera_drops.entry(topic.clone()).or_default() += delta;
                self.gap(
                    Some(topic.clone()),
                    delta,
                    "camera capture loss; exact source interval unavailable".into(),
                    now,
                );
            } else if total < previous {
                self.gap(
                    Some(topic.clone()),
                    1,
                    "camera loss counter reset; continuity unknown".into(),
                    now,
                );
            }
            if let Some(error) = error
                && self.report.camera_errors.get(&topic) != Some(&error)
            {
                self.report
                    .camera_errors
                    .insert(topic.clone(), error.clone());
                self.gap(Some(topic), 1, format!("camera error: {error}"), now);
            }
        }
    }
    fn submission_gaps(&mut self, shared: &Shared, now: u64) {
        let dropped = shared.dropped.load(SeqCst);
        let delta = dropped.saturating_sub(self.seen_submission_drops);
        self.seen_submission_drops = dropped;
        if delta != 0 {
            self.gap(
                None,
                delta,
                "invocation batch lost; exact source interval unavailable".into(),
                now,
            );
        }
    }
    fn gap(&mut self, topic: Option<String>, count: u64, reason: String, now: u64) {
        self.gap_sequence += 1;
        let mut meta = MessageMeta::new(
            format!("capture-gap:{}", self.gap_sequence),
            "/runtime/collection_gaps",
            now,
        );
        meta.sequence = self.gap_sequence;
        // QueueStats has no timestamp bounds. Conservatively mark the whole
        // session rather than assert an unaffected interval without evidence.
        self.record(Record {
            meta,
            payload: Payload::Gap(Gap {
                start_ns: 0,
                end_ns: u64::MAX,
                topic,
                count,
                reason,
            }),
        });
    }
    fn record(&mut self, record: Record) -> bool {
        if self.producer.try_record(record) == EnqueueOutcome::Accepted {
            true
        } else {
            self.report.recorder_rejections += 1;
            false
        }
    }
}

fn metadata<T>(e: &Envelope<T>) -> MessageMeta {
    let mut meta = MessageMeta::new(id_string(&e.id), &e.id.topic, e.stamp.source_time_ns);
    meta.published_ns = e.stamp.published_time_ns;
    meta.received_ns = e.stamp.published_time_ns;
    meta.sequence = e.id.sequence;
    meta.cycle_id = Some(e.stamp.observation_id.to_string());
    meta
}
fn action(c: &Candidate, stage: ActionStage, decision_ns: u64) -> ActionSample {
    let (contract, values, units) = match c.action {
        GroundAction::SpeedSteering {
            speed_mps,
            steering_rad,
        } => (
            "ground-speed-steering-v1",
            BTreeMap::from([
                ("speed".into(), speed_mps),
                ("steering".into(), steering_rad),
            ]),
            BTreeMap::from([
                ("speed".into(), "m/s".into()),
                ("steering".into(), "rad".into()),
            ]),
        ),
        GroundAction::RawActuators {
            left_permille,
            right_permille,
            servo_us,
        } => (
            "jetcar-raw-actuators-v1",
            BTreeMap::from([
                ("left".into(), f64::from(left_permille)),
                ("right".into(), f64::from(right_permille)),
                ("servo".into(), f64::from(servo_us)),
            ]),
            BTreeMap::from([
                ("left".into(), "permille".into()),
                ("right".into(), "permille".into()),
                ("servo".into(), "us_zero_means_hold".into()),
            ]),
        ),
    };
    ActionSample {
        stage,
        source: c.source.clone(),
        shadow: c.shadow,
        authority_generation: c.authority_generation,
        command_id: format!("{}:{}:{}", c.source, c.authority_generation, c.sequence),
        candidate_message_id: None,
        contract: contract.into(),
        frame: "vehicle".into(),
        units,
        values,
        origin_ns: Some(c.origin_ns),
        decision_ns,
        valid_until_ns: c.valid_until_ns,
        model_revision: c.model_revision.clone(),
        diagnostics: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, path::PathBuf};
    use xiaobots_runtime::{DeliveryPolicy, MessageId, Stamp};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "capture-unit-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, SeqCst)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn deployment() -> Deployment {
        Deployment {
            schema_version: 1,
            name: "test".into(),
            robot: "synthetic".into(),
            mode: ExecutionMode::Simulation,
            actuation_enabled: false,
            groups: vec![],
            components: vec![],
            metadata: BTreeMap::new(),
            topics: vec![TopicConfig {
                name: "/events".into(),
                message_type: MessageType::Json,
                delivery: DeliveryPolicy::Critical { capacity: 1 },
            }],
        }
    }
    fn trace(id: u64, outputs: Vec<MessageId>) -> InvocationRecord {
        InvocationRecord {
            component: "source".into(),
            invocation_id: id,
            observation_id: id,
            input_ids: vec![],
            scheduled_ns: id,
            started_ns: id,
            completed_ns: id,
            output_ids: outputs,
            accepted: true,
            error: None,
        }
    }
    #[test]
    fn observer_dropped_tail_is_recorded_without_rejecting_critical_publish() {
        let temp = Temp::new();
        let recorder = Recorder::start(
            temp.0.join("session"),
            RunManifest::new("tail", "synthetic"),
            RecorderConfig::default(),
        )
        .unwrap();
        let bus = Bus::new();
        let d = deployment();
        let mut pump = Pump::new(
            &bus,
            &d,
            recorder.producer(),
            CaptureConfig {
                observer_capacity: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let topic = topic::<Value>(&bus, &d, "/events").unwrap();
        let first = topic
            .publish("source", Stamp::new(1, 1), Value::from(1))
            .unwrap();
        topic
            .publish("source", Stamp::new(2, 2), Value::from(2))
            .unwrap();
        topic
            .publish("source", Stamp::new(3, 3), Value::from(3))
            .unwrap();
        assert_eq!(topic.rejected_publications().unwrap(), 0);
        assert_eq!(pump.drain(3).unwrap(), 1);
        assert_eq!(pump.report.observer_drops["/events"], 2);
        assert_eq!(pump.drain(3).unwrap(), 0);
        assert_eq!(pump.report.observer_drops["/events"], 2);
        assert_eq!(
            pump.pending.len(),
            1,
            "publication must await invocation evidence"
        );
        pump.invocations(Batch {
            invocations: vec![trace(1, vec![first])],
            submitted_ns: 3,
        })
        .unwrap();
        pump.resolve();
        assert!(pump.pending.is_empty());
        assert_eq!(pump.pending_bytes, 0);
        drop(pump);
        recorder.finish().unwrap();
        let session = Session::open(temp.0.join("session")).unwrap();
        let gap = session
            .records()
            .iter()
            .find_map(|r| {
                if let Payload::Gap(g) = &r.payload {
                    Some(g)
                } else {
                    None
                }
            })
            .unwrap();
        assert_eq!(gap.count, 2);
        assert_eq!(gap.topic.as_deref(), Some("/events"));
        assert_eq!(gap.end_ns, u64::MAX);
        assert_eq!(
            session
                .records()
                .iter()
                .filter(|r| r.meta.topic == "/events")
                .count(),
            1
        );
    }
    #[test]
    fn unknown_lineage_is_explicit_missing_evidence_instead_of_empty_inputs() {
        let temp = Temp::new();
        let recorder = Recorder::start(
            temp.0.join("session"),
            RunManifest::new("unknown", "synthetic"),
            RecorderConfig::default(),
        )
        .unwrap();
        let bus = Bus::new();
        let d = deployment();
        let worker = CaptureWorker::start(&bus, &d, recorder.producer()).unwrap();
        let id = topic::<Value>(&bus, &d, "/events")
            .unwrap()
            .publish("source", Stamp::new(1, 1), Value::from(1))
            .unwrap();
        let report = worker.finish(1).unwrap();
        assert_eq!(report.missing_lineage, 1);
        assert_eq!(report.captured_publications, 0);
        recorder.finish().unwrap();
        let session = Session::open(temp.0.join("session")).unwrap();
        assert!(
            session
                .records()
                .iter()
                .all(|r| r.meta.id != id_string(&id))
        );
        assert!(
            session.records().iter().any(
                |r| matches!(&r.payload,Payload::Gap(g) if g.reason.contains(&id_string(&id)))
            )
        );
    }
    #[test]
    fn oversized_invocation_batch_records_global_loss() {
        let temp = Temp::new();
        let recorder = Recorder::start(
            temp.0.join("session"),
            RunManifest::new("batch", "synthetic"),
            RecorderConfig::default(),
        )
        .unwrap();
        let worker = CaptureWorker::start_with_config(
            &Bus::new(),
            &deployment(),
            recorder.producer(),
            CaptureConfig {
                max_batch_invocations: 1,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            worker.submit(vec![trace(1, vec![]), trace(2, vec![])], 2),
            CaptureSubmission::RejectedOversize
        );
        let report = worker.finish(2).unwrap();
        assert_eq!(report.submission_drops, 2);
        assert_eq!(report.recorded_invocations, 0);
        recorder.finish().unwrap();
        let session = Session::open(temp.0.join("session")).unwrap();
        assert!(
            session
                .records()
                .iter()
                .any(|r| matches!(&r.payload,Payload::Gap(g) if g.count==2&&g.topic.is_none()))
        );
    }
    #[test]
    fn camera_stop_status_records_tail_loss_and_error_without_invocation() {
        let temp = Temp::new();
        let recorder = Recorder::start(
            temp.0.join("session"),
            RunManifest::new("camera-tail", "synthetic"),
            RecorderConfig::default(),
        )
        .unwrap();
        let mut d = deployment();
        d.topics[0].delivery = DeliveryPolicy::Latest;
        d.topics.push(TopicConfig {
            name: "/image".into(),
            message_type: MessageType::Image,
            delivery: DeliveryPolicy::Latest,
        });
        d.components.push(ComponentConfig {
            name: "camera".into(),
            component: "source.v4l2".into(),
            group: "sensors".into(),
            inputs: BTreeMap::new(),
            outputs: BTreeMap::from([
                ("status".into(), "/events".into()),
                ("image".into(), "/image".into()),
            ]),
            trigger: xiaobots_runtime::Trigger::Periodic { period_ns: 1 },
            dependencies: vec![],
            input_selection: xiaobots_runtime::InputSelection::Latest,
            timing: xiaobots_runtime::Timing::default(),
            parameters: Value::Null,
        });
        let bus = Bus::new();
        let worker = CaptureWorker::start(&bus, &d, recorder.producer()).unwrap();
        topic::<Value>(&bus,&d,"/events").unwrap().publish("camera:lifecycle",Stamp::new(5,0),serde_json::json!({
            "schema":"xiaobots.camera-status.v1","event":"lifecycle_stop","camera_dropped_total":2,"error":"stop timeout"})).unwrap();
        let report = worker.finish(5).unwrap();
        assert_eq!(report.camera_drops["/image"], 2);
        assert_eq!(report.camera_errors["/image"], "stop timeout");
        assert_eq!(report.lifecycle_publications, 1);
        assert_eq!(report.missing_lineage, 0);
        recorder.finish().unwrap();
        let session = Session::open(temp.0.join("session")).unwrap();
        assert_eq!(
            session
                .records()
                .iter()
                .filter(|r| matches!(&r.payload, Payload::Gap(_)))
                .count(),
            2
        );
        let status = session
            .records()
            .iter()
            .find(|r| r.meta.topic == "/events")
            .unwrap();
        assert_eq!(status.meta.cycle_id.as_deref(), Some("component_stop_hook"));
    }
    #[test]
    fn close_after_empty_drain_still_collects_final_lifecycle_publication() {
        let temp = Temp::new();
        let recorder = Recorder::start(
            temp.0.join("session"),
            RunManifest::new("close-race", "synthetic"),
            RecorderConfig::default(),
        )
        .unwrap();
        let mut d = deployment();
        d.topics[0].delivery = DeliveryPolicy::Latest;
        d.topics.push(TopicConfig {
            name: "/image".into(),
            message_type: MessageType::Image,
            delivery: DeliveryPolicy::Latest,
        });
        d.components.push(ComponentConfig {
            name: "camera".into(),
            component: "source.v4l2".into(),
            group: "sensors".into(),
            inputs: BTreeMap::new(),
            outputs: BTreeMap::from([
                ("status".into(), "/events".into()),
                ("image".into(), "/image".into()),
            ]),
            trigger: xiaobots_runtime::Trigger::Periodic { period_ns: 1 },
            dependencies: vec![],
            input_selection: xiaobots_runtime::InputSelection::Latest,
            timing: xiaobots_runtime::Timing::default(),
            parameters: Value::Null,
        });
        let bus = Bus::new();
        let mut pump = Pump::new(&bus, &d, recorder.producer(), CaptureConfig::default()).unwrap();
        let drained = Arc::new(std::sync::Barrier::new(2));
        let resume = Arc::new(std::sync::Barrier::new(2));
        let mut poll = std::mem::replace(&mut pump.drains[0].poll, Box::new(|| unreachable!()));
        let worker_drained = drained.clone();
        let worker_resume = resume.clone();
        let mut first = true;
        pump.drains[0].poll = Box::new(move || {
            let result = poll()?;
            if first {
                first = false;
                assert!(result.records.is_empty());
                worker_drained.wait();
                worker_resume.wait();
            }
            Ok(result)
        });
        let shared = Arc::new(Shared::default());
        let worker_shared = shared.clone();
        let (_sender, receiver) = mpsc::sync_channel(1);
        let worker = std::thread::spawn(move || pump.run(receiver, &worker_shared));
        drained.wait();
        topic::<Value>(&bus,&d,"/events").unwrap().publish("camera:lifecycle",Stamp::new(5,0),serde_json::json!({
            "schema":"xiaobots.camera-status.v1","event":"lifecycle_stop","camera_dropped_total":2,"error":"stop timeout"})).unwrap();
        shared.now.store(5, SeqCst);
        shared.closed.store(true, SeqCst);
        resume.wait();
        let report = worker.join().unwrap().unwrap();
        assert_eq!(report.camera_drops.get("/image"), Some(&2));
        assert_eq!(
            report.camera_errors.get("/image").map(String::as_str),
            Some("stop timeout")
        );
        assert_eq!(report.lifecycle_publications, 1);
        assert_eq!(report.missing_lineage, 0);
        recorder.finish().unwrap();
        let session = Session::open(temp.0.join("session")).unwrap();
        assert!(session.records().iter().any(|r| r.meta.topic == "/events"));
    }
    #[test]
    fn replay_mapping_rejects_forged_indices_parent_hashes_and_missing_invocation() {
        use crate::replay::{
            PROVENANCE_SCHEMA, PROVENANCE_TOPIC, ReplayOrigin, ReplayParent, ReplayProvenance,
        };
        let temp = Temp::new();
        let recorder = Recorder::start(
            temp.0.join("session"),
            RunManifest::new("replay-negative", "synthetic"),
            RecorderConfig::default(),
        )
        .unwrap();
        let mut pump = Pump::new(
            &Bus::new(),
            &deployment(),
            recorder.producer(),
            CaptureConfig::default(),
        )
        .unwrap();
        let parent = ReplayParent {
            session_id: "parent".into(),
            manifest_sha256: "manifest-hash".into(),
            mcap_sha256: "mcap-hash".into(),
        };
        pump.replay_parent = Some(parent.clone());
        pump.replay_sources.insert("replay".into());
        let outputs = vec![
            MessageId {
                topic: "/events".into(),
                source: "replay".into(),
                sequence: 1,
            },
            MessageId {
                topic: PROVENANCE_TOPIC.into(),
                source: "replay".into(),
                sequence: 1,
            },
        ];
        let evidence = ReplayProvenance {
            schema: PROVENANCE_SCHEMA.into(),
            parent,
            mappings: vec![ReplayOrigin {
                output_index: 0,
                original: MessageMeta::new("old-source:1", "/events", 123),
                parent_candidate_message_id: None,
                replay_message_id: None,
            }],
        };
        let pending = |e: ReplayProvenance| Pending {
            source: "replay".into(),
            retained_bytes: 100,
            record: Record {
                meta: MessageMeta::new(id_string(&outputs[1]), PROVENANCE_TOPIC, 456),
                payload: Payload::Json(serde_json::to_value(e).unwrap()),
            },
        };
        let resolved = pump
            .resolve_replay_provenance(&pending(evidence.clone()), Some(&outputs))
            .unwrap();
        assert_eq!(
            resolved.mappings[0].replay_message_id,
            Some(id_string(&outputs[0]))
        );
        let mut forged = evidence.clone();
        forged.mappings[0].output_index = 1;
        assert!(
            pump.resolve_replay_provenance(&pending(forged), Some(&outputs))
                .is_err()
        );
        let mut forged = evidence.clone();
        forged.parent.mcap_sha256 = "another-content-hash".into();
        assert!(
            pump.resolve_replay_provenance(&pending(forged), Some(&outputs))
                .is_err()
        );
        let mut forged = evidence.clone();
        forged.mappings[0].replay_message_id = Some("invented-new-message".into());
        assert!(
            pump.resolve_replay_provenance(&pending(forged), Some(&outputs))
                .is_err()
        );
        assert!(
            pump.resolve_replay_provenance(&pending(evidence.clone()), None)
                .is_err()
        );
        // A publication whose invocation evidence was dropped cannot acquire a
        // guessed new ID. The normal shutdown path emits explicit loss instead.
        pump.pending.push_back(pending(evidence));
        let shared = Shared::default();
        shared.closed.store(true, SeqCst);
        shared.now.store(456, SeqCst);
        let (_tx, rx) = mpsc::sync_channel(1);
        let report = pump.run(rx, &shared).unwrap();
        assert_eq!(report.missing_lineage, 1);
        drop(pump);
        recorder.finish().unwrap();
        let session = Session::open(temp.0.join("session")).unwrap();
        assert!(session.records().iter().any(
            |r| matches!(&r.payload,Payload::Gap(g) if g.topic.as_deref()==Some(PROVENANCE_TOPIC))
        ));
        assert!(
            !session
                .records()
                .iter()
                .any(|r| r.meta.topic == PROVENANCE_TOPIC)
        );
    }
    #[test]
    fn single_oversized_pending_record_does_not_erase_other_pending_accounting() {
        let temp = Temp::new();
        let recorder = Recorder::start(
            temp.0.join("session"),
            RunManifest::new("pending", "synthetic"),
            RecorderConfig::default(),
        )
        .unwrap();
        let bus = Bus::new();
        let d = deployment();
        let mut pump = Pump::new(
            &bus,
            &d,
            recorder.producer(),
            CaptureConfig {
                max_pending_bytes: 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let topic = topic::<Value>(&bus, &d, "/events").unwrap();
        topic
            .publish("source", Stamp::new(1, 1), Value::from(1))
            .unwrap();
        pump.drain(1).unwrap();
        let retained = pump.pending_bytes;
        assert!(retained > 0);
        topic
            .publish("source", Stamp::new(2, 2), Value::from("x".repeat(4096)))
            .unwrap();
        pump.drain(2).unwrap();
        assert_eq!(pump.pending_bytes, retained);
        assert_eq!(pump.pending.len(), 1);
        assert_eq!(pump.report.missing_lineage, 1);
        drop(pump);
        recorder.finish().unwrap();
    }
}
