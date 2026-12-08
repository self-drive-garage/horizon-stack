use crate::*;
use foxglove::{Context, PartialMetadata, RawChannel, Schema, WebSocketServer};
use mcap::records::MessageHeader;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

pub(crate) const PAYLOAD_TOPIC: &str = "/xiaobots/binary_payloads";
const JSON_SCHEMA: &[u8] = br#"{"type":"object","required":["meta","payload"],"properties":{"meta":{"type":"object"},"payload":{"type":"object"}}}"#;

#[derive(Clone, Debug)]
pub struct RecorderConfig {
    pub queue_capacity: usize,
    /// Maximum sum of conservative queued record-size estimates. The active
    /// worker record and serialization buffers are outside this queue bound.
    pub max_queued_bytes: usize,
    pub max_record_bytes: usize,
    pub max_topics: usize,
    /// None disables network access entirely. Port 0 asks the OS for a port.
    pub websocket: Option<(String, u16)>,
}
impl Default for RecorderConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 256,
            max_queued_bytes: 64 * 1024 * 1024,
            max_record_bytes: 16 * 1024 * 1024,
            max_topics: 128,
            websocket: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EnqueueOutcome {
    Accepted,
    DroppedFull,
    RejectedOversize,
    Closed,
    Failed,
}

#[derive(Default)]
struct State {
    closed: AtomicBool,
    failed: AtomicBool,
    in_flight: AtomicUsize,
    queued_bytes: AtomicUsize,
    peak_queued_bytes: AtomicUsize,
    accepted: AtomicU64,
    written: AtomicU64,
    dropped: AtomicU64,
    rejected: AtomicU64,
    drop_start: AtomicU64,
    drop_end: AtomicU64,
}

// The reservation follows the queue entry, so full/disconnected send failures,
// receiver shutdown and unwinding all return the byte budget automatically.
struct ByteReservation {
    state: Arc<State>,
    bytes: usize,
}
impl Drop for ByteReservation {
    fn drop(&mut self) {
        self.state.queued_bytes.fetch_sub(self.bytes, SeqCst);
    }
}
struct QueuedRecord {
    record: Record,
    reservation: ByteReservation,
}
impl QueuedRecord {
    fn into_record(self) -> Record {
        let Self {
            record,
            reservation,
        } = self;
        drop(reservation);
        record
    }
}

/// Cloning this handle does not grant actuation or block on the storage worker.
#[derive(Clone)]
pub struct RecorderProducer {
    sender: mpsc::SyncSender<QueuedRecord>,
    state: Arc<State>,
    max_record_bytes: usize,
    max_queued_bytes: usize,
}
impl RecorderProducer {
    pub fn try_record(&self, record: Record) -> EnqueueOutcome {
        if self.state.failed.load(SeqCst) {
            return EnqueueOutcome::Failed;
        }
        if self.state.closed.load(SeqCst) {
            return EnqueueOutcome::Closed;
        }
        // Bracket enqueue so shutdown cannot miss a sender already in progress.
        self.state.in_flight.fetch_add(1, SeqCst);
        let size = estimated_size(&record);
        let outcome = if self.state.closed.load(SeqCst) {
            EnqueueOutcome::Closed
        } else if size > self.max_record_bytes {
            self.state.rejected.fetch_add(1, SeqCst);
            self.note_drop(record.meta.source_ns);
            EnqueueOutcome::RejectedOversize
        } else {
            let timestamp = record.meta.source_ns;
            let reservation = self
                .state
                .queued_bytes
                .fetch_update(SeqCst, SeqCst, |used| {
                    used.checked_add(size)
                        .filter(|total| *total <= self.max_queued_bytes)
                });
            if let Ok(previous) = reservation {
                self.state
                    .peak_queued_bytes
                    .fetch_max(previous + size, SeqCst);
                let queued = QueuedRecord {
                    record,
                    reservation: ByteReservation {
                        state: self.state.clone(),
                        bytes: size,
                    },
                };
                match self.sender.try_send(queued) {
                    Ok(()) => {
                        self.state.accepted.fetch_add(1, SeqCst);
                        EnqueueOutcome::Accepted
                    }
                    Err(mpsc::TrySendError::Full(_)) => {
                        self.note_drop(timestamp);
                        EnqueueOutcome::DroppedFull
                    }
                    Err(mpsc::TrySendError::Disconnected(_)) => EnqueueOutcome::Failed,
                }
            } else {
                self.note_drop(timestamp);
                EnqueueOutcome::DroppedFull
            }
        };
        self.state.in_flight.fetch_sub(1, SeqCst);
        outcome
    }
    fn note_drop(&self, ns: u64) {
        self.state.drop_start.fetch_min(ns, SeqCst);
        self.state.drop_end.fetch_max(ns, SeqCst);
        self.state.dropped.fetch_add(1, SeqCst);
    }
    pub fn dropped(&self) -> u64 {
        self.state.dropped.load(SeqCst)
    }
    /// Includes reservations held by concurrent producers before try_send.
    pub fn queued_bytes(&self) -> usize {
        self.state.queued_bytes.load(SeqCst)
    }
    pub fn failed(&self) -> bool {
        self.state.failed.load(SeqCst)
    }
}

/// Owns the storage thread. Call finish to collect finalization errors. Dropping
/// also closes and drains, but cannot report its error to the caller.
pub struct Recorder {
    producer: RecorderProducer,
    worker: Option<JoinHandle<Result<RecorderReport>>>,
    websocket_port: Option<u16>,
}
impl Recorder {
    pub fn start(
        path: impl AsRef<Path>,
        manifest: RunManifest,
        config: RecorderConfig,
    ) -> Result<Self> {
        Self::start_inner(Some(path.as_ref().to_path_buf()), manifest, config)
    }
    /// WebSocket-only observability. Creates no directory, MCAP or report file.
    /// The returned report counts processed records; it is not durable evidence.
    pub fn start_live(manifest: RunManifest, config: RecorderConfig) -> Result<Self> {
        if config.websocket.is_none() {
            return Err(invalid("live collection requires a WebSocket binding"));
        }
        Self::start_inner(None, manifest, config)
    }
    fn start_inner(
        path: Option<PathBuf>,
        manifest: RunManifest,
        config: RecorderConfig,
    ) -> Result<Self> {
        if config.queue_capacity == 0
            || config.max_queued_bytes == 0
            || config.max_record_bytes == 0
            || config.max_topics == 0
        {
            return Err(invalid("recorder bounds must be positive"));
        }
        if manifest.format != SESSION_FORMAT || manifest.session_id.is_empty() {
            return Err(invalid("invalid session manifest"));
        }
        let writer = if let Some(path) = &path {
            // A session is never opened for append/reuse, including incomplete runs.
            fs::create_dir(path)?;
            write_new_json(&path.join("manifest.json"), &manifest)?;
            let file = File::create_new(path.join("session.mcap"))?;
            Some(
                mcap::WriteOptions::new()
                    .compression(None)
                    .profile(SESSION_FORMAT)
                    .create(BufWriter::new(file))?,
            )
        } else {
            None
        };
        let context = Context::new();
        let server = config
            .websocket
            .as_ref()
            .map(|(host, port)| {
                WebSocketServer::new()
                    .context(&context)
                    .name("XiaoBots collection")
                    .bind(host, *port)
                    .session_id(&manifest.session_id)
                    .message_backlog_size(config.queue_capacity.min(4))
                    .start_blocking()
            })
            .transpose()?;
        let websocket_port = server.as_ref().map(|s| s.port());
        let (sender, receiver) = mpsc::sync_channel(config.queue_capacity);
        let state = Arc::new(State::default());
        state.drop_start.store(u64::MAX, SeqCst);
        let worker_state = state.clone();
        let worker = thread::Builder::new()
            .name("xiaobots-recorder".into())
            .spawn(move || {
                let result = run_worker(
                    path,
                    writer,
                    receiver,
                    worker_state.clone(),
                    context,
                    config.max_topics,
                );
                if let Some(server) = server {
                    server.stop().wait_blocking();
                }
                if result.is_err() {
                    worker_state.failed.store(true, SeqCst);
                }
                result
            })?;
        Ok(Self {
            producer: RecorderProducer {
                sender,
                state,
                max_record_bytes: config.max_record_bytes,
                max_queued_bytes: config.max_queued_bytes,
            },
            worker: Some(worker),
            websocket_port,
        })
    }
    pub fn producer(&self) -> RecorderProducer {
        self.producer.clone()
    }
    pub fn websocket_port(&self) -> Option<u16> {
        self.websocket_port
    }
    pub fn finish(mut self) -> Result<RecorderReport> {
        self.join()
    }
    fn join(&mut self) -> Result<RecorderReport> {
        self.producer.state.closed.store(true, SeqCst);
        match self.worker.take() {
            Some(worker) => worker
                .join()
                .map_err(|_| invalid("recorder worker panicked"))?,
            None => Err(invalid("recorder already finished")),
        }
    }
}
impl Drop for Recorder {
    fn drop(&mut self) {
        if self.worker.is_some() {
            let _ = self.join();
        }
    }
}

fn run_worker(
    path: Option<PathBuf>,
    mut writer: Option<mcap::Writer<BufWriter<File>>>,
    receiver: mpsc::Receiver<QueuedRecord>,
    state: Arc<State>,
    context: Arc<Context>,
    max_topics: usize,
) -> Result<RecorderReport> {
    let mut channels: BTreeMap<String, (Option<u16>, Arc<RawChannel>)> = BTreeMap::new();
    let mut error = None;
    let result: Result<()> = (|| {
        let (schema_id, binary_channel) = if let Some(writer) = &mut writer {
            (
                Some(writer.add_schema(RECORD_SCHEMA, "jsonschema", JSON_SCHEMA)?),
                Some(writer.add_channel(
                    0,
                    PAYLOAD_TOPIC,
                    "xiaobots.binary.v1",
                    &BTreeMap::new(),
                )?),
            )
        } else {
            (None, None)
        };
        // Same wire framing as MCAP: LE u32 identifier length, UTF-8 payload ID,
        // then original bytes. Encoding remains raw Bayer/other source format.
        let live_binary = context
            .channel_builder(PAYLOAD_TOPIC)
            .message_encoding("xiaobots.binary.v1")
            .build_raw()?;
        loop {
            let record = match receiver.recv_timeout(Duration::from_millis(5)) {
                Ok(record) => record,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if state.closed.load(SeqCst) && state.in_flight.load(SeqCst) == 0 {
                        // An enqueue may complete between recv_timeout's empty
                        // snapshot and close. Recheck after the sender barrier.
                        match receiver.try_recv() {
                            Ok(record) => record,
                            Err(mpsc::TryRecvError::Empty | mpsc::TryRecvError::Disconnected) => {
                                break;
                            }
                        }
                    } else {
                        continue;
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            };
            let mut record = record.into_record();
            if record.meta.id.is_empty()
                || record.meta.topic == PAYLOAD_TOPIC
                || record.meta.topic.is_empty()
            {
                return Err(invalid("invalid record identity/topic"));
            }
            if !channels.contains_key(&record.meta.topic) {
                if channels.len() >= max_topics {
                    return Err(invalid("recording topic limit exceeded"));
                }
                let id = if let (Some(writer), Some(schema_id)) = (&mut writer, schema_id) {
                    Some(writer.add_channel(
                        schema_id,
                        &record.meta.topic,
                        "json",
                        &BTreeMap::new(),
                    )?)
                } else {
                    None
                };
                let live = context
                    .channel_builder(&record.meta.topic)
                    .message_encoding("json")
                    .schema(Schema::new(RECORD_SCHEMA, "jsonschema", JSON_SCHEMA))
                    .build_raw()?;
                channels.insert(record.meta.topic.clone(), (id, live));
            }
            if let Payload::Image(image) = &mut record.payload {
                if image.payload_id.is_empty()
                    || image.width == 0
                    || image.height == 0
                    || image.bytes.is_empty()
                {
                    return Err(invalid("invalid image metadata/payload"));
                }
                image.byte_len = image.bytes.len();
                image.sha256 = hash_bytes(&image.bytes);
                let id = image.payload_id.as_bytes();
                let id_len =
                    u32::try_from(id.len()).map_err(|_| invalid("payload identifier too long"))?;
                let mut bytes = Vec::with_capacity(4 + id.len() + image.bytes.len());
                bytes.extend_from_slice(&id_len.to_le_bytes());
                bytes.extend_from_slice(id);
                bytes.extend_from_slice(&image.bytes);
                if let (Some(writer), Some(binary_channel)) = (&mut writer, binary_channel) {
                    writer.write_to_known_channel(&header(binary_channel, &record.meta), &bytes)?;
                }
                live_binary.log_with_meta(
                    &bytes,
                    PartialMetadata::with_log_time(record.meta.received_ns),
                );
            }
            let encoded = serde_json::to_vec(&record)?;
            let (channel_id, live) = &channels[&record.meta.topic];
            if let (Some(writer), Some(channel_id)) = (&mut writer, channel_id) {
                writer.write_to_known_channel(&header(*channel_id, &record.meta), &encoded)?;
            }
            live.log_with_meta(
                &encoded,
                PartialMetadata::with_log_time(record.meta.received_ns),
            );
            state.written.fetch_add(1, SeqCst);
        }
        if let Some(mut writer) = writer.take() {
            writer.finish()?;
            let mut file = writer.into_inner();
            file.flush()?;
            file.get_ref().sync_all()?;
        }
        Ok(())
    })();
    if let Err(err) = result {
        state.failed.store(true, SeqCst);
        state.closed.store(true, SeqCst);
        error = Some(err.to_string());
    }
    let dropped = state.dropped.load(SeqCst);
    let mut report = RecorderReport {
        peak_queued_bytes: state.peak_queued_bytes.load(SeqCst),
        accepted: state.accepted.load(SeqCst),
        written: state.written.load(SeqCst),
        dropped,
        rejected: state.rejected.load(SeqCst),
        error,
        ..RecorderReport::default()
    };
    if dropped > 0 {
        report.gaps.push(Gap {
            start_ns: state.drop_start.load(SeqCst),
            end_ns: state.drop_end.load(SeqCst),
            topic: None,
            count: dropped,
            reason: "recorder_overflow_or_size_rejection".into(),
        });
    }
    report.finalized = report.error.is_none();
    if let Some(path) = &path {
        if report.finalized {
            report.mcap_sha256 = hash_file(&path.join("session.mcap"))?;
            report.manifest_sha256 = hash_file(&path.join("manifest.json"))?;
        }
        write_new_json(&path.join("report.json"), &report)?;
    }
    if let Some(error) = &report.error {
        return Err(invalid(format!("recorder failed: {error}")));
    }
    Ok(report)
}

fn header(channel_id: u16, meta: &MessageMeta) -> MessageHeader {
    MessageHeader {
        channel_id,
        sequence: (meta.sequence & u32::MAX as u64) as u32,
        log_time: meta.received_ns,
        publish_time: meta.source_ns,
    }
}

pub(crate) fn hash_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
pub(crate) fn hash_file(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}
pub(crate) fn write_new_json(path: &Path, value: &impl serde::Serialize) -> Result<()> {
    let mut file = File::create_new(path)?;
    serde_json::to_writer_pretty(&mut file, value)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    Ok(())
}

// Conservative bounds without allocating or serializing on the producer.
fn estimated_size(record: &Record) -> usize {
    fn strings<'a>(items: impl Iterator<Item = &'a str>) -> usize {
        items.fold(0usize, |sum, item| {
            sum.saturating_add(item.len().saturating_mul(6))
        })
    }
    fn json(v: &serde_json::Value) -> usize {
        match v {
            serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
                32
            }
            serde_json::Value::String(s) => 2 + s.len().saturating_mul(6),
            serde_json::Value::Array(a) => a
                .iter()
                .fold(2usize, |n, v| n.saturating_add(json(v)).saturating_add(1)),
            serde_json::Value::Object(o) => o.iter().fold(2usize, |n, (k, v)| {
                n.saturating_add(k.len().saturating_mul(6))
                    .saturating_add(json(v))
                    .saturating_add(4)
            }),
        }
    }
    let meta = &record.meta;
    let base = strings(
        [
            meta.id.as_str(),
            &meta.topic,
            &meta.schema,
            &meta.clock_domain,
            &meta.receipt_clock_domain,
            meta.cycle_id.as_deref().unwrap_or(""),
        ]
        .into_iter(),
    )
    .saturating_add(strings(meta.input_ids.iter().map(String::as_str)))
    .saturating_add(2048);
    let payload = match &record.payload {
        Payload::Json(value) => json(value),
        Payload::Image(i) => i
            .bytes
            .len()
            .saturating_add(strings(
                i.capture_metadata
                    .iter()
                    .flat_map(|(k, v)| [k.as_str(), v.as_str()]),
            ))
            .saturating_add(strings(
                [
                    i.payload_id.as_str(),
                    &i.sensor_id,
                    &i.encoding,
                    &i.frame,
                    &i.calibration_revision,
                    &i.preprocessing_revision,
                    &i.sha256,
                ]
                .into_iter(),
            )),
        Payload::Action(a) => strings(
            [
                a.source.as_str(),
                &a.command_id,
                &a.contract,
                &a.frame,
                a.model_revision.as_deref().unwrap_or(""),
                a.candidate_message_id.as_deref().unwrap_or(""),
            ]
            .into_iter(),
        )
        .saturating_add(strings(
            a.units.iter().flat_map(|(k, v)| [k.as_str(), v.as_str()]),
        ))
        .saturating_add(strings(a.values.keys().map(String::as_str)))
        .saturating_add(a.values.len().saturating_mul(32))
        .saturating_add(a.diagnostics.as_ref().map_or(0, json)),
        Payload::Authority(a) => {
            strings([a.source.as_deref().unwrap_or(""), &a.reason].into_iter())
        }
        Payload::Gap(g) => strings([g.topic.as_deref().unwrap_or(""), &g.reason].into_iter()),
    };
    base.saturating_add(payload)
}

#[cfg(test)]
mod queue_tests {
    use super::*;
    fn record() -> Record {
        Record {
            meta: MessageMeta::new("message", "/test", 42),
            payload: Payload::Json(serde_json::json!({})),
        }
    }
    fn queue(
        capacity: usize,
        max_bytes: usize,
    ) -> (RecorderProducer, mpsc::Receiver<QueuedRecord>) {
        let (sender, receiver) = mpsc::sync_channel(capacity);
        let state = Arc::new(State::default());
        state.drop_start.store(u64::MAX, SeqCst);
        (
            RecorderProducer {
                sender,
                state,
                max_record_bytes: 8192,
                max_queued_bytes: max_bytes,
            },
            receiver,
        )
    }
    #[test]
    fn full_queue_does_not_wait_and_releases_rejected_reservation() {
        let size = estimated_size(&record());
        let (p, receiver) = queue(1, size * 2);
        assert_eq!(p.try_record(record()), EnqueueOutcome::Accepted);
        assert_eq!(p.try_record(record()), EnqueueOutcome::DroppedFull);
        assert_eq!(p.queued_bytes(), size);
        assert_eq!(p.dropped(), 1);
        assert_eq!(p.state.drop_start.load(SeqCst), 42);
        drop(receiver);
        assert_eq!(p.queued_bytes(), 0);
    }
    #[test]
    fn byte_bound_is_nonblocking_and_dequeue_returns_budget_before_processing() {
        let size = estimated_size(&record());
        let (p, receiver) = queue(8, size);
        assert_eq!(p.try_record(record()), EnqueueOutcome::Accepted);
        assert_eq!(p.try_record(record()), EnqueueOutcome::DroppedFull);
        assert_eq!(p.queued_bytes(), size);
        assert_eq!(p.dropped(), 1);
        // Keep the active record alive while a new queued record reuses budget.
        let active = receiver.try_recv().unwrap().into_record();
        assert_eq!(p.queued_bytes(), 0);
        assert_eq!(p.try_record(record()), EnqueueOutcome::Accepted);
        assert_eq!(p.queued_bytes(), size);
        assert_eq!(p.state.peak_queued_bytes.load(SeqCst), size);
        drop(active);
        drop(receiver);
        assert_eq!(p.queued_bytes(), 0);
    }
    #[test]
    fn disconnected_send_and_oversize_rejection_leave_no_reservation() {
        let (mut p, receiver) = queue(2, 8192);
        drop(receiver);
        assert_eq!(p.try_record(record()), EnqueueOutcome::Failed);
        assert_eq!(p.queued_bytes(), 0);
        p.max_record_bytes = 1;
        assert_eq!(p.try_record(record()), EnqueueOutcome::RejectedOversize);
        assert_eq!(p.queued_bytes(), 0);
        assert_eq!(p.state.rejected.load(SeqCst), 1);
    }
    #[test]
    fn worker_failure_releases_active_and_pending_reservations() {
        let (p, receiver) = queue(4, 32768);
        let mut invalid_record = record();
        invalid_record.meta.id.clear();
        assert_eq!(p.try_record(invalid_record), EnqueueOutcome::Accepted);
        assert_eq!(p.try_record(record()), EnqueueOutcome::Accepted);
        assert!(p.queued_bytes() > 0);
        assert!(run_worker(None, None, receiver, p.state.clone(), Context::new(), 128).is_err());
        assert_eq!(p.queued_bytes(), 0);
        assert!(p.failed());
        assert_eq!(p.try_record(record()), EnqueueOutcome::Failed);
    }
    #[test]
    fn concurrent_producers_share_one_byte_budget() {
        let size = estimated_size(&record());
        let (p, receiver) = queue(64, size * 3);
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let workers: Vec<_> = (0..8)
            .map(|_| {
                let p = p.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    barrier.wait();
                    p.try_record(record())
                })
            })
            .collect();
        let accepted = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .filter(|outcome| *outcome == EnqueueOutcome::Accepted)
            .count();
        assert_eq!(accepted, 3);
        assert_eq!(p.queued_bytes(), size * 3);
        assert_eq!(p.dropped(), 5);
        assert!(p.state.peak_queued_bytes.load(SeqCst) <= size * 3);
        drop(receiver);
        assert_eq!(p.queued_bytes(), 0);
    }
}
