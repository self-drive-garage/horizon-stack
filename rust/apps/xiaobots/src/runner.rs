use crate::{
    Result,
    capture::{CaptureReport, CaptureSubmission, CaptureWorker},
    deployment::Deployment,
    registry,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use xiaobots_data::{Recorder, RecorderConfig, RecorderReport, RunManifest, StreamContract};
use xiaobots_runtime::{Clock, NodeMetrics, ShutdownReport};

pub struct HostClock;
impl Clock for HostClock {
    fn now_ns(&self) -> u64 {
        xiaobots_jetcar::io::monotonic_ns()
    }
}

pub struct RunOptions {
    pub duration: Duration,
    pub record: Option<PathBuf>,
    pub websocket: Option<(String, u16)>,
    pub stop: Arc<AtomicBool>,
}
#[derive(Debug, Serialize)]
pub struct RunReport {
    pub deployment: String,
    pub mode: String,
    pub metrics: BTreeMap<String, NodeMetrics>,
    pub shutdown: ShutdownReport,
    pub recording: Option<RecorderReport>,
    pub capture: Option<CaptureReport>,
    pub recording_persisted: bool,
    pub websocket_port: Option<u16>,
    pub final_state: BTreeMap<String, serde_json::Value>,
    pub dropped_invocation_records: u64,
}
pub fn run(d: &Deployment, options: RunOptions) -> Result<RunReport> {
    if options.duration.is_zero() || options.duration > Duration::from_secs(86400) {
        return Err("duration must be positive and at most one day".into());
    }
    let clock: Arc<dyn Clock> = Arc::new(HostClock);
    let mut runtime = registry::build(d, clock.clone())?;
    let recorder = if options.record.is_some() || options.websocket.is_some() {
        let epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)?
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        let mut manifest = RunManifest::new(format!("{}-{epoch}", d.name), &d.robot);
        manifest.execution_mode = format!("{:?}", d.mode).to_lowercase();
        manifest.graph_revision = format!("sha256:{:x}", Sha256::digest(serde_json::to_vec(d)?));
        manifest.config_revision = manifest.graph_revision.clone();
        manifest.software_revision = env!("XIAOBOTS_SOURCE_REVISION").into();
        manifest.collection_profile = "all-declared-topics-v1".into();
        manifest.started_unix_ns = epoch;
        let mut preprocessing = std::collections::BTreeSet::new();
        for component in &d.components {
            let sensor: String = component.parameter("sensor_id", component.name.clone())?;
            if component.component == "policy.fixture" {
                manifest
                    .model_revisions
                    .insert(component.name.clone(), "deterministic-fixture-v1".into());
            }
            if component.component == "source.synthetic_image" {
                manifest
                    .calibration_revisions
                    .insert(sensor, "synthetic-only".into());
                preprocessing.insert("identity-mono8-v1".to_string());
            } else if component.component == "source.v4l2" {
                let calibration: String =
                    component.parameter("calibration_revision", String::new())?;
                if !calibration.is_empty() {
                    manifest.calibration_revisions.insert(sensor, calibration);
                }
                preprocessing.insert("raw-v4l2-identity-v1".to_string());
            }
        }
        manifest.preprocessing_revision = if preprocessing.len() == 1 {
            preprocessing.pop_first().unwrap_or_default()
        } else {
            "mixed-see-stream-metadata".into()
        };
        if let Some(parent) = d.metadata.get("parent_session_id") {
            manifest.parent_sessions.push(parent.clone());
        }
        if let Some(path) = d.metadata.get("replay_session") {
            let parent = xiaobots_data::Session::open(path)?;
            manifest.preprocessing_revision = parent.manifest.preprocessing_revision;
            manifest.calibration_revisions = parent.manifest.calibration_revisions;
        }
        manifest.streams = d
            .topics
            .iter()
            .map(|t| StreamContract {
                topic: t.name.clone(),
                schema: "xiaobots.record.v1".into(),
                clock_domain: "host_monotonic".into(),
                required: matches!(t.message_type, crate::deployment::MessageType::Image),
                max_gap_ns: None,
            })
            .collect();
        manifest.metadata = d.metadata.clone();
        let config = RecorderConfig {
            queue_capacity: 256,
            max_queued_bytes: 64 * 1024 * 1024,
            max_record_bytes: 64 * 1024 * 1024,
            websocket: options.websocket.clone(),
            ..Default::default()
        };
        Some(if let Some(path) = &options.record {
            Recorder::start(path, manifest, config)?
        } else {
            Recorder::start_live(manifest, config)?
        })
    } else {
        None
    };
    let websocket_port = recorder.as_ref().and_then(Recorder::websocket_port);
    let capture = recorder
        .as_ref()
        .map(|r| CaptureWorker::start(runtime.bus(), d, r.producer()))
        .transpose()?;
    let start = Instant::now();
    let mut error = None;
    while start.elapsed() < options.duration && !options.stop.load(Ordering::Acquire) {
        if let Err(e) = runtime.step() {
            error = Some(e.to_string());
            break;
        }
        if let Some(worker) = &capture {
            if matches!(
                worker.submit(runtime.take_records(), clock.now_ns()),
                CaptureSubmission::Closed | CaptureSubmission::Failed
            ) {
                error = Some("capture worker failed".into());
                break;
            }
        } else {
            runtime.take_records();
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let shutdown = runtime.shutdown(Duration::from_millis(750));
    if let Some(worker) = &capture {
        worker.submit(runtime.take_records(), clock.now_ns());
    }
    let capture_result = capture.map(|w| w.finish(clock.now_ns())).transpose();
    let recording = recorder.map(Recorder::finish).transpose()?;
    let capture = capture_result?;
    let mut final_state = BTreeMap::new();
    for t in &d.topics {
        macro_rules! snapshot {
            ($ty:ty) => {
                if let Some(e) = registry::topic::<$ty>(runtime.bus(), d, &t.name)?.latest()? {
                    final_state.insert(t.name.clone(), serde_json::to_value(&*e.value)?);
                }
            };
        }
        match t.message_type {
            crate::deployment::MessageType::JetcarFeedback => {
                snapshot!(crate::robot::FeedbackMessage)
            }
            crate::deployment::MessageType::Authority => snapshot!(crate::contracts::Authority),
            crate::deployment::MessageType::Operator => snapshot!(crate::contracts::OperatorState),
            crate::deployment::MessageType::Json => snapshot!(serde_json::Value),
            _ => {}
        }
    }
    let report = RunReport {
        deployment: d.name.clone(),
        mode: format!("{:?}", d.mode).to_lowercase(),
        metrics: runtime.metrics(),
        shutdown,
        recording,
        capture,
        final_state,
        recording_persisted: options.record.is_some(),
        websocket_port,
        dropped_invocation_records: runtime.dropped_records(),
    };
    if let Some(e) = error {
        return Err(e.into());
    }
    Ok(report)
}

impl RunReport {
    /// Domain faults are evidence even when a callback successfully published diagnostics.
    pub fn validate_health(&self, d: &Deployment) -> Result<()> {
        if !self.shutdown.completed
            || self.recording.as_ref().is_some_and(|r| r.error.is_some())
            || self.metrics.values().any(|m| m.faulted || m.errors > 0)
        {
            return Err("deployment completed with a reported runtime or recorder fault".into());
        }
        for c in &d.components {
            if c.component == "source.v4l2" {
                let status = self
                    .final_state
                    .get(c.output("status")?)
                    .ok_or_else(|| format!("{} produced no camera status", c.name))?;
                if status
                    .get("captured")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0)
                    == 0
                    || status.get("finished").and_then(serde_json::Value::as_bool) != Some(true)
                    || status.get("error").is_some_and(|e| !e.is_null())
                {
                    return Err(format!(
                        "{} did not finish a healthy capture with real frames",
                        c.name
                    )
                    .into());
                }
            }
            if matches!(
                c.component.as_str(),
                "gateway.jetcar_manual" | "gateway.jetcar_calibrated" | "hardware.jetcar_probe"
            ) {
                let topic = c.output("feedback")?;
                let value = self
                    .final_state
                    .get(topic)
                    .ok_or_else(|| format!("{} produced no hardware feedback", c.name))?;
                let feedback: crate::robot::FeedbackMessage =
                    serde_json::from_value(value.clone())?;
                if feedback.fault.is_some() || !feedback.connected || !feedback.stop_acknowledged {
                    return Err(format!(
                        "{} finished without healthy acknowledged disarm: {:?}",
                        c.name, feedback
                    )
                    .into());
                }
            }
        }
        Ok(())
    }
}
