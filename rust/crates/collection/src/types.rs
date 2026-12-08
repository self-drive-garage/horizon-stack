use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

pub const SESSION_FORMAT: &str = "xiaobots.session.v1";
pub const RECORD_SCHEMA: &str = "xiaobots.record.v1";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct StreamContract {
    pub topic: String,
    pub schema: String,
    pub clock_domain: String,
    pub required: bool,
    /// Largest acceptable gap for a required stream; None means event driven.
    pub max_gap_ns: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct RunManifest {
    pub format: String,
    pub session_id: String,
    pub deployment: String,
    pub execution_mode: String,
    pub graph_revision: String,
    pub config_revision: String,
    pub software_revision: String,
    pub collection_profile: String,
    pub started_unix_ns: u64,
    pub streams: Vec<StreamContract>,
    pub model_revisions: BTreeMap<String, String>,
    pub calibration_revisions: BTreeMap<String, String>,
    pub preprocessing_revision: String,
    /// Original sessions remain the split/provenance unit for replay/simulation.
    pub parent_sessions: Vec<String>,
    pub metadata: BTreeMap<String, String>,
}

impl RunManifest {
    pub fn new(session_id: impl Into<String>, deployment: impl Into<String>) -> Self {
        Self {
            format: SESSION_FORMAT.into(),
            session_id: session_id.into(),
            deployment: deployment.into(),
            execution_mode: "simulation".into(),
            graph_revision: String::new(),
            config_revision: String::new(),
            software_revision: String::new(),
            collection_profile: String::new(),
            started_unix_ns: 0,
            streams: vec![],
            model_revisions: BTreeMap::new(),
            calibration_revisions: BTreeMap::new(),
            preprocessing_revision: String::new(),
            parent_sessions: vec![],
            metadata: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MessageMeta {
    pub id: String,
    pub topic: String,
    pub schema: String,
    pub source_ns: u64,
    pub clock_domain: String,
    pub published_ns: u64,
    pub received_ns: u64,
    /// Publication/receipt timestamps must belong to this domain.
    pub receipt_clock_domain: String,
    pub sequence: u64,
    pub input_ids: Vec<String>,
    pub cycle_id: Option<String>,
}

impl MessageMeta {
    pub fn new(id: impl Into<String>, topic: impl Into<String>, source_ns: u64) -> Self {
        Self {
            id: id.into(),
            topic: topic.into(),
            schema: RECORD_SCHEMA.into(),
            source_ns,
            clock_domain: "host_monotonic".into(),
            published_ns: source_ns,
            received_ns: source_ns,
            receipt_clock_domain: "host_monotonic".into(),
            sequence: 0,
            input_ids: vec![],
            cycle_id: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ImagePayload {
    pub payload_id: String,
    pub sensor_id: String,
    pub width: u32,
    pub height: u32,
    pub encoding: String,
    pub row_stride_bytes: Option<u32>,
    /// Raw driver flags/timestamp evidence or capture-specific metadata.
    pub capture_metadata: BTreeMap<String, String>,
    pub frame: String,
    pub calibration_revision: String,
    pub preprocessing_revision: String,
    pub exposure_ns: Option<u64>,
    /// Bytes live in a separate binary MCAP message, never base64 JSON.
    #[serde(skip)]
    pub bytes: Arc<[u8]>,
    pub byte_len: usize,
    pub sha256: String,
}

impl ImagePayload {
    pub fn new(
        payload_id: impl Into<String>,
        sensor_id: impl Into<String>,
        width: u32,
        height: u32,
        encoding: impl Into<String>,
        bytes: impl Into<Arc<[u8]>>,
    ) -> Self {
        let bytes = bytes.into();
        Self {
            payload_id: payload_id.into(),
            sensor_id: sensor_id.into(),
            width,
            height,
            encoding: encoding.into(),
            row_stride_bytes: None,
            capture_metadata: BTreeMap::new(),
            frame: String::new(),
            calibration_revision: String::new(),
            preprocessing_revision: String::new(),
            exposure_ns: None,
            byte_len: bytes.len(),
            sha256: String::new(),
            bytes,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ActionStage {
    Candidate,
    Selected,
    Transmitted,
    Acknowledged,
    Measured,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ActionSample {
    pub stage: ActionStage,
    pub source: String,
    pub shadow: bool,
    pub authority_generation: u64,
    pub command_id: String,
    /// Exact original candidate used by later command stages, if available.
    #[serde(default)]
    pub candidate_message_id: Option<String>,
    pub contract: String,
    pub frame: String,
    pub units: BTreeMap<String, String>,
    pub values: BTreeMap<String, f64>,
    /// Original candidate observation time, separate from later action stages.
    #[serde(default)]
    pub origin_ns: Option<u64>,
    /// Decision time, not serial transmission or inference completion time.
    pub decision_ns: u64,
    pub valid_until_ns: u64,
    pub model_revision: Option<String>,
    /// Original component diagnostics retained alongside a normalized candidate.
    /// These are evidence, not extra action-label fields or measured actuation.
    #[serde(default)]
    pub diagnostics: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuthorityEvent {
    pub generation: u64,
    pub source: Option<String>,
    pub armed: bool,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Gap {
    pub start_ns: u64,
    pub end_ns: u64,
    /// None means all streams; this is deliberately conservative.
    pub topic: Option<String>,
    pub count: u64,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum Payload {
    Json(Value),
    Image(ImagePayload),
    Action(ActionSample),
    Authority(AuthorityEvent),
    Gap(Gap),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Record {
    pub meta: MessageMeta,
    pub payload: Payload,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecorderReport {
    /// High-water byte reservations for queued records; excludes active work.
    #[serde(default)]
    pub peak_queued_bytes: usize,
    pub accepted: u64,
    pub written: u64,
    pub dropped: u64,
    pub rejected: u64,
    pub gaps: Vec<Gap>,
    pub error: Option<String>,
    pub finalized: bool,
    /// Hash of the completed MCAP for immutable offline provenance.
    pub mcap_sha256: String,
    pub manifest_sha256: String,
}
