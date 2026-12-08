use crate::record::{PAYLOAD_TOPIC, hash_bytes};
use crate::*;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

/// A verified snapshot. Loading is read-only; this type exposes no actuator or
/// live publisher capability. Records remain in file order, not timestamp order.
#[derive(Debug)]
pub struct Session {
    pub path: PathBuf,
    pub manifest: RunManifest,
    pub report: RecorderReport,
    records: Vec<Record>,
}
impl Session {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let manifest_bytes = fs::read(path.join("manifest.json"))?;
        let manifest: RunManifest = serde_json::from_slice(&manifest_bytes)?;
        let report: RecorderReport = serde_json::from_slice(&fs::read(path.join("report.json"))?)?;
        if manifest.format != SESSION_FORMAT || !report.finalized || report.error.is_some() {
            return Err(invalid("session is incomplete, unsupported, or failed"));
        }
        if hash_bytes(&manifest_bytes) != report.manifest_sha256 {
            return Err(invalid("session manifest hash changed"));
        }
        let data = fs::read(path.join("session.mcap"))?;
        if hash_bytes(&data) != report.mcap_sha256 {
            return Err(invalid("session MCAP hash changed"));
        }
        let mut records = Vec::new();
        let mut images = BTreeMap::<String, Vec<u8>>::new();
        let mut ids = BTreeSet::new();
        for message in mcap::MessageStream::new(&data)? {
            let message = message?;
            if message.channel.topic == PAYLOAD_TOPIC {
                let bytes = message.data.as_ref();
                if bytes.len() < 4 {
                    return Err(invalid("truncated image payload header"));
                }
                let n = u32::from_le_bytes(bytes[..4].try_into()?) as usize;
                if n > bytes.len() - 4 {
                    return Err(invalid("truncated image payload identifier"));
                }
                let id = std::str::from_utf8(&bytes[4..4 + n])?.to_string();
                if images.insert(id, bytes[4 + n..].to_vec()).is_some() {
                    return Err(invalid("duplicate binary payload identifier"));
                }
                continue;
            }
            if message.channel.message_encoding != "json" {
                return Err(invalid("unsupported session message encoding"));
            }
            let mut record: Record = serde_json::from_slice(&message.data)?;
            if !ids.insert(record.meta.id.clone()) {
                return Err(invalid("duplicate message identity"));
            }
            if record.meta.source_ns != message.publish_time
                || record.meta.received_ns != message.log_time
                || record.meta.topic != message.channel.topic
            {
                return Err(invalid("message clocks/topic disagree with MCAP envelope"));
            }
            if let Payload::Image(image) = &mut record.payload {
                let bytes = images
                    .remove(&image.payload_id)
                    .ok_or_else(|| invalid("missing image payload"))?;
                if bytes.len() != image.byte_len || hash_bytes(&bytes) != image.sha256 {
                    return Err(invalid("image payload length/hash mismatch"));
                }
                image.bytes = bytes.into();
            }
            records.push(record);
        }
        if !images.is_empty() {
            return Err(invalid("unreferenced image payload"));
        }
        if records.len() as u64 != report.written || report.written != report.accepted {
            return Err(invalid("session record counts do not match final report"));
        }
        Ok(Self {
            path: path.into(),
            manifest,
            report,
            records,
        })
    }
    pub fn records(&self) -> &[Record] {
        &self.records
    }
    /// Recorded source, publication and receipt clocks are preserved verbatim.
    /// The consumer decides how a replay clock advances; this iterator never
    /// opens serial devices, sleeps on wall time or publishes into a live graph.
    pub fn replay(&self) -> impl Iterator<Item = ReplayFrame<'_>> {
        self.records
            .iter()
            .enumerate()
            .map(|(recorded_index, record)| ReplayFrame {
                recorded_index,
                record,
            })
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ReplayFrame<'a> {
    pub recorded_index: usize,
    pub record: &'a Record,
}
