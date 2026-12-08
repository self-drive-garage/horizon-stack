use crate::record::write_new_json;
use crate::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObservationStream {
    pub topic: String,
    pub schema: String,
    pub sensor_id: String,
    pub frames: usize,
    pub max_age_ns: u64,
}

/// Export only a concrete, versioned action contract. This initial exporter
/// supports low-level action labels; it does not invent future trajectories or
/// language labels from joystick commands.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExportContract {
    pub version: String,
    pub build_revision: String,
    pub observation_contract: String,
    pub action_contract: String,
    pub clock_domain: String,
    pub observation_history_ns: u64,
    pub max_camera_skew_ns: u64,
    pub streams: Vec<ObservationStream>,
    pub label_stage: ActionStage,
    pub label_frame: String,
    /// Exact label fields and units; absent measurements are never defaulted.
    pub label_fields: BTreeMap<String, String>,
    pub allowed_sources: BTreeSet<String>,
    pub require_input_lineage: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObservationRef {
    pub meta: MessageMeta,
    pub image: ImagePayload,
    pub file: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TrainingExample {
    pub format: String,
    pub source_session: String,
    pub source_mcap_sha256: String,
    pub source_manifest_sha256: String,
    pub parent_sessions: Vec<String>,
    pub segment_id: String,
    pub authority: AuthorityEvent,
    pub observation_contract: String,
    pub action_contract: String,
    pub dataset_build_revision: String,
    pub preprocessing_revision: String,
    pub calibration_revisions: BTreeMap<String, String>,
    pub graph_revision: String,
    pub config_revision: String,
    pub software_revision: String,
    pub decision_ns: u64,
    pub clock_domain: String,
    pub observations: Vec<ObservationRef>,
    pub action_meta: MessageMeta,
    pub action: ActionSample,
    pub consumed_inputs: Vec<MessageMeta>,
    pub label_origin: String,
    pub filters: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ExportReport {
    pub format: String,
    pub source_session: String,
    pub source_mcap_sha256: String,
    pub source_manifest_sha256: String,
    pub examples: u64,
    pub excluded: BTreeMap<String, u64>,
    pub contract: Option<ExportContract>,
}

pub fn export_sft(
    session: &Session,
    contract: &ExportContract,
    output: impl AsRef<Path>,
) -> Result<ExportReport> {
    validate_contract(contract)?;
    let output = output.as_ref();
    fs::create_dir(output)?;
    fs::create_dir(output.join("payloads"))?;
    let mut file = BufWriter::new(File::create_new(output.join("examples.jsonl"))?);
    let mut report = ExportReport {
        format: "xiaobots.sft-export.v1".into(),
        source_session: session.manifest.session_id.clone(),
        source_mcap_sha256: session.report.mcap_sha256.clone(),
        source_manifest_sha256: session.report.manifest_sha256.clone(),
        contract: Some(contract.clone()),
        ..ExportReport::default()
    };
    let by_id: BTreeMap<_, _> = session
        .records()
        .iter()
        .map(|r| (r.meta.id.as_str(), r))
        .collect();
    let mut written_payloads = BTreeSet::new();
    for record in session.records() {
        let Payload::Action(action) = &record.payload else {
            continue;
        };
        if action.stage != contract.label_stage {
            continue;
        }
        let result = build_example(session, contract, record, action, &by_id);
        match result {
            Err(reason) => {
                *report.excluded.entry(reason.to_string()).or_default() += 1;
            }
            Ok(example) => {
                for observation in &example.observations {
                    if written_payloads.insert(observation.image.sha256.clone()) {
                        let mut image = File::create_new(output.join(&observation.file))?;
                        image.write_all(&observation.image.bytes)?;
                        image.sync_all()?;
                    }
                }
                serde_json::to_writer(&mut file, &example)?;
                file.write_all(b"\n")?;
                report.examples += 1;
            }
        }
    }
    file.flush()?;
    file.get_ref().sync_all()?;
    write_new_json(&output.join("manifest.json"), &report)?;
    Ok(report)
}

fn validate_contract(c: &ExportContract) -> Result<()> {
    if c.version.is_empty()
        || c.build_revision.is_empty()
        || c.observation_contract.is_empty()
        || c.action_contract.is_empty()
        || c.clock_domain.is_empty()
        || c.streams.is_empty()
        || c.streams.iter().any(|s| {
            s.frames == 0 || s.topic.is_empty() || s.schema.is_empty() || s.sensor_id.is_empty()
        })
        || c.label_fields.is_empty()
        || c.allowed_sources.is_empty()
        || c.label_frame.is_empty()
    {
        return Err(invalid(
            "export requires complete observation/action/provenance contracts",
        ));
    }
    if c.label_stage == ActionStage::Candidate {
        return Err(invalid(
            "candidate/shadow predictions are not demonstrated action labels",
        ));
    }
    let topics: BTreeSet<_> = c.streams.iter().map(|s| &s.topic).collect();
    if topics.len() != c.streams.len() {
        return Err(invalid("duplicate observation stream"));
    }
    Ok(())
}

type FilterResult<T> = std::result::Result<T, &'static str>;
fn build_example(
    session: &Session,
    c: &ExportContract,
    record: &Record,
    action: &ActionSample,
    by_id: &BTreeMap<&str, &Record>,
) -> FilterResult<TrainingExample> {
    if action.shadow {
        return Err("shadow_prediction");
    }
    if !c.allowed_sources.contains(&action.source) {
        return Err("unapproved_label_source");
    }
    if action.contract != c.action_contract
        || action.frame != c.label_frame
        || action.units != c.label_fields
        || action.values.len() != c.label_fields.len()
        || c.label_fields
            .keys()
            .any(|k| !action.values.contains_key(k))
        || action.values.values().any(|v| !v.is_finite())
    {
        return Err("action_contract_mismatch");
    }
    if record.meta.clock_domain != c.clock_domain
        || record.meta.receipt_clock_domain != c.clock_domain
    {
        return Err("unmapped_action_clock");
    }
    if action.valid_until_ns < action.decision_ns || record.meta.source_ns < action.decision_ns {
        return Err("invalid_action_time");
    }
    if action.stage != ActionStage::Measured && record.meta.source_ns > action.valid_until_ns {
        return Err("expired_command_label");
    }
    if session.report.dropped != 0 || session.report.rejected != 0 {
        // Counters cover arbitrary source clocks/topics; do not pretend we can
        // reconstruct which windows escaped a global queue overflow.
        return Err("session_has_recorder_drops");
    }
    let start = action.decision_ns.saturating_sub(c.observation_history_ns);
    // Heartbeats repeat authority snapshots. Only a changed generation,
    // selected source or armed state starts a new segment.
    let mut snapshots: Vec<_> = session
        .records()
        .iter()
        .filter_map(|r| match &r.payload {
            Payload::Authority(a)
                if r.meta.clock_domain == c.clock_domain
                    && r.meta.receipt_clock_domain == c.clock_domain =>
            {
                Some((r, a))
            }
            _ => None,
        })
        .collect();
    snapshots.sort_by_key(|(r, _)| (r.meta.source_ns, r.meta.published_ns, r.meta.sequence));
    let mut transitions: Vec<(&Record, &AuthorityEvent)> = Vec::new();
    for snapshot in snapshots {
        if transitions.last().is_none_or(|(_, previous)| {
            previous.generation != snapshot.1.generation
                || previous.source != snapshot.1.source
                || previous.armed != snapshot.1.armed
        }) {
            transitions.push(snapshot);
        }
    }
    let (authority_record, authority) = transitions
        .iter()
        .copied()
        .filter(|(r, _)| {
            r.meta.source_ns <= action.decision_ns
                && r.meta.published_ns <= action.decision_ns
                && r.meta.received_ns <= action.decision_ns
        })
        .max_by_key(|(r, _)| r.meta.source_ns)
        .ok_or("missing_authority")?;
    if !authority.armed
        || authority.generation != action.authority_generation
        || authority.source.as_deref() != Some(action.source.as_str())
    {
        return Err("authority_mismatch");
    }
    if authority_record.meta.source_ns > start {
        return Err("window_crosses_authority_transition");
    }
    if transitions.iter().any(|(r, _)| {
        r.meta.source_ns > action.decision_ns && r.meta.source_ns <= record.meta.source_ns
    }) {
        return Err("label_crosses_authority_transition");
    }
    for r in session.records() {
        if let Payload::Gap(gap) = &r.payload
            && gap.start_ns <= record.meta.source_ns
            && gap.end_ns >= start
        {
            return Err("explicit_data_gap");
        }
    }
    for required in session.manifest.streams.iter().filter(|s| s.required) {
        if required.clock_domain != c.clock_domain {
            return Err("unmapped_required_stream_clock");
        }
        let mut samples: Vec<_> = session
            .records()
            .iter()
            .filter(|r| {
                r.meta.topic == required.topic
                    && r.meta.clock_domain == required.clock_domain
                    && r.meta.schema == required.schema
            })
            .collect();
        samples.sort_by_key(|r| r.meta.source_ns);
        if samples.is_empty() {
            return Err("missing_required_stream");
        }
        if let Some(max_gap) = required.max_gap_ns {
            let available: Vec<_> = samples
                .iter()
                .filter(|r| {
                    r.meta.source_ns <= action.decision_ns
                        && r.meta.received_ns <= action.decision_ns
                        && r.meta.published_ns <= action.decision_ns
                })
                .collect();
            let latest = available.last().ok_or("required_stream_unavailable")?;
            if action.decision_ns.saturating_sub(latest.meta.source_ns) > max_gap {
                return Err("required_stream_stale");
            }
            if available.windows(2).any(|pair| {
                pair[1].meta.source_ns >= start
                    && pair[1]
                        .meta
                        .source_ns
                        .saturating_sub(pair[0].meta.source_ns)
                        > max_gap
            }) {
                return Err("required_stream_time_gap");
            }
        }
        if samples.windows(2).any(|pair| {
            pair[1].meta.source_ns >= start
                && pair[0].meta.source_ns <= action.decision_ns
                && pair[1].meta.sequence != pair[0].meta.sequence.saturating_add(1)
        }) {
            return Err("required_stream_sequence_gap");
        }
    }
    let mut observations = Vec::new();
    let mut latest_times = Vec::new();
    for stream in &c.streams {
        if !session.manifest.streams.iter().any(|s| {
            s.topic == stream.topic
                && s.schema == stream.schema
                && s.clock_domain == c.clock_domain
                && s.required
        }) {
            return Err("observation_missing_capture_contract");
        }
        let mut candidates: Vec<_> = session
            .records()
            .iter()
            .filter_map(|r| match &r.payload {
                Payload::Image(image)
                    if r.meta.topic == stream.topic
                        && r.meta.schema == stream.schema
                        && image.sensor_id == stream.sensor_id
                        && r.meta.clock_domain == c.clock_domain
                        && r.meta.receipt_clock_domain == c.clock_domain
                        && r.meta.source_ns >= start
                        && r.meta.source_ns <= action.decision_ns
                        && r.meta.published_ns <= action.decision_ns
                        && r.meta.received_ns <= action.decision_ns =>
                {
                    Some((r, image))
                }
                _ => None,
            })
            .collect();
        candidates.sort_by_key(|(r, _)| (r.meta.source_ns, r.meta.sequence));
        if candidates.len() < stream.frames {
            return Err("insufficient_causal_images");
        }
        let candidates = &candidates[candidates.len() - stream.frames..];
        if candidates
            .iter()
            .any(|(r, _)| action.decision_ns.saturating_sub(r.meta.source_ns) > stream.max_age_ns)
        {
            return Err("stale_observation_window");
        }
        let last = candidates.last().ok_or("insufficient_causal_images")?;
        latest_times.push(last.0.meta.source_ns);
        for (r, image) in candidates {
            if image.calibration_revision.is_empty() || image.preprocessing_revision.is_empty() {
                return Err("missing_image_provenance");
            }
            if session.manifest.calibration_revisions.get(&image.sensor_id)
                != Some(&image.calibration_revision)
                || session.manifest.preprocessing_revision != image.preprocessing_revision
            {
                return Err("image_provenance_mismatch");
            }
            observations.push(ObservationRef {
                meta: r.meta.clone(),
                image: (*image).clone(),
                file: format!("payloads/{}.bin", image.sha256),
            });
        }
    }
    if latest_times.iter().max().unwrap() - latest_times.iter().min().unwrap()
        > c.max_camera_skew_ns
    {
        return Err("camera_skew");
    }
    if c.require_input_lineage && record.meta.input_ids.is_empty() {
        return Err("missing_decision_lineage");
    }
    if let Some(id) = &action.candidate_message_id {
        let original = by_id.get(id.as_str()).ok_or("missing_original_candidate")?;
        let Payload::Action(candidate) = &original.payload else {
            return Err("invalid_original_candidate");
        };
        if candidate.stage != ActionStage::Candidate
            || candidate.shadow
            || candidate.source != action.source
            || candidate.authority_generation != action.authority_generation
            || candidate.values != action.values
            || candidate.units != action.units
            || candidate.contract != action.contract
        {
            return Err("original_candidate_mismatch");
        }
        if record.meta.input_ids.as_slice() != std::slice::from_ref(id) {
            return Err("decision_lineage_mismatch");
        }
    }
    let mut inputs = Vec::new();
    for id in &record.meta.input_ids {
        let input = by_id.get(id.as_str()).ok_or("missing_consumed_input")?;
        if input.meta.clock_domain != c.clock_domain
            || input.meta.receipt_clock_domain != c.clock_domain
            || input.meta.source_ns > action.decision_ns
            || input.meta.published_ns > action.decision_ns
            || input.meta.received_ns > action.decision_ns
        {
            return Err("noncausal_consumed_input");
        }
        inputs.push(input.meta.clone());
    }
    Ok(TrainingExample {
        format: "xiaobots.sft-example.v1".into(),
        source_session: session.manifest.session_id.clone(),
        source_mcap_sha256: session.report.mcap_sha256.clone(),
        source_manifest_sha256: session.report.manifest_sha256.clone(),
        parent_sessions: session.manifest.parent_sessions.clone(),
        segment_id: format!(
            "{}:{}:{}",
            session.manifest.session_id, authority.generation, authority_record.meta.id
        ),
        authority: authority.clone(),
        observation_contract: c.observation_contract.clone(),
        action_contract: c.action_contract.clone(),
        dataset_build_revision: c.build_revision.clone(),
        preprocessing_revision: session.manifest.preprocessing_revision.clone(),
        calibration_revisions: session.manifest.calibration_revisions.clone(),
        graph_revision: session.manifest.graph_revision.clone(),
        config_revision: session.manifest.config_revision.clone(),
        software_revision: session.manifest.software_revision.clone(),
        decision_ns: action.decision_ns,
        clock_domain: c.clock_domain.clone(),
        observations,
        action_meta: record.meta.clone(),
        action: action.clone(),
        consumed_inputs: inputs,
        label_origin: match action.stage {
            ActionStage::Candidate => unreachable!("contract rejects candidate labels"),
            ActionStage::Selected => "selected_command_demand",
            ActionStage::Transmitted => "transmitted_command_demand",
            ActionStage::Acknowledged => "acknowledged_command_demand",
            ActionStage::Measured => "measured_feedback",
        }
        .into(),
        filters: vec![
            "causal_observations".into(),
            "explicit_authority".into(),
            "no_recording_gaps".into(),
            "explicit_action_units".into(),
        ],
    })
}
