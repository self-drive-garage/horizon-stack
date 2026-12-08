//! Replay sources hold immutable recordings and no hardware capability.
use crate::{Result, contracts::*, deployment::*, registry::output};
use serde::{Deserialize, Serialize};
use std::{path::Path, sync::Arc};
use xiaobots_data::{ActionSample, ImagePayload, MessageMeta, Payload, Record, Session};
use xiaobots_runtime::*;

pub const PROVENANCE_TOPIC: &str = "/runtime/replay-provenance";
pub const PROVENANCE_PORT: &str = "__replay_provenance";
pub const PROVENANCE_SCHEMA: &str = "xiaobots.replay-provenance.v1";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplayParent {
    pub session_id: String,
    pub manifest_sha256: String,
    pub mcap_sha256: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplayOrigin {
    /// Index in this invocation's ordered output_ids, before the provenance output.
    pub output_index: usize,
    pub original: MessageMeta,
    pub parent_candidate_message_id: Option<String>,
    /// Filled by Capture only after joining the accepted invocation's output IDs.
    pub replay_message_id: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplayProvenance {
    pub schema: String,
    pub parent: ReplayParent,
    pub mappings: Vec<ReplayOrigin>,
}

pub struct ReplaySession {
    pub session: Session,
    pub start_ns: u64,
    pub origin_ns: u64,
}
impl ReplaySession {
    pub fn open(path: &Path, start_ns: u64) -> Result<Self> {
        let session = Session::open(path)?;
        let origin_ns = session
            .records()
            .iter()
            .map(|r| r.meta.received_ns)
            .min()
            .unwrap_or(0);
        Ok(Self {
            session,
            start_ns,
            origin_ns,
        })
    }
    fn shift(&self, value: u64) -> Result<u64> {
        if value >= self.origin_ns {
            self.start_ns.checked_add(value - self.origin_ns)
        } else {
            self.start_ns.checked_sub(self.origin_ns - value)
        }
        .ok_or_else(|| "replay clock mapping overflow".into())
    }
}

/// Replace source/hardware gateway components; processing components stay intact.
pub fn prepare(mut d: Deployment, path: &Path) -> Result<Deployment> {
    let path = std::fs::canonicalize(path)?;
    let session = Session::open(&path)?;
    d.mode = ExecutionMode::Replay;
    d.actuation_enabled = false;
    d.name = format!("{}-replay", d.name);
    d.metadata
        .insert("replay_session".into(), path.to_string_lossy().into_owned());
    d.metadata
        .insert("parent_session_id".into(), session.manifest.session_id);
    d.metadata.insert(
        "parent_manifest_sha256".into(),
        session.report.manifest_sha256,
    );
    d.metadata
        .insert("parent_mcap_sha256".into(), session.report.mcap_sha256);
    if d.topics.iter().any(|t| t.name == PROVENANCE_TOPIC)
        || d.components
            .iter()
            .any(|c| c.outputs.contains_key(PROVENANCE_PORT))
    {
        return Err("deployment uses reserved replay provenance topic or port".into());
    }
    d.topics.push(TopicConfig {
        name: PROVENANCE_TOPIC.into(),
        message_type: MessageType::Json,
        delivery: DeliveryPolicy::Bounded {
            capacity: 128,
            overflow: OverflowPolicy::DropNewest,
        },
    });
    for c in &mut d.components {
        if c.component.starts_with("source.")
            || c.component.starts_with("hardware.")
            || c.component.starts_with("gateway.jetcar_")
        {
            c.component = "source.replay".into();
            c.inputs.clear();
            c.dependencies.clear();
            c.parameters = serde_json::Value::Null;
            c.trigger = Trigger::Periodic {
                period_ns: 1_000_000,
            };
            c.input_selection = InputSelection::Latest;
            c.outputs
                .insert(PROVENANCE_PORT.into(), PROVENANCE_TOPIC.into());
        }
    }
    d.validate()?;
    Ok(d)
}

pub fn register(
    builder: RuntimeBuilder,
    bus: &Bus,
    d: &Deployment,
    c: &ComponentConfig,
    replay: Arc<ReplaySession>,
) -> Result<RuntimeBuilder> {
    if d.mode != ExecutionMode::Replay {
        return Err("recorded source requires replay mode".into());
    }
    let mut spec = c.spec();
    if c.output(PROVENANCE_PORT)? != PROVENANCE_TOPIC {
        return Err("replay provenance output must use reserved topic".into());
    }
    let provenance = output::<serde_json::Value>(bus, d, c, &mut spec, PROVENANCE_PORT)?;
    type Encode = Box<dyn Fn(&Record, Stamp, &ReplaySession) -> Result<Publication> + Send>;
    let mut encoders = std::collections::BTreeMap::<String, Encode>::new();
    for (port, name) in &c.outputs {
        if port == PROVENANCE_PORT {
            continue;
        }
        macro_rules! json_output {
            ($ty:ty) => {{
                let topic = output::<$ty>(bus, d, c, &mut spec, port)?;
                encoders.insert(
                    name.clone(),
                    Box::new(move |r, stamp, _| {
                        let Payload::Json(v) = &r.payload else {
                            return Err("replay payload contract mismatch".into());
                        };
                        Ok(Publication::new(
                            &topic,
                            serde_json::from_value::<$ty>(v.clone())?,
                            stamp,
                        ))
                    }),
                );
            }};
        }
        match d.topic(name)?.message_type {
            MessageType::Image => {
                let topic = output::<ImagePayload>(bus, d, c, &mut spec, port)?;
                encoders.insert(
                    name.clone(),
                    Box::new(move |r, stamp, _| {
                        let Payload::Image(img) = &r.payload else {
                            return Err("replay image contract mismatch".into());
                        };
                        let mut img = img.clone();
                        img.capture_metadata
                            .insert("replay_origin_message".into(), r.meta.id.clone());
                        img.capture_metadata.insert(
                            "replay_original_source_ns".into(),
                            r.meta.source_ns.to_string(),
                        );
                        Ok(Publication::new(&topic, img, stamp))
                    }),
                );
            }
            MessageType::Operator => json_output!(OperatorState),
            MessageType::JetcarFeedback => {
                let topic = output::<crate::robot::FeedbackMessage>(bus, d, c, &mut spec, port)?;
                encoders.insert(
                    name.clone(),
                    Box::new(move |r, stamp, clock| {
                        let Payload::Json(v) = &r.payload else {
                            return Err("replay feedback contract mismatch".into());
                        };
                        let mut message: crate::robot::FeedbackMessage =
                            serde_json::from_value(v.clone())?;
                        message.received_ns = clock.shift(message.received_ns)?;
                        Ok(Publication::new(&topic, message, stamp))
                    }),
                );
            }
            MessageType::Authority => {
                let topic = output::<Authority>(bus, d, c, &mut spec, port)?;
                encoders.insert(
                    name.clone(),
                    Box::new(move |r, stamp, _| {
                        let Payload::Authority(a) = &r.payload else {
                            return Err("replay authority contract mismatch".into());
                        };
                        Ok(Publication::new(
                            &topic,
                            Authority {
                                generation: a.generation,
                                selected_source: a.source.clone().unwrap_or_default(),
                                armed: a.armed,
                                reason: format!("recorded: {}", a.reason),
                            },
                            stamp,
                        ))
                    }),
                );
            }
            MessageType::Selected => {
                let topic = output::<SelectedAction>(bus, d, c, &mut spec, port)?;
                encoders.insert(
                    name.clone(),
                    Box::new(move |r, stamp, clock| {
                        let Payload::Action(a) = &r.payload else {
                            return Err("replay action contract mismatch".into());
                        };
                        let candidate = candidate(a, r, clock)?;
                        Ok(Publication::new(
                            &topic,
                            SelectedAction {
                                candidate,
                                decision_ns: clock.shift(a.decision_ns)?,
                                evidence_ns: stamp.source_time_ns,
                                stage: a.stage,
                                candidate_message_id: None,
                                command_id: Some(a.command_id.clone()),
                            },
                            stamp,
                        ))
                    }),
                );
            }
            MessageType::Json => json_output!(serde_json::Value),
            // Replaying already assembled/model-produced outputs would not rerun those components.
            other => {
                return Err(
                    format!("{other:?} is not a supported external source contract").into(),
                );
            }
        }
    }
    let mut indices: Vec<usize> = replay
        .session
        .records()
        .iter()
        .enumerate()
        .filter_map(|(i, r)| encoders.contains_key(&r.meta.topic).then_some(i))
        .collect();
    indices.sort_by_key(|&i| replay.session.records()[i].meta.received_ns);
    if indices.is_empty() {
        return Err(format!("no recorded source messages for {}", c.name).into());
    }
    let mut cursor = 0;
    Ok(builder.register(spec, move |ctx| {
        let mut publications = Vec::new();
        let mut mappings = Vec::new();
        while cursor < indices.len() && publications.len() < 32 {
            let record = &replay.session.records()[indices[cursor]];
            let due = replay
                .shift(record.meta.received_ns)
                .map_err(|e| NodeError(e.to_string()))?;
            if due > ctx.now_ns() {
                break;
            }
            // Unmapped device timestamps remain in payload metadata and cannot become policy observations.
            let source = if record.meta.clock_domain == "host_monotonic" {
                replay
                    .shift(record.meta.source_ns)
                    .map_err(|e| NodeError(e.to_string()))?
            } else {
                due
            };
            let mut stamp = Stamp::new(
                source,
                record
                    .meta
                    .cycle_id
                    .as_ref()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(record.meta.sequence),
            );
            stamp.published_time_ns = ctx.now_ns();
            stamp.expires_at_ns = source.saturating_add(1_000_000_000);
            publications.push(
                encoders[&record.meta.topic](record, stamp, &replay)
                    .map_err(|e| NodeError(e.to_string()))?,
            );
            mappings.push(ReplayOrigin {
                output_index: publications.len() - 1,
                original: record.meta.clone(),
                parent_candidate_message_id: match &record.payload {
                    Payload::Action(action) => action.candidate_message_id.clone(),
                    _ => None,
                },
                replay_message_id: None,
            });
            cursor += 1;
        }
        if !mappings.is_empty() {
            let evidence = ReplayProvenance {
                schema: PROVENANCE_SCHEMA.into(),
                parent: ReplayParent {
                    session_id: replay.session.manifest.session_id.clone(),
                    manifest_sha256: replay.session.report.manifest_sha256.clone(),
                    mcap_sha256: replay.session.report.mcap_sha256.clone(),
                },
                mappings,
            };
            publications.push(Publication::new(
                &provenance,
                serde_json::to_value(evidence).map_err(|e| NodeError(e.to_string()))?,
                Stamp::new(ctx.now_ns(), ctx.invocation_id),
            ));
        }
        Ok(publications)
    }))
}
fn candidate(a: &ActionSample, r: &Record, clock: &ReplaySession) -> Result<Candidate> {
    let field = |key: &str| {
        a.values
            .get(key)
            .copied()
            .ok_or_else(|| crate::Error::from(format!("missing action field {key}")))
    };
    let action = match a.contract.as_str() {
        "ground-speed-steering-v1" => GroundAction::SpeedSteering {
            speed_mps: field("speed")?,
            steering_rad: field("steering")?,
        },
        "jetcar-raw-actuators-v1" => GroundAction::RawActuators {
            left_permille: integer_field(a, "left", -1000, 1000)? as i16,
            right_permille: integer_field(a, "right", -1000, 1000)? as i16,
            servo_us: integer_field(a, "servo", 0, 2500)? as u16,
        },
        _ => return Err("unknown recorded action contract".into()),
    };
    Ok(Candidate {
        model_revision: a.model_revision.clone(),
        source: a.source.clone(),
        observation_id: r
            .meta
            .cycle_id
            .as_ref()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0),
        origin_ns: clock.shift(a.origin_ns.unwrap_or(r.meta.source_ns))?,
        valid_until_ns: clock.shift(a.valid_until_ns)?,
        authority_generation: a.authority_generation,
        sequence: a
            .command_id
            .rsplit(':')
            .next()
            .and_then(|v| v.parse().ok())
            .unwrap_or(r.meta.sequence),
        shadow: a.shadow,
        action,
    })
}

fn integer_field(a: &ActionSample, key: &str, min: i64, max: i64) -> Result<i64> {
    let value = *a.values.get(key).ok_or("missing integer actuator field")?;
    if !value.is_finite() || value.fract() != 0.0 || value < (min as f64) || value > (max as f64) {
        return Err(format!("invalid recorded integer actuator field {key}").into());
    }
    Ok(value as i64)
}
