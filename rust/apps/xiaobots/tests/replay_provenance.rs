//! Original message identity is scoped to an immutable parent recording, even
//! when batched replay assigns new IDs and reruns downstream components.
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use xiaobots::{
    capture::CaptureWorker,
    contracts::OperatorState,
    deployment::*,
    registry,
    replay::{self, ReplayProvenance},
    robot::FeedbackMessage,
};
use xiaobots_data::*;
use xiaobots_runtime::*;

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "replay-provenance-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn component(name: &str, kind: &str, outputs: &[(&str, &str)]) -> ComponentConfig {
    ComponentConfig {
        name: name.into(),
        component: kind.into(),
        group: "workers".into(),
        inputs: BTreeMap::new(),
        outputs: outputs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        trigger: Trigger::Periodic {
            period_ns: 1_000_000,
        },
        dependencies: vec![],
        input_selection: InputSelection::Latest,
        timing: Timing {
            execution_budget_ns: 100_000_000,
            deadline_ns: 100_000_000,
            max_input_age_ns: 1_000_000_000,
            overrun: OverrunPolicy::Fault,
        },
        parameters: serde_json::json!({"serial_device":"/must/never/open","gamepad_device":"/must/never/open","device":"/must/never/open"}),
    }
}
fn deployment() -> Deployment {
    Deployment {
        schema_version: 1,
        name: "historical-live".into(),
        robot: "jetcar".into(),
        mode: ExecutionMode::Live,
        actuation_enabled: true,
        groups: vec![GroupSpec::new("workers", 3, 16)],
        metadata: BTreeMap::new(),
        topics: [
            ("/image", MessageType::Image),
            ("/operator", MessageType::Operator),
            ("/feedback", MessageType::JetcarFeedback),
            ("/selected", MessageType::Selected),
        ]
        .into_iter()
        .map(|(name, message_type)| TopicConfig {
            name: name.into(),
            message_type,
            delivery: DeliveryPolicy::Latest,
        })
        .collect(),
        components: vec![
            component("camera", "source.v4l2", &[("image", "/image")]),
            component("operator", "source.dualsense", &[("operator", "/operator")]),
            component(
                "gateway",
                "gateway.jetcar_manual",
                &[("feedback", "/feedback"), ("selected", "/selected")],
            ),
        ],
    }
}
fn meta(id: &str, topic: &str, index: u64) -> MessageMeta {
    let mut m = MessageMeta::new(id, topic, 1_000_000 + index);
    m.published_ns = m.source_ns + 20;
    m.received_ns = m.source_ns + 30;
    m.sequence = index;
    m.cycle_id = Some(format!("{index}"));
    m.input_ids = vec![format!("original-hardware:{index}")];
    m
}

#[test]
fn every_replayed_type_maps_to_exact_parent_metadata_and_content_hashes() {
    let temp = Temp::new();
    let parent_path = temp.0.join("parent");
    let recorder = Recorder::start(
        &parent_path,
        RunManifest::new("original-session", "jetcar"),
        RecorderConfig {
            queue_capacity: 512,
            ..Default::default()
        },
    )
    .unwrap();
    let producer = recorder.producer();
    let mut image = ImagePayload::new(
        "raw-frame",
        "front",
        2,
        2,
        "RG10",
        vec![1, 2, 3, 4, 5, 6, 7, 8],
    );
    image.row_stride_bytes = Some(4);
    image
        .capture_metadata
        .insert("driver_sequence".into(), "88".into());
    let mut records = vec![Record {
        meta: meta("parent-image", "/image", 1),
        payload: Payload::Image(image),
    }];
    // More than32 source records exercises independent batch indices and IDs.
    for n in 0..37 {
        records.push(Record {
            meta: meta(&format!("parent-operator-{n}"), "/operator", n + 2),
            payload: Payload::Json(
                serde_json::to_value(OperatorState {
                    healthy: true,
                    fresh: true,
                    neutral: true,
                    ..Default::default()
                })
                .unwrap(),
            ),
        });
    }
    let feedback = FeedbackMessage {
        feedback: Some(
            xiaobots_jetcar::simulation::Simulator::new(
                xiaobots_jetcar::control::synthetic_config(),
            )
            .snapshot(),
        ),
        received_ns: 1_000_039,
        connected: true,
        fault: None,
        stop_acknowledged: true,
    };
    records.push(Record {
        meta: meta("parent-feedback", "/feedback", 39),
        payload: Payload::Json(serde_json::to_value(feedback).unwrap()),
    });
    let mut action_meta = meta("parent-ack", "/selected", 40);
    action_meta.input_ids = vec!["parent-candidate".into()];
    records.push(Record {
        meta: action_meta,
        payload: Payload::Action(ActionSample {
            stage: ActionStage::Acknowledged,
            source: "human".into(),
            shadow: false,
            authority_generation: 7,
            command_id: "jetcar:77:99".into(),
            candidate_message_id: Some("parent-candidate".into()),
            contract: "jetcar-raw-actuators-v1".into(),
            frame: "vehicle".into(),
            units: BTreeMap::from([
                ("left".into(), "permille".into()),
                ("right".into(), "permille".into()),
                ("servo".into(), "us_zero_means_hold".into()),
            ]),
            values: BTreeMap::from([
                ("left".into(), 10.0),
                ("right".into(), 10.0),
                ("servo".into(), 1500.0),
            ]),
            origin_ns: Some(1_000_001),
            decision_ns: 1_000_020,
            valid_until_ns: 1_100_000,
            model_revision: None,
            diagnostics: None,
        }),
    });
    for record in records {
        assert_eq!(producer.try_record(record), EnqueueOutcome::Accepted);
    }
    recorder.finish().unwrap();
    let parent = Session::open(&parent_path).unwrap();
    let d = replay::prepare(deployment(), &parent_path).unwrap();
    assert_eq!(d.mode, ExecutionMode::Replay);
    assert!(!d.actuation_enabled);
    assert!(
        d.components
            .iter()
            .all(|c| c.component == "source.replay" && c.parameters.is_null())
    );
    let clock = Arc::new(ManualClock::new(1_000_000_000));
    let mut runtime = registry::build(&d, clock.clone()).unwrap();
    let child_path = temp.0.join("child");
    let mut manifest = RunManifest::new("replayed-session", "jetcar");
    manifest
        .parent_sessions
        .push(parent.manifest.session_id.clone());
    let recorder = Recorder::start(
        &child_path,
        manifest,
        RecorderConfig {
            queue_capacity: 512,
            ..Default::default()
        },
    )
    .unwrap();
    let capture = CaptureWorker::start(runtime.bus(), &d, recorder.producer()).unwrap();
    for _ in 0..5 {
        clock.advance(1_000_000).unwrap();
        let began = Instant::now();
        loop {
            runtime.step().unwrap();
            if runtime.metrics().values().all(|m| !m.running) {
                break;
            }
            assert!(began.elapsed() < Duration::from_secs(2));
            std::thread::yield_now();
        }
        capture.submit(runtime.take_records(), clock.now_ns());
    }
    assert!(
        runtime
            .metrics()
            .values()
            .all(|m| m.errors == 0 && m.discarded == 0)
    );
    assert!(runtime.shutdown(Duration::from_secs(1)).completed);
    capture.submit(runtime.take_records(), clock.now_ns());
    let report = capture.finish(clock.now_ns()).unwrap();
    assert_eq!(report.missing_lineage, 0, "{report:?}");
    recorder.finish().unwrap();
    let child = Session::open(&child_path).unwrap();
    let expected: BTreeMap<_, _> = parent
        .records()
        .iter()
        .map(|r| (r.meta.id.clone(), r.meta.clone()))
        .collect();
    let child_ids: BTreeMap<_, _> = child
        .records()
        .iter()
        .map(|r| (r.meta.id.clone(), r))
        .collect();
    let mut mapped = BTreeMap::new();
    let mut batches = 0;
    for record in child
        .records()
        .iter()
        .filter(|r| r.meta.topic == replay::PROVENANCE_TOPIC)
    {
        batches += 1;
        let Payload::Json(json) = &record.payload else {
            panic!("non-JSON provenance")
        };
        let provenance: ReplayProvenance = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(provenance.parent.session_id, parent.manifest.session_id);
        assert_eq!(
            provenance.parent.manifest_sha256,
            parent.report.manifest_sha256
        );
        assert_eq!(provenance.parent.mcap_sha256, parent.report.mcap_sha256);
        for mapping in provenance.mappings {
            assert_eq!(&mapping.original, &expected[&mapping.original.id]);
            let new = mapping.replay_message_id.as_ref().unwrap();
            assert_ne!(new, &mapping.original.id);
            assert_eq!(child_ids[new].meta.topic, mapping.original.topic);
            assert!(record.meta.input_ids.contains(new));
            if mapping.original.id == "parent-ack" {
                assert_eq!(
                    mapping.parent_candidate_message_id.as_deref(),
                    Some("parent-candidate")
                );
            }
            assert!(mapped.insert(mapping.original.id, new.clone()).is_none());
        }
    }
    assert_eq!(mapped.len(), 40);
    assert_eq!(batches, 4);
    let raw = child_ids[&mapped["parent-image"]];
    let Payload::Image(image) = &raw.payload else {
        panic!("image missing")
    };
    assert_eq!(&*image.bytes, &[1, 2, 3, 4, 5, 6, 7, 8]);
    let ack = child_ids[&mapped["parent-ack"]];
    let Payload::Action(action) = &ack.payload else {
        panic!("ACK missing")
    };
    assert_eq!(action.stage, ActionStage::Acknowledged);
    assert_eq!(action.command_id, "jetcar:77:99");
    assert!(action.candidate_message_id.is_none());
    assert!(
        ack.meta.input_ids.is_empty(),
        "parent candidate must not become a fake local dependency"
    );
}
