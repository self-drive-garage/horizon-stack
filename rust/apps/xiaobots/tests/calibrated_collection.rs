//! Real registered calibrated control + protocol simulator + camera publications,
//! captured through MCAP and exported with exact candidate lineage. No hardware.
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};
use xiaobots::{
    deployment::{ComponentConfig, Deployment, MessageType, TopicConfig},
    robot::ControlMessage,
    runner::{RunOptions, run},
};
use xiaobots_data::{
    ActionStage, ExportContract, ObservationStream, Payload, Session, TrainingExample, export_sft,
};
use xiaobots_runtime::{DeliveryPolicy, GroupSpec, InputSelection, Timing, Trigger};

struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
#[test]
fn calibrated_graph_capture_exports_all_command_stages_with_candidate_and_diagnostics() {
    let mut deployment = Deployment::load(
        &PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../deployments/jetcar-calibrated-simulation.json"),
    )
    .unwrap();
    deployment.groups.push(GroupSpec::new("camera", 1, 8));
    deployment.topics.push(TopicConfig {
        name: "/camera/front".into(),
        message_type: MessageType::Image,
        delivery: DeliveryPolicy::Latest,
    });
    deployment.components.push(ComponentConfig {
        name: "camera".into(),
        component: "source.synthetic_image".into(),
        group: "camera".into(),
        inputs: BTreeMap::new(),
        outputs: BTreeMap::from([("image".into(), "/camera/front".into())]),
        trigger: Trigger::Periodic {
            period_ns: 20_000_000,
        },
        dependencies: vec![],
        input_selection: InputSelection::Latest,
        timing: Timing::default(),
        parameters: json!({"sensor_id":"front","width":4,"height":4}),
    });
    let temp = Temp(std::env::temp_dir().join(format!(
            "xiaobots-calibrated-collection-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )));
    std::fs::create_dir(&temp.0).unwrap();
    let report = run(
        &deployment,
        RunOptions {
            duration: Duration::from_millis(1100),
            record: Some(temp.0.join("session")),
            websocket: None,
            stop: Arc::new(AtomicBool::new(false)),
        },
    )
    .unwrap();
    report.validate_health(&deployment).unwrap();
    let capture = report.capture.as_ref().unwrap();
    assert_eq!(capture.missing_lineage, 0, "{capture:?}");
    assert_eq!(capture.recorder_rejections, 0, "{capture:?}");
    let session = Session::open(temp.0.join("session")).unwrap();
    let candidates: Vec<_> = session
        .records()
        .iter()
        .filter(|r| r.meta.topic == "/jetcar/control")
        .collect();
    assert!(!candidates.is_empty());
    let mut found_steered_motion = false;
    for record in candidates {
        let Payload::Action(candidate) = &record.payload else {
            panic!("controller candidate missing typed action representation");
        };
        assert_eq!(candidate.stage, ActionStage::Candidate);
        let diagnostics: ControlMessage = serde_json::from_value(
            candidate
                .diagnostics
                .clone()
                .expect("full controller diagnostics"),
        )
        .unwrap();
        assert_eq!(candidate.source, diagnostics.candidate.source);
        assert_eq!(
            candidate.authority_generation,
            diagnostics.candidate.authority_generation
        );
        if let xiaobots::contracts::GroundAction::RawActuators {
            left_permille,
            right_permille,
            servo_us,
        } = diagnostics.candidate.action
        {
            assert_eq!(candidate.values["left"], f64::from(left_permille));
            assert_eq!(candidate.values["right"], f64::from(right_permille));
            assert_eq!(candidate.values["servo"], f64::from(servo_us));
            found_steered_motion |= left_permille != right_permille && right_permille != 0;
        } else {
            panic!("unexpected calibrated action contract");
        }
    }
    assert!(found_steered_motion);
    let mut contract = ExportContract {
        version: "xiaobots.sft-export.v1".into(),
        build_revision: "calibrated-test-v1".into(),
        observation_contract: "synthetic-front-v1".into(),
        action_contract: "jetcar-raw-actuators-v1".into(),
        clock_domain: "host_monotonic".into(),
        observation_history_ns: 100_000_000,
        max_camera_skew_ns: 0,
        streams: vec![ObservationStream {
            topic: "/camera/front".into(),
            schema: "xiaobots.record.v1".into(),
            sensor_id: "front".into(),
            frames: 1,
            max_age_ns: 100_000_000,
        }],
        label_stage: ActionStage::Selected,
        label_frame: "vehicle".into(),
        label_fields: BTreeMap::from([
            ("left".into(), "permille".into()),
            ("right".into(), "permille".into()),
            ("servo".into(), "us_zero_means_hold".into()),
        ]),
        allowed_sources: BTreeSet::from(["policy".into()]),
        require_input_lineage: true,
    };
    for (name, stage) in [
        ("selected", ActionStage::Selected),
        ("transmitted", ActionStage::Transmitted),
        ("acknowledged", ActionStage::Acknowledged),
    ] {
        contract.label_stage = stage;
        let output = temp.0.join(name);
        let exported = export_sft(&session, &contract, &output).unwrap();
        assert!(exported.examples > 0, "{name}: {exported:?}");
        assert!(
            !exported.excluded.contains_key("invalid_original_candidate"),
            "{exported:?}"
        );
        for line in std::fs::read_to_string(output.join("examples.jsonl"))
            .unwrap()
            .lines()
        {
            let example: TrainingExample = serde_json::from_str(line).unwrap();
            let original = example.action.candidate_message_id.as_ref().unwrap();
            assert_eq!(example.action_meta.input_ids, vec![original.clone()]);
            assert_eq!(example.consumed_inputs.len(), 1);
            assert_eq!(example.consumed_inputs[0].topic, "/jetcar/control");
            let Payload::Action(candidate) = &session
                .records()
                .iter()
                .find(|r| r.meta.id == *original)
                .unwrap()
                .payload
            else {
                panic!("candidate missing")
            };
            assert_eq!(candidate.values, example.action.values);
            assert!(candidate.diagnostics.is_some());
        }
    }
}
