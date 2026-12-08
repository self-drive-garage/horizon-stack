//! A real scheduler graph, delayed invocation evidence, MCAP readback and SFT export.
//! This fixture has no physical adapter or actuator capability.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use xiaobots::{
    capture::{CaptureConfig, CaptureSubmission, CaptureWorker},
    contracts::{Authority, Candidate, GroundAction, SelectedAction},
    deployment::{Deployment, ExecutionMode, MessageType, TopicConfig},
    registry::id_string,
};
use xiaobots_data::*;
use xiaobots_runtime::*;

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "xiaobots-capture-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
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
        name: "capture-test".into(),
        robot: "software-only".into(),
        mode: ExecutionMode::Simulation,
        actuation_enabled: false,
        groups: vec![],
        components: vec![],
        metadata: BTreeMap::new(),
        topics: vec![
            ("/image", MessageType::Image),
            ("/authority", MessageType::Authority),
            ("/selected", MessageType::Selected),
        ]
        .into_iter()
        .map(|(name, message_type)| TopicConfig {
            name: name.into(),
            message_type,
            delivery: DeliveryPolicy::Latest,
        })
        .collect(),
    }
}
fn manifest() -> RunManifest {
    let mut m = RunManifest::new("runtime-capture-test", "software-only");
    m.software_revision = "test-build".into();
    m.graph_revision = "fixture-graph-v1".into();
    m.config_revision = "fixture-config-v1".into();
    m.preprocessing_revision = "identity-mono8-v1".into();
    m.calibration_revisions
        .insert("front".into(), "synthetic-only".into());
    m.streams.push(StreamContract {
        topic: "/image".into(),
        schema: RECORD_SCHEMA.into(),
        clock_domain: "host_monotonic".into(),
        required: true,
        max_gap_ns: Some(15),
    });
    m
}
fn contract() -> ExportContract {
    ExportContract {
        version: "1".into(),
        build_revision: "fixture-export-v1".into(),
        observation_contract: "front-two-frames-v1".into(),
        action_contract: "ground-speed-steering-v1".into(),
        clock_domain: "host_monotonic".into(),
        observation_history_ns: 25,
        max_camera_skew_ns: 0,
        streams: vec![ObservationStream {
            topic: "/image".into(),
            schema: RECORD_SCHEMA.into(),
            sensor_id: "front".into(),
            frames: 2,
            max_age_ns: 25,
        }],
        label_stage: ActionStage::Selected,
        label_frame: "vehicle".into(),
        label_fields: BTreeMap::from([
            ("speed".into(), "m/s".into()),
            ("steering".into(), "rad".into()),
        ]),
        allowed_sources: BTreeSet::from(["demonstrator".into()]),
        require_input_lineage: true,
    }
}
fn spin(runtime: &mut Runtime, expected: u64) {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        runtime.step().unwrap();
        if runtime.metrics()["selection"].completed >= expected {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "graph stalled: {:?}",
            runtime.metrics()
        );
        thread::sleep(Duration::from_millis(1));
    }
}
#[test]
fn runtime_trace_join_preserves_causal_images_and_selected_label() {
    let temp = Temp::new();
    let session_path = temp.0.join("session");
    let recorder = Recorder::start(&session_path, manifest(), RecorderConfig::default()).unwrap();
    let bus = Bus::new();
    let d = deployment();
    let image = bus
        .topic::<ImagePayload>("/image", DeliveryPolicy::Latest)
        .unwrap();
    let authority = bus
        .topic::<Authority>("/authority", DeliveryPolicy::Latest)
        .unwrap();
    let selected = bus
        .topic::<SelectedAction>("/selected", DeliveryPolicy::Latest)
        .unwrap();
    let worker = CaptureWorker::start_with_config(
        &bus,
        &d,
        recorder.producer(),
        CaptureConfig {
            image_observer_capacity: 16,
            ..Default::default()
        },
    )
    .unwrap();
    let clock = Arc::new(ManualClock::new(0));
    let mut camera_spec = NodeSpec::new("camera", "sensors", Trigger::Periodic { period_ns: 10 });
    camera_spec.outputs = vec![
        PortSpec::new::<ImagePayload>("image", "/image"),
        PortSpec::new::<Authority>("authority", "/authority"),
    ];
    let mut selection_spec = NodeSpec::new(
        "selection",
        "selection",
        Trigger::OnInput {
            port: "image".into(),
        },
    );
    selection_spec.inputs = vec![
        PortSpec::new::<ImagePayload>("image", "/image"),
        PortSpec::new::<Authority>("authority", "/authority"),
    ];
    selection_spec.outputs = vec![PortSpec::new::<SelectedAction>("selected", "/selected")];
    let mut runtime = RuntimeBuilder::new(bus, clock.clone())
        .group(GroupSpec::new("sensors", 1, 4))
        .group(GroupSpec::new("selection", 1, 4))
        .register(camera_spec, move |ctx| {
            let now = ctx.scheduled_ns;
            let mut frame = ImagePayload::new(
                format!("frame-{now}"),
                "front",
                2,
                1,
                "mono8",
                vec![now as u8, 7],
            );
            frame.calibration_revision = "synthetic-only".into();
            frame.preprocessing_revision = "identity-mono8-v1".into();
            frame.frame = "front_optical".into();
            let mut publications = vec![Publication::new(
                &image,
                frame,
                Stamp::new(now, ctx.observation_id),
            )];
            if now == 0 {
                publications.push(Publication::new(
                    &authority,
                    Authority {
                        generation: 1,
                        selected_source: "demonstrator".into(),
                        armed: true,
                        reason: "software-only fixture".into(),
                    },
                    Stamp::new(now, ctx.observation_id),
                ));
            }
            Ok(publications)
        })
        .register(selection_spec, move |ctx| {
            if ctx.now_ns() < 30 {
                return Ok(vec![]);
            }
            let frame = ctx.input::<ImagePayload>("image")?;
            assert_eq!(frame.sensor_id, "front");
            let generation = ctx.input::<Authority>("authority")?.generation;
            let decision = ctx.now_ns();
            Ok(vec![Publication::new(
                &selected,
                SelectedAction {
                    candidate: Candidate {
                        source: "demonstrator".into(),
                        observation_id: ctx.observation_id,
                        origin_ns: ctx
                            .input_stamp("image")
                            .ok_or("missing image stamp")?
                            .source_time_ns,
                        valid_until_ns: 100,
                        authority_generation: generation,
                        sequence: 1,
                        shadow: false,
                        model_revision: None,
                        action: GroundAction::SpeedSteering {
                            speed_mps: 0.7,
                            steering_rad: 0.2,
                        },
                    },
                    decision_ns: decision,
                    stage: ActionStage::Selected,
                    evidence_ns: decision,
                    candidate_message_id: None,
                    command_id: None,
                },
                Stamp::new(decision, ctx.observation_id),
            )])
        })
        .build()
        .unwrap();
    for (i, time) in [0, 10, 20, 30].into_iter().enumerate() {
        clock.set(time);
        spin(&mut runtime, i as u64 + 1);
    }
    let shutdown = runtime.shutdown(Duration::from_secs(1));
    assert!(shutdown.completed);
    let traces = runtime.take_records();
    let selected_trace = traces
        .iter()
        .find(|r| r.component == "selection" && !r.output_ids.is_empty())
        .unwrap();
    assert!(selected_trace.accepted);
    let expected_inputs: Vec<_> = selected_trace.input_ids.iter().map(id_string).collect();
    assert_eq!(expected_inputs.len(), 2);
    // Publications commit before take_records reaches the capture worker. Delay
    // trace submission deliberately to exercise that real ordering race.
    thread::sleep(Duration::from_millis(20));
    assert_eq!(worker.submit(traces, 30), CaptureSubmission::Accepted);
    let capture_report = worker.finish(30).unwrap();
    assert_eq!(capture_report.missing_lineage, 0);
    assert!(capture_report.observer_drops.is_empty());
    assert_eq!(capture_report.captured_publications, 6);
    assert_eq!(capture_report.recorder_rejections, 0);
    let recording = recorder.finish().unwrap();
    assert_eq!(recording.dropped, 0);
    let session = Session::open(&session_path).unwrap();
    let action = session
        .records()
        .iter()
        .find(|r| matches!(r.payload, Payload::Action(_)))
        .unwrap();
    assert_eq!(action.meta.input_ids, expected_inputs);
    let output = temp.0.join("sft");
    let exported = export_sft(&session, &contract(), &output).unwrap();
    assert_eq!(exported.examples, 1, "{:?}", exported.excluded);
    let example: TrainingExample = serde_json::from_str(
        fs::read_to_string(output.join("examples.jsonl"))
            .unwrap()
            .trim(),
    )
    .unwrap();
    assert_eq!(example.action.stage, ActionStage::Selected);
    assert_eq!(example.action.values["speed"], 0.7);
    assert_eq!(example.action_meta.input_ids, expected_inputs);
    assert_eq!(example.consumed_inputs.len(), 2);
    assert_eq!(
        example
            .observations
            .iter()
            .map(|o| o.meta.source_ns)
            .collect::<Vec<_>>(),
        vec![20, 30]
    );
    for observation in &example.observations {
        assert_eq!(
            fs::read(output.join(&observation.file)).unwrap(),
            vec![observation.meta.source_ns as u8, 7]
        );
        assert!(observation.meta.received_ns <= example.decision_ns);
    }
}
