use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tungstenite::{Message, client::IntoClientRequest};
use xiaobots_data::*;

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "xiaobots-data-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn manifest() -> RunManifest {
    let mut m = RunManifest::new("synthetic-drive", "synthetic_ackermann");
    m.graph_revision = "graph-1".into();
    m.config_revision = "config-2".into();
    m.software_revision = "commit-test".into();
    m.collection_profile = "synthetic-shadow".into();
    m.preprocessing_revision = "identity-1".into();
    m.calibration_revisions
        .insert("front".into(), "cal-1".into());
    m.streams.push(StreamContract {
        topic: "/front".into(),
        schema: "image.v1".into(),
        clock_domain: "host_monotonic".into(),
        required: true,
        max_gap_ns: Some(20),
    });
    m
}
fn authority(time: u64, generation: u64, source: &str) -> Record {
    Record {
        meta: MessageMeta::new(format!("authority-{generation}"), "/authority", time),
        payload: Payload::Authority(AuthorityEvent {
            generation,
            source: Some(source.into()),
            armed: true,
            reason: "test_handover".into(),
        }),
    }
}
fn image(time: u64, sequence: u64) -> Record {
    let mut meta = MessageMeta::new(format!("image-{sequence}"), "/front", time);
    meta.schema = "image.v1".into();
    meta.sequence = sequence;
    let mut image = ImagePayload::new(
        format!("pixels-{sequence}"),
        "front",
        2,
        1,
        "rgb8",
        vec![sequence as u8, 1, 2, 3, 4, 5],
    );
    image.calibration_revision = "cal-1".into();
    image.preprocessing_revision = "identity-1".into();
    image.frame = "front_optical".into();
    Record {
        meta,
        payload: Payload::Image(image),
    }
}
fn units() -> BTreeMap<String, String> {
    [
        ("speed".into(), "m/s".into()),
        ("steering".into(), "rad".into()),
    ]
    .into()
}
fn action(
    id: &str,
    decision: u64,
    stage: ActionStage,
    shadow: bool,
    source: &str,
    generation: u64,
) -> Record {
    let mut meta = MessageMeta::new(id, "/commands", decision);
    meta.input_ids = vec!["image-1".into(), "image-2".into()];
    meta.cycle_id = Some("cycle-test".into());
    Record {
        meta,
        payload: Payload::Action(ActionSample {
            stage,
            source: source.into(),
            shadow,
            authority_generation: generation,
            command_id: id.into(),
            candidate_message_id: None,
            contract: "ackermann.si.v1".into(),
            frame: "base_link".into(),
            units: units(),
            values: [("speed".into(), 0.4), ("steering".into(), 0.1)].into(),
            origin_ns: Some(decision),
            decision_ns: decision,
            valid_until_ns: decision + 10,
            model_revision: shadow.then(|| "test-policy-1".into()),
            diagnostics: None,
        }),
    }
}
fn contract() -> ExportContract {
    ExportContract {
        version: "v1".into(),
        build_revision: "export-test-1".into(),
        observation_contract: "front-2.v1".into(),
        action_contract: "ackermann.si.v1".into(),
        clock_domain: "host_monotonic".into(),
        observation_history_ns: 25,
        max_camera_skew_ns: 0,
        streams: vec![ObservationStream {
            topic: "/front".into(),
            schema: "image.v1".into(),
            sensor_id: "front".into(),
            frames: 2,
            max_age_ns: 25,
        }],
        label_stage: ActionStage::Selected,
        label_frame: "base_link".into(),
        label_fields: units(),
        allowed_sources: BTreeSet::from(["human".into()]),
        require_input_lineage: true,
    }
}
fn collect(path: &PathBuf, records: Vec<Record>) -> RecorderReport {
    let recorder = Recorder::start(path, manifest(), RecorderConfig::default()).unwrap();
    let producer = recorder.producer();
    for record in records {
        assert_eq!(producer.try_record(record), EnqueueOutcome::Accepted);
    }
    let report = recorder.finish().unwrap();
    assert_eq!(
        producer.try_record(authority(100, 42, "human")),
        EnqueueOutcome::Closed
    );
    report
}

#[test]
fn binary_images_commands_readback_replay_and_aligned_training_examples() {
    let temp = Temp::new();
    let path = temp.join("session");
    let records = vec![
        authority(0, 1, "human"),
        image(10, 1),
        image(20, 2),
        action("shadow", 30, ActionStage::Selected, true, "test-policy", 1),
        action("selected", 30, ActionStage::Selected, false, "human", 1),
        action(
            "transmitted",
            30,
            ActionStage::Transmitted,
            false,
            "human",
            1,
        ),
        action("ack", 30, ActionStage::Acknowledged, false, "human", 1),
    ];
    let report = collect(&path, records.clone());
    assert_eq!(report.written, 7);
    assert_eq!(report.dropped, 0);
    let session = Session::open(&path).unwrap();
    let replay: Vec<_> = session.replay().collect();
    assert_eq!(
        replay
            .iter()
            .map(|r| r.record.meta.id.as_str())
            .collect::<Vec<_>>(),
        records
            .iter()
            .map(|r| r.meta.id.as_str())
            .collect::<Vec<_>>()
    );
    assert_eq!(replay[1].record.meta.source_ns, 10);
    if let Payload::Image(img) = &session.records()[1].payload {
        assert_eq!(&*img.bytes, &[1, 1, 2, 3, 4, 5]);
        assert_eq!(img.byte_len, 6);
        assert_eq!(img.sha256.len(), 64);
    } else {
        panic!("missing binary image");
    }
    // Independent MCAP inspection: actual binary storage, no base64 JSON pixels.
    let raw = fs::read(path.join("session.mcap")).unwrap();
    let messages: Vec<_> = mcap::MessageStream::new(&raw)
        .unwrap()
        .map(|m| m.unwrap())
        .collect();
    assert_eq!(
        messages
            .iter()
            .filter(|m| m.channel.message_encoding == "xiaobots.binary.v1")
            .count(),
        2
    );
    let export_path = temp.join("export");
    let report = export_sft(&session, &contract(), &export_path).unwrap();
    assert_eq!(report.examples, 1);
    assert_eq!(report.excluded["shadow_prediction"], 1);
    let example: TrainingExample = serde_json::from_str(
        fs::read_to_string(export_path.join("examples.jsonl"))
            .unwrap()
            .trim(),
    )
    .unwrap();
    assert_eq!(example.action.stage, ActionStage::Selected);
    assert_eq!(example.label_origin, "selected_command_demand");
    assert_eq!(
        example
            .observations
            .iter()
            .map(|o| o.meta.source_ns)
            .collect::<Vec<_>>(),
        vec![10, 20]
    );
    assert_eq!(example.consumed_inputs.len(), 2);
    assert_eq!(example.source_mcap_sha256, session.report.mcap_sha256);
    assert_eq!(
        fs::read(export_path.join(&example.observations[0].file)).unwrap(),
        vec![1, 1, 2, 3, 4, 5]
    );
    assert!(export_sft(&session, &contract(), &export_path).is_err());
}

#[test]
fn stale_future_arrival_gaps_and_authority_crossings_are_excluded() {
    let temp = Temp::new();
    let mut late = image(20, 2);
    late.meta.received_ns = 31;
    for (name, records, expected) in [
        (
            "future-arrival",
            vec![
                authority(0, 1, "human"),
                image(10, 1),
                late,
                action("a", 30, ActionStage::Selected, false, "human", 1),
            ],
            "insufficient_causal_images",
        ),
        (
            "transition",
            vec![
                authority(0, 1, "human"),
                image(10, 1),
                image(20, 2),
                authority(25, 2, "human"),
                action("a", 30, ActionStage::Selected, false, "human", 2),
            ],
            "window_crosses_authority_transition",
        ),
        (
            "sequence-gap",
            vec![
                authority(0, 1, "human"),
                image(10, 1),
                image(20, 3),
                action("a", 30, ActionStage::Selected, false, "human", 1),
            ],
            "required_stream_sequence_gap",
        ),
    ] {
        let path = temp.join(name);
        collect(&path, records);
        let session = Session::open(path).unwrap();
        let report =
            export_sft(&session, &contract(), temp.join(&format!("{name}-export"))).unwrap();
        assert_eq!(report.examples, 0);
        assert_eq!(report.excluded[expected], 1);
    }
}

#[test]
fn absent_measurements_and_shadow_candidates_never_become_labels() {
    let temp = Temp::new();
    let path = temp.join("session");
    collect(
        &path,
        vec![
            authority(0, 1, "human"),
            image(10, 1),
            image(20, 2),
            action("demand", 30, ActionStage::Acknowledged, false, "human", 1),
        ],
    );
    let session = Session::open(path).unwrap();
    let mut c = contract();
    c.label_stage = ActionStage::Measured;
    assert_eq!(
        export_sft(&session, &c, temp.join("measured"))
            .unwrap()
            .examples,
        0
    );
    c.label_stage = ActionStage::Candidate;
    assert!(export_sft(&session, &c, temp.join("candidate")).is_err());
}

#[test]
fn startup_no_overwrite_finalize_drain_and_corruption_detection() {
    let temp = Temp::new();
    let path = temp.join("session");
    collect(&path, vec![authority(0, 1, "human")]);
    let before = fs::read(path.join("session.mcap")).unwrap();
    assert!(Recorder::start(&path, manifest(), RecorderConfig::default()).is_err());
    assert_eq!(fs::read(path.join("session.mcap")).unwrap(), before);
    let mut changed = before;
    changed[20] ^= 1;
    fs::write(path.join("session.mcap"), changed).unwrap();
    assert!(Session::open(path).is_err());
}

#[test]
fn bounded_rejection_is_reported_and_excluded_from_training() {
    let temp = Temp::new();
    let path = temp.join("session");
    let config = RecorderConfig {
        max_record_bytes: 4096,
        ..RecorderConfig::default()
    };
    let recorder = Recorder::start(&path, manifest(), config).unwrap();
    let p = recorder.producer();
    for r in [
        authority(0, 1, "human"),
        image(10, 1),
        image(20, 2),
        action("a", 30, ActionStage::Selected, false, "human", 1),
    ] {
        assert_eq!(p.try_record(r), EnqueueOutcome::Accepted);
    }
    let too_large = Record {
        meta: MessageMeta::new("large", "/front", 25),
        payload: Payload::Json(json!("x".repeat(4096))),
    };
    assert_eq!(p.try_record(too_large), EnqueueOutcome::RejectedOversize);
    let report = recorder.finish().unwrap();
    assert_eq!(report.dropped, 1);
    assert_eq!(report.gaps.len(), 1);
    let session = Session::open(path).unwrap();
    let export = export_sft(&session, &contract(), temp.join("export")).unwrap();
    assert_eq!(export.examples, 0);
    assert_eq!(export.excluded["session_has_recorder_drops"], 1);
}

#[test]
fn worker_error_is_observable_and_session_remains_unusable() {
    let temp = Temp::new();
    let path = temp.join("session");
    let r = Recorder::start(&path, manifest(), RecorderConfig::default()).unwrap();
    let p = r.producer();
    assert_eq!(
        p.try_record(Record {
            meta: MessageMeta::new("", "/bad", 0),
            payload: Payload::Json(json!({}))
        }),
        EnqueueOutcome::Accepted
    );
    assert!(r.finish().is_err());
    assert!(p.failed());
    assert!(Session::open(path).is_err());
}

#[test]
fn action_diagnostics_and_candidate_identity_are_included_in_record_size_bound() {
    let temp = Temp::new();
    let recorder = Recorder::start(
        temp.join("bounded"),
        manifest(),
        RecorderConfig {
            max_record_bytes: 4096,
            ..RecorderConfig::default()
        },
    )
    .unwrap();
    let producer = recorder.producer();
    let mut record = action("bounded", 30, ActionStage::Candidate, false, "human", 1);
    let Payload::Action(sample) = &mut record.payload else {
        unreachable!()
    };
    sample.diagnostics = Some(json!({"controller_state": "x".repeat(4096)}));
    assert_eq!(
        producer.try_record(record),
        EnqueueOutcome::RejectedOversize
    );
    let mut record = action("identity", 30, ActionStage::Selected, false, "human", 1);
    let Payload::Action(sample) = &mut record.payload else {
        unreachable!()
    };
    sample.candidate_message_id = Some("x".repeat(4096));
    assert_eq!(
        producer.try_record(record),
        EnqueueOutcome::RejectedOversize
    );
    let report = recorder.finish().unwrap();
    assert_eq!(report.rejected, 2);
    assert_eq!(report.accepted, 0);
}

#[test]
fn real_foxglove_websocket_subscription_receives_record() {
    let temp = Temp::new();
    let path = temp.join("session");
    let r = Recorder::start(
        &path,
        manifest(),
        RecorderConfig {
            websocket: Some(("127.0.0.1".into(), 0)),
            ..RecorderConfig::default()
        },
    )
    .unwrap();
    let p = r.producer();
    let mut request = format!("ws://127.0.0.1:{}", r.websocket_port().unwrap())
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "foxglove.sdk.v1".parse().unwrap());
    let (mut socket, _) = tungstenite::connect(request).unwrap();
    if let tungstenite::stream::MaybeTlsStream::Plain(stream) = socket.get_mut() {
        stream
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
    }
    assert_eq!(
        p.try_record(authority(0, 1, "human")),
        EnqueueOutcome::Accepted
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let channel_id = loop {
        assert!(Instant::now() < deadline, "no channel advertisement");
        match socket.read() {
            Ok(Message::Text(text)) => {
                let v: serde_json::Value = serde_json::from_str(&text).unwrap();
                if v["op"] == "advertise"
                    && let Some(ch) = v["channels"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|ch| ch["topic"] == "/authority")
                {
                    break ch["id"].as_u64().unwrap();
                }
            }
            Err(tungstenite::Error::Io(e))
                if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Ok(_) => {}
            other => panic!("websocket failure: {other:?}"),
        }
    };
    socket
        .send(Message::Text(
            json!({"op":"subscribe","subscriptions":[{"id":42,"channelId":channel_id}]})
                .to_string()
                .into(),
        ))
        .unwrap();
    let mut generation = 2;
    let received = loop {
        assert!(
            Instant::now() < deadline,
            "no live message after subscription"
        );
        assert_eq!(
            p.try_record(authority(generation, generation, "human")),
            EnqueueOutcome::Accepted
        );
        generation += 1;
        match socket.read() {
            Ok(Message::Binary(bytes)) if bytes.first() == Some(&1) => {
                assert_eq!(u32::from_le_bytes(bytes[1..5].try_into().unwrap()), 42);
                break serde_json::from_slice::<Record>(&bytes[13..]).unwrap();
            }
            Err(tungstenite::Error::Io(e))
                if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Ok(_) => {}
            other => panic!("websocket failure: {other:?}"),
        }
    };
    assert_eq!(received.meta.topic, "/authority");
    socket.close(None).unwrap();
    drop(socket);
    assert!(r.finish().unwrap().written >= 2);
}

#[test]
fn replay_preserves_arrival_order_and_distinct_source_clock_domains() {
    let temp = Temp::new();
    let path = temp.join("session");
    let mut a = Record {
        meta: MessageMeta::new("late-camera", "/arbitrary", 50),
        payload: Payload::Json(json!({"source":"camera"})),
    };
    a.meta.clock_domain = "device_ticks".into();
    a.meta.published_ns = 100;
    a.meta.received_ns = 101;
    let b = Record {
        meta: MessageMeta::new("earlier-source", "/arbitrary", 10),
        payload: Payload::Json(json!({"source":"host"})),
    };
    collect(&path, vec![a.clone(), b.clone()]);
    let session = Session::open(path).unwrap();
    let frames: Vec<_> = session.replay().collect();
    assert_eq!(frames[0].record.meta, a.meta);
    assert_eq!(frames[1].record.meta, b.meta);
}

#[test]
fn unchanged_authority_heartbeats_preserve_observation_segment() {
    let temp = Temp::new();
    let path = temp.join("heartbeat");
    let mut heartbeat = authority(25, 1, "human");
    heartbeat.meta.id = "heartbeat-25".into();
    if let Payload::Authority(a) = &mut heartbeat.payload {
        a.reason = "still armed".into();
    }
    collect(
        &path,
        vec![
            authority(0, 1, "human"),
            image(10, 1),
            image(20, 2),
            heartbeat,
            action("a", 30, ActionStage::Selected, false, "human", 1),
        ],
    );
    let session = Session::open(&path).unwrap();
    let report = export_sft(&session, &contract(), temp.join("export")).unwrap();
    assert_eq!(report.examples, 1, "{:?}", report.excluded);
}

#[test]
fn live_only_websocket_streams_binary_image_and_metadata_without_files() {
    let temp = Temp::new();
    let forbidden = temp.join("no-session-directory");
    let mut m = manifest();
    m.session_id = forbidden.to_string_lossy().into_owned();
    let recorder = Recorder::start_live(
        m,
        RecorderConfig {
            websocket: Some(("127.0.0.1".into(), 0)),
            ..Default::default()
        },
    )
    .unwrap();
    let producer = recorder.producer();
    let mut request = format!("ws://127.0.0.1:{}", recorder.websocket_port().unwrap())
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "foxglove.sdk.v1".parse().unwrap());
    let (mut socket, _) = tungstenite::connect(request).unwrap();
    if let tungstenite::stream::MaybeTlsStream::Plain(stream) = socket.get_mut() {
        stream
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
    }
    assert_eq!(producer.try_record(image(1, 1)), EnqueueOutcome::Accepted);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut channels = BTreeMap::new();
    while channels.len() < 2 {
        assert!(
            Instant::now() < deadline,
            "missing live image advertisement"
        );
        match socket.read() {
            Ok(Message::Text(text)) => {
                let v: serde_json::Value = serde_json::from_str(&text).unwrap();
                if v["op"] == "advertise" {
                    for channel in v["channels"].as_array().unwrap() {
                        if let Some(topic) = channel["topic"].as_str()
                            && matches!(topic, "/front" | "/xiaobots/binary_payloads")
                        {
                            if topic == "/xiaobots/binary_payloads" {
                                assert_eq!(channel["encoding"], "xiaobots.binary.v1");
                            }
                            channels.insert(topic.to_owned(), channel["id"].as_u64().unwrap());
                        }
                    }
                }
            }
            Err(tungstenite::Error::Io(e))
                if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Ok(_) => {}
            other => panic!("websocket failure: {other:?}"),
        }
    }
    socket.send(Message::Text(json!({"op":"subscribe","subscriptions":[
        {"id":42,"channelId":channels["/front"]},{"id":43,"channelId":channels["/xiaobots/binary_payloads"]}]}).to_string().into())).unwrap();
    let mut payloads: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut records: BTreeMap<String, ImagePayload> = BTreeMap::new();
    let mut sequence = 2;
    let received = loop {
        assert!(
            Instant::now() < deadline,
            "no matching image metadata and binary data"
        );
        assert_eq!(
            producer.try_record(image(sequence, sequence)),
            EnqueueOutcome::Accepted
        );
        sequence += 1;
        match socket.read() {
            Ok(Message::Binary(bytes)) if bytes.first() == Some(&1) => {
                let subscription = u32::from_le_bytes(bytes[1..5].try_into().unwrap());
                if subscription == 42 {
                    let r: Record = serde_json::from_slice(&bytes[13..]).unwrap();
                    let Payload::Image(image) = r.payload else {
                        panic!("unexpected live image type");
                    };
                    records.insert(image.payload_id.clone(), image);
                } else if subscription == 43 {
                    let length = u32::from_le_bytes(bytes[13..17].try_into().unwrap()) as usize;
                    let id = String::from_utf8(bytes[17..17 + length].to_vec()).unwrap();
                    payloads.insert(id, bytes[17 + length..].to_vec());
                }
                if let Some((id, image)) = records.iter().find(|(id, _)| payloads.contains_key(*id))
                {
                    break (image.clone(), payloads[id].clone());
                }
            }
            Err(tungstenite::Error::Io(e))
                if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Ok(_) => {}
            other => panic!("websocket failure: {other:?}"),
        }
    };
    assert_eq!(received.0.byte_len, 6);
    assert_eq!(&received.1[1..], &[1, 2, 3, 4, 5]);
    assert_eq!(received.0.sha256.len(), 64);
    assert!(
        received.0.bytes.is_empty(),
        "JSON must not duplicate pixels"
    );
    socket.close(None).unwrap();
    drop(socket);
    let report = recorder.finish().unwrap();
    assert!(report.finalized);
    assert!(report.written >= 2);
    assert!(report.mcap_sha256.is_empty());
    assert!(report.manifest_sha256.is_empty());
    assert!(!forbidden.exists());
    assert_eq!(fs::read_dir(&temp.0).unwrap().count(), 0);
    assert!(Recorder::start_live(manifest(), RecorderConfig::default()).is_err());
}

#[test]
fn acknowledgement_uses_original_candidate_and_decision_not_receipt_time() {
    let temp = Temp::new();
    let path = temp.join("acknowledged");
    let candidate = action("candidate", 25, ActionStage::Candidate, false, "human", 1);
    let mut ack = action("ack", 30, ActionStage::Acknowledged, false, "human", 1);
    ack.meta.source_ns = 35;
    ack.meta.published_ns = 35;
    ack.meta.received_ns = 35;
    ack.meta.input_ids = vec!["candidate".into()];
    if let Payload::Action(a) = &mut ack.payload {
        a.command_id = "jetcar:session:wire-sequence".into();
        a.candidate_message_id = Some("candidate".into());
        a.origin_ns = Some(25);
    }
    collect(
        &path,
        vec![
            authority(0, 1, "human"),
            image(10, 1),
            image(20, 2),
            candidate,
            image(31, 3),
            ack,
        ],
    );
    let session = Session::open(&path).unwrap();
    let mut c = contract();
    c.label_stage = ActionStage::Acknowledged;
    let output = temp.join("export");
    let report = export_sft(&session, &c, &output).unwrap();
    assert_eq!(report.examples, 1, "{:?}", report.excluded);
    let example: TrainingExample = serde_json::from_str(
        fs::read_to_string(output.join("examples.jsonl"))
            .unwrap()
            .trim(),
    )
    .unwrap();
    assert_eq!(example.decision_ns, 30);
    assert_eq!(example.action_meta.source_ns, 35);
    assert_eq!(example.action.origin_ns, Some(25));
    assert_eq!(
        example
            .observations
            .iter()
            .map(|o| o.meta.source_ns)
            .collect::<Vec<_>>(),
        vec![10, 20]
    );
    assert_eq!(example.consumed_inputs[0].id, "candidate");
    assert_eq!(example.action.command_id, "jetcar:session:wire-sequence");
}
