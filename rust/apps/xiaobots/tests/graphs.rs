use std::{
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};
use xiaobots::{
    deployment::Deployment,
    runner::{RunOptions, run},
};
fn deployment(name: &str) -> Deployment {
    Deployment::load(
        &PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../deployments")
            .join(name),
    )
    .unwrap()
}
#[test]
fn classical_graph_executes_components_and_authority_selection() {
    let d = deployment("synthetic-classical.json");
    let report = run(
        &d,
        RunOptions {
            duration: Duration::from_millis(550),
            record: None,
            websocket: None,
            stop: Arc::new(AtomicBool::new(false)),
        },
    )
    .unwrap();
    assert!(report.shutdown.completed);
    for name in [
        "camera",
        "assemble",
        "perception",
        "state",
        "planner",
        "controller",
        "operator",
        "gateway",
    ] {
        let m = &report.metrics[name];
        assert!(m.published > 0, "{name}: {m:?}");
        assert!(!m.faulted, "{name}: {m:?}");
    }
}
#[test]
fn another_robot_selects_subset_and_shadow_policy_executes() {
    let d = deployment("inspection-shadow-fixture.json");
    let report = run(
        &d,
        RunOptions {
            duration: Duration::from_millis(320),
            record: None,
            websocket: None,
            stop: Arc::new(AtomicBool::new(false)),
        },
    )
    .unwrap();
    assert_eq!(report.metrics.len(), 3);
    assert!(report.metrics["fixture-policy"].published > 0);
    assert!(report.shutdown.completed);
}

#[test]
fn full_graph_records_selected_actions_exports_images_and_replays() {
    use xiaobots_data::{ActionStage, ExportContract, Payload, Session, export_sft};
    let root = std::env::temp_dir().join(format!(
        "xiaobots-full-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&root).unwrap();
    let session_path = root.join("session");
    let d = deployment("synthetic-policy-shadow.json");
    let report = run(
        &d,
        RunOptions {
            duration: Duration::from_millis(650),
            record: Some(session_path.clone()),
            websocket: None,
            stop: Arc::new(AtomicBool::new(false)),
        },
    )
    .unwrap();
    assert!(report.shutdown.completed);
    let capture = report.capture.unwrap();
    assert_eq!(capture.missing_lineage, 0, "{capture:?}");
    assert_eq!(capture.submission_drops, 0);
    let session = Session::open(&session_path).unwrap();
    assert!(session.records().iter().any(
        |r| matches!(&r.payload,Payload::Action(a) if a.stage==ActionStage::Selected && !a.shadow)
    ));
    assert!(session.records().iter().any(
        |r| matches!(&r.payload,Payload::Action(a) if a.stage==ActionStage::Candidate && a.shadow)
    ));
    let contract: ExportContract = serde_json::from_slice(
        &std::fs::read(
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../contracts/synthetic-sft-v1.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let export = export_sft(&session, &contract, root.join("export")).unwrap();
    assert!(export.examples > 0, "{export:?}");
    let replay = xiaobots::replay::prepare(d, &session_path).unwrap();
    assert!(!replay.actuation_enabled);
    let report = run(
        &replay,
        RunOptions {
            duration: Duration::from_millis(750),
            record: Some(root.join("replay")),
            websocket: None,
            stop: Arc::new(AtomicBool::new(false)),
        },
    )
    .unwrap();
    assert!(report.shutdown.completed);
    assert!(
        report.metrics["planner"].published > 0,
        "{:?}",
        report.metrics
    );
    assert!(
        report.metrics.values().all(|m| m.errors == 0),
        "{:?}",
        report.metrics
    );
    let replay_session = Session::open(root.join("replay")).unwrap();
    assert_eq!(
        replay_session.manifest.parent_sessions,
        vec![session.manifest.session_id]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn declarations_reject_unwired_ports_and_wrong_topic_types() {
    let mut d = deployment("synthetic-classical.json");
    d.components[0]
        .outputs
        .insert("ignored".into(), "/camera/front".into());
    assert!(
        xiaobots::registry::build(&d, Arc::new(xiaobots_runtime::MonotonicClock::default()))
            .is_err()
    );
    d.components[0].outputs.remove("ignored");
    d.topics[0].message_type = xiaobots::deployment::MessageType::Operator;
    assert!(
        xiaobots::registry::build(&d, Arc::new(xiaobots_runtime::MonotonicClock::default()))
            .is_err()
    );
}

#[test]
fn active_policy_replaces_classical_stages_and_slow_shadow_is_isolated() {
    let mut d = deployment("synthetic-policy-active.json");
    let report = run(
        &d,
        RunOptions {
            duration: Duration::from_millis(350),
            record: None,
            websocket: None,
            stop: Arc::new(AtomicBool::new(false)),
        },
    )
    .unwrap();
    assert_eq!(report.metrics.len(), 5);
    assert!(report.metrics["fixture-policy"].published > 0);
    assert!(report.final_state["/authority"]["armed"].as_bool().unwrap());
    d = deployment("synthetic-policy-slow.json");
    let started = std::time::Instant::now();
    let report = run(
        &d,
        RunOptions {
            duration: Duration::from_millis(350),
            record: None,
            websocket: None,
            stop: Arc::new(AtomicBool::new(false)),
        },
    )
    .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(report.shutdown.completed);
    assert!(report.metrics["fixture-policy"].discarded > 0);
    assert_eq!(report.metrics["fixture-policy"].published, 0);
    assert!(report.metrics["controller"].published > 0);
    assert!(report.metrics["gateway"].published > 30);
}
