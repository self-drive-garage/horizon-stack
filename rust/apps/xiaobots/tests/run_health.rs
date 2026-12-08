//! Successful scheduling does not establish a healthy device or confirmed stop.
use std::collections::BTreeMap;
use xiaobots::{deployment::*, robot::FeedbackMessage, runner::RunReport};
use xiaobots_jetcar::{control::synthetic_config, simulation::Simulator};
use xiaobots_runtime::{InputSelection, NodeMetrics, ShutdownReport, Timing, Trigger};

fn setup(kind: &str) -> (Deployment, RunReport, FeedbackMessage) {
    let deployment = Deployment {
        schema_version: 1,
        name: "health".into(),
        robot: "jetcar".into(),
        mode: ExecutionMode::Live,
        actuation_enabled: false,
        groups: vec![],
        topics: vec![],
        metadata: BTreeMap::new(),
        components: vec![ComponentConfig {
            name: "gateway".into(),
            component: kind.into(),
            group: "io".into(),
            inputs: BTreeMap::new(),
            outputs: BTreeMap::from([("feedback".into(), "/feedback".into())]),
            trigger: Trigger::Periodic {
                period_ns: 2_000_000,
            },
            dependencies: vec![],
            input_selection: InputSelection::Latest,
            timing: Timing::default(),
            parameters: serde_json::Value::Null,
        }],
    };
    let feedback = FeedbackMessage {
        feedback: Some(Simulator::new(synthetic_config()).snapshot()),
        received_ns: 100,
        connected: true,
        fault: None,
        stop_acknowledged: true,
    };
    let report = RunReport {
        deployment: "health".into(),
        mode: "live".into(),
        metrics: BTreeMap::from([("gateway".into(), NodeMetrics::default())]),
        shutdown: ShutdownReport {
            completed: true,
            ..Default::default()
        },
        recording: None,
        capture: None,
        recording_persisted: false,
        websocket_port: None,
        final_state: BTreeMap::from([(
            "/feedback".into(),
            serde_json::to_value(&feedback).unwrap(),
        )]),
        dropped_invocation_records: 0,
    };
    (deployment, report, feedback)
}

#[test]
fn domain_fault_is_rejected_even_with_healthy_scheduler_and_acknowledged_stop() {
    for kind in [
        "gateway.jetcar_manual",
        "gateway.jetcar_calibrated",
        "hardware.jetcar_probe",
    ] {
        let (d, mut report, mut feedback) = setup(kind);
        assert!(report.validate_health(&d).is_ok());
        feedback.fault = Some("serial transaction deadline exceeded".into());
        report
            .final_state
            .insert("/feedback".into(), serde_json::to_value(feedback).unwrap());
        assert!(report.metrics.values().all(|m| !m.faulted && m.errors == 0));
        assert!(report.validate_health(&d).is_err());
    }
}

#[test]
fn missing_stop_ack_or_disconnected_device_is_rejected_despite_successful_shutdown() {
    for kind in [
        "gateway.jetcar_manual",
        "gateway.jetcar_calibrated",
        "hardware.jetcar_probe",
    ] {
        let (d, mut report, mut feedback) = setup(kind);
        feedback.stop_acknowledged = false;
        report
            .final_state
            .insert("/feedback".into(), serde_json::to_value(&feedback).unwrap());
        assert!(report.shutdown.completed);
        assert!(report.validate_health(&d).is_err());
        feedback.stop_acknowledged = true;
        feedback.connected = false;
        report
            .final_state
            .insert("/feedback".into(), serde_json::to_value(&feedback).unwrap());
        assert!(report.validate_health(&d).is_err());
        report.final_state.clear();
        assert!(report.validate_health(&d).is_err());
    }
}

#[test]
fn camera_startup_alone_does_not_establish_capture_success() {
    let (mut d, mut report, _) = setup("source.v4l2");
    d.components[0].outputs = BTreeMap::from([("status".into(), "/camera/status".into())]);
    assert!(report.validate_health(&d).is_err());
    for status in [
        serde_json::json!({"captured":0,"finished":true,"error":null}),
        serde_json::json!({"captured":1,"finished":false,"error":null}),
        serde_json::json!({"captured":1,"finished":true,"error":"stop timeout"}),
    ] {
        report.final_state.insert("/camera/status".into(), status);
        assert!(report.validate_health(&d).is_err());
    }
    report.final_state.insert(
        "/camera/status".into(),
        serde_json::json!({"captured":1,"finished":true,"error":null}),
    );
    assert!(report.validate_health(&d).is_ok());
}
