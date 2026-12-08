//! Inspect the shipped robot compositions without invoking a device callback.
use serde_json::json;
use std::{path::PathBuf, sync::Arc, time::Duration};
use xiaobots::{deployment::Deployment, registry};
use xiaobots_jetcar::control::{ConfigurationKind, HardwareVerification, synthetic_config};
use xiaobots_runtime::ManualClock;

fn load(name: &str) -> Deployment {
    Deployment::load(
        &PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../deployments")
            .join(name),
    )
    .unwrap()
}
fn inspect(d: &Deployment) {
    let mut runtime = registry::build(d, Arc::new(ManualClock::new(0))).unwrap();
    assert_eq!(runtime.graph().nodes.len(), d.components.len());
    assert!(runtime.shutdown(Duration::from_millis(500)).completed);
}
#[test]
fn shipped_robot_graphs_inspect_without_device_access_and_default_to_disabled_actuation() {
    for name in [
        "jetcar-manual-simulation.json",
        "jetcar-calibrated-simulation.json",
        "jetcar-manual-live.json",
        "jetcar-probe-camera-live.json",
    ] {
        let mut d = load(name);
        assert!(!d.actuation_enabled, "{name}");
        for c in &mut d.components {
            // A successful inspect cannot depend on opening any real device.
            for field in [
                "serial_device",
                "device",
                "gamepad_device",
                "sensors_device",
            ] {
                if c.parameters.get(field).is_some() {
                    c.parameters[field] = json!("/does-not-exist/xiaobots-inspect");
                }
            }
        }
        inspect(&d);
    }
}
#[test]
fn calibrated_live_template_fails_closed_until_real_configuration_is_supplied() {
    let mut d = load("jetcar-calibrated-live.json");
    assert!(!d.actuation_enabled);
    let placeholder = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../deployments/jetcar/config/hardware.json");
    for c in &mut d.components {
        if c.parameters.get("hardware_config").is_some() {
            c.parameters["hardware_config"] = json!(placeholder);
        }
    }
    assert!(registry::build(&d, Arc::new(ManualClock::new(0))).is_err());

    // This is structural inspection with explicitly fake calibration evidence.
    // It is never invoked and is not shipped as a live hardware configuration.
    let mut c = synthetic_config();
    c.kind = ConfigurationKind::Hardware;
    c.geometry.verified = true;
    c.encoders.verified = true;
    c.steering.verified = true;
    c.wheel_pid.verified = true;
    c.limits.verified = true;
    c.hardware = HardwareVerification {
        wiring: true,
        power: true,
        motor_controller: true,
        independent_stop: true,
    };
    let mut value = serde_json::to_value(c).unwrap();
    value["schema_version"] = json!(1);
    value["gamepad"] = json!({"speed_axis":1,"steering_axis":3,"deadman_button":313,"arm_button":304,"reset_button":305,"invert_speed":true,"invert_steering":false,"verified":true,"deadzone":0.12});
    for section in [
        "geometry",
        "encoders",
        "steering",
        "wheel_pid",
        "limits",
        "hardware_verification",
        "gamepad",
    ] {
        value[section]["source"] = json!("SYNTHETIC TEST FIXTURE ONLY; no physical verification");
    }
    let path = std::env::temp_dir().join(format!(
        "xiaobots-inspect-calibration-{}-{}.json",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
    for c in &mut d.components {
        if c.parameters.get("hardware_config").is_some() {
            c.parameters["hardware_config"] = json!(path);
        }
        if c.parameters.get("gamepad_device").is_some() {
            c.parameters["gamepad_device"] = json!("/does-not-exist/xiaobots-inspect");
        }
        if c.parameters.get("serial_device").is_some() {
            c.parameters["serial_device"] = json!("/does-not-exist/xiaobots-inspect");
        }
    }
    inspect(&d);
    std::fs::remove_file(path).unwrap();
}
#[test]
fn no_motion_collection_graph_has_no_actuator_authority_path() {
    let d = load("jetcar-probe-camera-live.json");
    assert!(!d.actuation_enabled);
    assert_eq!(d.components.len(), 3);
    for c in &d.components {
        assert!(matches!(
            c.component.as_str(),
            "hardware.jetcar_probe" | "source.v4l2" | "source.dualsense"
        ));
        assert!(c.inputs.is_empty());
    }
    assert_eq!(
        d.components
            .iter()
            .filter(|c| c.parameters.get("serial_device").is_some())
            .count(),
        1
    );
}
