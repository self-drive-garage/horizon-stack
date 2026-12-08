//! Strict loading of the existing hardware configuration contract.
use crate::{
    control::{self, Config, ConfigurationKind},
    input::GamepadMapping,
};
use serde::{Deserialize, Serialize};
use std::path::Path;
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HardwareConfig {
    pub schema_version: u64,
    #[serde(flatten)]
    pub control: Config,
    pub gamepad: GamepadMapping,
}
pub fn parse_hardware_config(text: &str) -> Result<HardwareConfig, String> {
    let value: serde_json::Value =
        serde_json::from_str(text).map_err(|e| format!("invalid hardware JSON: {e}"))?;
    let c: HardwareConfig = serde_json::from_value(value.clone())
        .map_err(|e| format!("invalid/incomplete hardware configuration: {e}"))?;
    if c.schema_version != 1 || c.control.kind != ConfigurationKind::Hardware {
        return Err("live mode requires schema_version=1 and kind=hardware".into());
    }
    control::validate_config(&c.control)?;
    let t = c.control.timing;
    if [
        t.command_timeout_ns,
        t.feedback_timeout_ns,
        t.maximum_tick_interval_ns,
    ]
    .iter()
    .any(|v| !(1..=1_000_000_000).contains(v))
        || t.maximum_tick_interval_ns > t.command_timeout_ns
        || t.maximum_tick_interval_ns > t.feedback_timeout_ns
    {
        return Err("invalid or excessive watchdog timing".into());
    }
    if !(1..=1_000_000).contains(&c.control.encoders.maximum_sample_interval_us) {
        return Err("encoder interval outside permitted range".into());
    }
    c.gamepad.validate()?;
    for name in [
        "geometry",
        "encoders",
        "steering",
        "wheel_pid",
        "limits",
        "hardware_verification",
        "gamepad",
    ] {
        if value
            .get(name)
            .and_then(|v| v.get("source"))
            .and_then(|v| v.as_str())
            .is_none_or(|v| v.trim().is_empty())
        {
            return Err(format!("{name}.source must identify verification evidence"));
        }
    }
    Ok(c)
}
pub fn load_hardware_config(path: impl AsRef<Path>) -> Result<HardwareConfig, String> {
    let text =
        std::fs::read_to_string(path).map_err(|e| format!("cannot read hardware config: {e}"))?;
    parse_hardware_config(&text)
}
