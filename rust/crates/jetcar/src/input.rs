//! Pure input contracts and normalization. Linux device adapters live in `io`.
use crate::control::OperatorSample;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GamepadMapping {
    pub speed_axis: i32,
    pub steering_axis: i32,
    pub deadman_button: i32,
    pub arm_button: i32,
    pub reset_button: i32,
    pub invert_speed: bool,
    pub invert_steering: bool,
    pub verified: bool,
    pub deadzone: f64,
}
impl GamepadMapping {
    pub fn validate(&self) -> Result<(), String> {
        if !self.verified
            || !(0..=0x3f).contains(&self.speed_axis)
            || !(0..=0x3f).contains(&self.steering_axis)
            || self.speed_axis == self.steering_axis
            || [self.deadman_button, self.arm_button, self.reset_button]
                .iter()
                .any(|c| !(0..=0x2ff).contains(c))
            || self.deadman_button == self.arm_button
            || self.arm_button == self.reset_button
            || self.deadman_button == self.reset_button
            || !self.deadzone.is_finite()
            || !(0.0..1.0).contains(&self.deadzone)
        {
            return Err("gamepad mapping incomplete, invalid or unverified".into());
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug)]
pub struct AxisState {
    pub value: i32,
    pub minimum: i32,
    pub maximum: i32,
}
pub fn normalized_axis(a: AxisState, deadzone: f64, invert: bool) -> Result<f64, String> {
    if a.maximum <= a.minimum || !deadzone.is_finite() || !(0.0..1.0).contains(&deadzone) {
        return Err("controller axis range/deadzone invalid".into());
    }
    let v = (2.0 * (f64::from(a.value) - f64::from(a.minimum))
        / (f64::from(a.maximum) - f64::from(a.minimum))
        - 1.0)
        .clamp(-1.0, 1.0);
    if v.abs() <= deadzone {
        return Ok(0.0);
    }
    let v = ((v.abs() - deadzone) / (1.0 - deadzone)).copysign(v);
    Ok(if invert { -v } else { v })
}
#[derive(Default)]
pub struct ButtonEdges {
    initialized: bool,
    previous_arm: bool,
    previous_reset: bool,
}
impl ButtonEdges {
    pub fn sample(
        &mut self,
        speed: f64,
        steering: f64,
        deadman: bool,
        arm: bool,
        reset: bool,
    ) -> OperatorSample {
        let result = OperatorSample {
            speed_mps: speed,
            steering_rad: steering,
            deadman,
            arm: self.initialized && arm && !self.previous_arm,
            reset: self.initialized && reset && !self.previous_reset,
            quit: false,
        };
        self.initialized = true;
        self.previous_arm = arm;
        self.previous_reset = reset;
        result
    }
}
/// Validates input-event age and changing device report timestamps independently of ioctls.
#[derive(Default, Debug)]
pub struct ReportFreshness {
    stamp: Option<u32>,
    last_report_ns: Option<u64>,
}
impl ReportFreshness {
    pub fn observe(&mut self, stamp: u32, event_ns: u64, observed_ns: u64) -> Result<(), String> {
        Self::validate_event_time(event_ns, observed_ns)?;
        if self.stamp.is_some_and(|old| old != stamp) {
            self.last_report_ns = Some(event_ns);
        }
        self.stamp = Some(stamp);
        Ok(())
    }
    pub fn validate_event_time(event_ns: u64, observed_ns: u64) -> Result<(), String> {
        if observed_ns
            .checked_sub(event_ns)
            .is_none_or(|age| age >= 100_000_000)
        {
            return Err("stale or future controller event".into());
        }
        Ok(())
    }
    pub fn last_report_ns(&self) -> Option<u64> {
        self.last_report_ns
    }
    pub fn fresh(&self, now_ns: u64) -> bool {
        self.last_report_ns
            .is_some_and(|at| now_ns.checked_sub(at).is_some_and(|age| age < 100_000_000))
    }
}
