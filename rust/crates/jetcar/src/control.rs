//! Deterministic single-owner control units. No clock, transport or device opens.
use serde::{Deserialize, Serialize};
use std::f64::consts::{FRAC_PI_2, PI};
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigurationKind {
    Hardware,
    Synthetic,
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Geometry {
    pub wheelbase_m: f64,
    pub rear_track_m: f64,
    pub wheel_radius_m: f64,
    pub verified: bool,
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct EncoderConfig {
    pub left_counts_per_revolution: f64,
    pub right_counts_per_revolution: f64,
    pub left_sign: i32,
    pub right_sign: i32,
    pub maximum_measured_speed_mps: f64,
    pub maximum_sample_interval_us: u64,
    pub verified: bool,
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct SteeringPoint {
    pub angle_rad: f64,
    pub pulse_us: f64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SteeringConfig {
    pub points: Vec<SteeringPoint>,
    pub verified: bool,
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct PidConfig {
    pub kp: f64,
    pub ki: f64,
    pub kd: f64,
    pub maximum_integral: f64,
    pub verified: bool,
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct ControlLimits {
    pub speed_mps: f64,
    pub acceleration_mps2: f64,
    pub steering_rad: f64,
    pub steering_rate_radps: f64,
    pub wheel_speed_mps: f64,
    pub motor_demand: f64,
    pub verified: bool,
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct TimingConfig {
    pub command_timeout_ns: u64,
    pub feedback_timeout_ns: u64,
    pub maximum_tick_interval_ns: u64,
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct HardwareVerification {
    pub wiring: bool,
    pub power: bool,
    pub motor_controller: bool,
    pub independent_stop: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Config {
    pub kind: ConfigurationKind,
    pub geometry: Geometry,
    pub encoders: EncoderConfig,
    pub steering: SteeringConfig,
    pub wheel_pid: PidConfig,
    pub limits: ControlLimits,
    pub timing: TimingConfig,
    #[serde(rename = "hardware_verification")]
    pub hardware: HardwareVerification,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            kind: ConfigurationKind::Hardware,
            geometry: Geometry::default(),
            encoders: EncoderConfig::default(),
            steering: SteeringConfig::default(),
            wheel_pid: PidConfig::default(),
            limits: ControlLimits::default(),
            timing: TimingConfig::default(),
            hardware: HardwareVerification::default(),
        }
    }
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct WheelSpeeds {
    pub left_mps: f64,
    pub right_mps: f64,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct MotorDemands {
    pub left: f64,
    pub right: f64,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct EncoderSample {
    pub left_count: u32,
    pub right_count: u32,
    pub sample_us: u64,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct MotionCommand {
    pub speed_mps: f64,
    pub steering_rad: f64,
    pub issued_at_ns: u64,
    pub sequence: u64,
    pub deadman: bool,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OperatorSample {
    pub speed_mps: f64,
    pub steering_rad: f64,
    pub deadman: bool,
    pub arm: bool,
    pub reset: bool,
    pub quit: bool,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControllerState {
    #[default]
    Disarmed,
    Armed,
    Faulted,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Fault {
    #[default]
    None,
    Configuration,
    LinkDisconnected,
    InvalidCommand,
    CommandTimeout,
    InvalidFeedback,
    FeedbackTimeout,
    ClockRegression,
    ControlDeadline,
    ControlComputation,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ActuatorOutput {
    pub left_motor: f64,
    pub right_motor: f64,
    pub steering_pulse_us: Option<f64>,
    pub wheel_setpoints: WheelSpeeds,
    pub state: ControllerState,
    pub fault: Fault,
}
fn positive(v: f64) -> bool {
    v.is_finite() && v > 0.0
}
fn nonnegative(v: f64) -> bool {
    v.is_finite() && v >= 0.0
}
fn valid_geometry(g: Geometry) -> bool {
    positive(g.wheelbase_m) && positive(g.rear_track_m) && positive(g.wheel_radius_m)
}
fn valid_encoders(e: EncoderConfig) -> bool {
    positive(e.left_counts_per_revolution)
        && positive(e.right_counts_per_revolution)
        && matches!(e.left_sign, -1 | 1)
        && matches!(e.right_sign, -1 | 1)
        && positive(e.maximum_measured_speed_mps)
        && e.maximum_sample_interval_us > 0
}
fn valid_pid(p: PidConfig) -> bool {
    nonnegative(p.kp) && nonnegative(p.ki) && nonnegative(p.kd) && positive(p.maximum_integral)
}
fn unambiguous(e: EncoderConfig, radius: f64) -> bool {
    let delta = e.maximum_measured_speed_mps * (e.maximum_sample_interval_us as f64 * 1e-6)
        / (2.0 * PI * radius)
        * e.left_counts_per_revolution
            .max(e.right_counts_per_revolution);
    // Conservative at the f64 rounding boundary: one representable step below half range.
    delta.is_finite() && delta < 2_147_483_648.0_f64.next_down()
}
pub fn validate_steering(s: &SteeringConfig) -> Result<(), String> {
    if s.points.len() < 2 {
        return Err("steering map needs at least two measured points".into());
    }
    let mut direction = 0;
    for (i, p) in s.points.iter().enumerate() {
        if !p.angle_rad.is_finite()
            || p.angle_rad.abs() >= FRAC_PI_2
            || !positive(p.pulse_us)
            || p.pulse_us > 65535.0
        {
            return Err("invalid steering calibration point".into());
        }
        if i == 0 {
            continue;
        }
        let prev = s.points[i - 1];
        if p.angle_rad <= prev.angle_rad || p.pulse_us == prev.pulse_us {
            return Err("steering map must be strictly monotonic".into());
        }
        let step = if p.pulse_us > prev.pulse_us { 1 } else { -1 };
        if direction != 0 && direction != step {
            return Err("steering map changes direction".into());
        }
        direction = step;
    }
    Ok(())
}
pub fn validate_config(c: &Config) -> Result<(), String> {
    if !valid_geometry(c.geometry) {
        return Err("missing or invalid geometry".into());
    }
    if !valid_encoders(c.encoders) {
        return Err("missing or invalid encoder calibration".into());
    }
    if !unambiguous(c.encoders, c.geometry.wheel_radius_m) {
        return Err("encoder sample window cannot disambiguate counter wrap".into());
    }
    if !valid_pid(c.wheel_pid) {
        return Err("missing or invalid wheel PID configuration".into());
    }
    let l = c.limits;
    if !positive(l.speed_mps)
        || !positive(l.acceleration_mps2)
        || !positive(l.steering_rad)
        || l.steering_rad >= FRAC_PI_2
        || !positive(l.steering_rate_radps)
        || !positive(l.wheel_speed_mps)
        || !positive(l.motor_demand)
        || l.motor_demand > 1.0
    {
        return Err("missing or invalid control limits".into());
    }
    if c.encoders.maximum_measured_speed_mps < l.wheel_speed_mps {
        return Err("encoder speed bound below commanded wheel speed".into());
    }
    if c.timing.command_timeout_ns == 0
        || c.timing.feedback_timeout_ns == 0
        || c.timing.maximum_tick_interval_ns == 0
    {
        return Err("missing watchdog timing configuration".into());
    }
    validate_steering(&c.steering)?;
    if c.steering.points[0].angle_rad > -l.steering_rad
        || c.steering.points[c.steering.points.len() - 1].angle_rad < l.steering_rad
    {
        return Err("steering map does not cover allowed angles".into());
    }
    if c.kind == ConfigurationKind::Hardware
        && (!c.geometry.verified
            || !c.encoders.verified
            || !c.steering.verified
            || !c.wheel_pid.verified
            || !l.verified
            || !c.hardware.wiring
            || !c.hardware.power
            || !c.hardware.motor_controller
            || !c.hardware.independent_stop)
    {
        return Err(
            "hardware calibration, wiring, power and independent stop must all be verified".into(),
        );
    }
    Ok(())
}
pub fn synthetic_config() -> Config {
    Config {
        kind: ConfigurationKind::Synthetic,
        geometry: Geometry {
            wheelbase_m: 0.235264,
            rear_track_m: 0.164,
            wheel_radius_m: 0.0345,
            verified: false,
        },
        encoders: EncoderConfig {
            left_counts_per_revolution: 1000.0,
            right_counts_per_revolution: 1000.0,
            left_sign: 1,
            right_sign: 1,
            maximum_measured_speed_mps: 3.0,
            maximum_sample_interval_us: 250000,
            verified: false,
        },
        steering: SteeringConfig {
            points: vec![
                SteeringPoint {
                    angle_rad: -0.5,
                    pulse_us: 1050.0,
                },
                SteeringPoint {
                    angle_rad: 0.0,
                    pulse_us: 1500.0,
                },
                SteeringPoint {
                    angle_rad: 0.5,
                    pulse_us: 1950.0,
                },
            ],
            verified: false,
        },
        wheel_pid: PidConfig {
            kp: 0.8,
            ki: 0.2,
            kd: 0.0,
            maximum_integral: 1.0,
            verified: false,
        },
        limits: ControlLimits {
            speed_mps: 0.8,
            acceleration_mps2: 0.5,
            steering_rad: 0.5,
            steering_rate_radps: 0.8,
            wheel_speed_mps: 1.0,
            motor_demand: 0.6,
            verified: false,
        },
        timing: TimingConfig {
            command_timeout_ns: 200_000_000,
            feedback_timeout_ns: 150_000_000,
            maximum_tick_interval_ns: 50_000_000,
        },
        hardware: HardwareVerification::default(),
    }
}
pub fn ackermann(
    speed: f64,
    angle: f64,
    g: Geometry,
    max_wheel: f64,
) -> Result<WheelSpeeds, String> {
    if !valid_geometry(g)
        || !positive(max_wheel)
        || !speed.is_finite()
        || !angle.is_finite()
        || angle.abs() >= FRAC_PI_2
    {
        return Err("invalid Ackermann input".into());
    }
    let yaw = speed * angle.tan() / g.wheelbase_m;
    let mut w = WheelSpeeds {
        left_mps: speed - yaw * g.rear_track_m / 2.0,
        right_mps: speed + yaw * g.rear_track_m / 2.0,
    };
    if !w.left_mps.is_finite() || !w.right_mps.is_finite() {
        return Err("Ackermann result is nonfinite".into());
    }
    let peak = w.left_mps.abs().max(w.right_mps.abs());
    if peak > max_wheel {
        let scale = max_wheel / peak;
        w.left_mps *= scale;
        w.right_mps *= scale;
    }
    Ok(w)
}
pub fn steering_pulse(s: &SteeringConfig, angle: f64) -> Result<f64, String> {
    validate_steering(s)?;
    if !angle.is_finite()
        || angle < s.points[0].angle_rad
        || angle > s.points[s.points.len() - 1].angle_rad
    {
        return Err("requested steering outside calibration".into());
    }
    let index = s.points.partition_point(|p| p.angle_rad < angle);
    let upper = s.points[index];
    if index == 0 || upper.angle_rad == angle {
        return Ok(upper.pulse_us);
    }
    let lower = s.points[index - 1];
    let fraction = (angle - lower.angle_rad) / (upper.angle_rad - lower.angle_rad);
    let pulse = lower.pulse_us + fraction * (upper.pulse_us - lower.pulse_us);
    if !positive(pulse) {
        return Err("steering interpolation invalid".into());
    }
    Ok(pulse)
}
pub fn counter_delta(current: u32, previous: u32) -> Result<i64, String> {
    let delta = current.wrapping_sub(previous);
    if delta == 1 << 31 {
        return Err("encoder half-range delta ambiguous".into());
    }
    Ok(i64::from(delta as i32))
}
pub struct EncoderEstimator {
    config: EncoderConfig,
    radius: f64,
    previous: Option<EncoderSample>,
}
impl EncoderEstimator {
    pub fn new(config: EncoderConfig, radius: f64) -> Self {
        Self {
            config,
            radius,
            previous: None,
        }
    }
    pub fn reset(&mut self) {
        self.previous = None;
    }
    pub fn update(&mut self, s: EncoderSample) -> Result<Option<WheelSpeeds>, String> {
        let c = self.config;
        if !valid_encoders(c) || !positive(self.radius) || !unambiguous(c, self.radius) {
            return Err("encoder configuration invalid".into());
        }
        let Some(prev) = self.previous else {
            self.previous = Some(s);
            return Ok(None);
        };
        let dt = s
            .sample_us
            .checked_sub(prev.sample_us)
            .filter(|dt| *dt > 0 && *dt <= c.maximum_sample_interval_us)
            .ok_or("encoder clock duplicate, reversed, or interval too large")?;
        let l = counter_delta(s.left_count, prev.left_count)?;
        let r = counter_delta(s.right_count, prev.right_count)?;
        let circumference = 2.0 * PI * self.radius;
        let seconds = dt as f64 * 1e-6;
        let w = WheelSpeeds {
            left_mps: l as f64 * f64::from(c.left_sign) * circumference
                / c.left_counts_per_revolution
                / seconds,
            right_mps: r as f64 * f64::from(c.right_sign) * circumference
                / c.right_counts_per_revolution
                / seconds,
        };
        if !w.left_mps.is_finite()
            || !w.right_mps.is_finite()
            || w.left_mps.abs() > c.maximum_measured_speed_mps
            || w.right_mps.abs() > c.maximum_measured_speed_mps
        {
            return Err("encoder speed nonfinite or implausible".into());
        }
        self.previous = Some(s);
        Ok(Some(w))
    }
}
#[derive(Clone, Copy, Default)]
struct PidState {
    integral: f64,
    previous: Option<f64>,
}
pub struct WheelPid {
    config: PidConfig,
    maximum: f64,
    left: PidState,
    right: PidState,
}
impl WheelPid {
    pub fn new(config: PidConfig, maximum: f64) -> Self {
        Self {
            config,
            maximum,
            left: PidState::default(),
            right: PidState::default(),
        }
    }
    pub fn reset(&mut self) {
        self.left = PidState::default();
        self.right = PidState::default();
    }
    fn step(c: PidConfig, max: f64, target: f64, measured: f64, dt: f64, s: &mut PidState) -> f64 {
        let error = target - measured;
        let derivative = s.previous.map_or(0.0, |old| -(measured - old) / dt);
        let candidate = (s.integral + error * dt).clamp(-c.maximum_integral, c.maximum_integral);
        let candidate_output = c.kp * error + c.ki * candidate + c.kd * derivative;
        if !error.is_finite() || !candidate_output.is_finite() {
            return f64::NAN;
        }
        if (candidate_output <= max || error < 0.0) && (candidate_output >= -max || error > 0.0) {
            s.integral = candidate;
        }
        s.previous = Some(measured);
        let demand = c.kp * error + c.ki * s.integral + c.kd * derivative;
        if demand.is_finite() {
            demand.clamp(-max, max)
        } else {
            f64::NAN
        }
    }
    pub fn update(
        &mut self,
        target: WheelSpeeds,
        measured: WheelSpeeds,
        dt: f64,
    ) -> Result<MotorDemands, String> {
        if !valid_pid(self.config)
            || !positive(self.maximum)
            || self.maximum > 1.0
            || !positive(dt)
            || ![
                target.left_mps,
                target.right_mps,
                measured.left_mps,
                measured.right_mps,
            ]
            .iter()
            .all(|x| x.is_finite())
        {
            self.reset();
            return Err("invalid wheel controller input".into());
        }
        let o = MotorDemands {
            left: Self::step(
                self.config,
                self.maximum,
                target.left_mps,
                measured.left_mps,
                dt,
                &mut self.left,
            ),
            right: Self::step(
                self.config,
                self.maximum,
                target.right_mps,
                measured.right_mps,
                dt,
                &mut self.right,
            ),
        };
        if !o.left.is_finite() || !o.right.is_finite() {
            self.reset();
            return Err("wheel controller result nonfinite".into());
        }
        Ok(o)
    }
}
pub struct Controller {
    config: Config,
    encoders: EncoderEstimator,
    wheels: WheelPid,
    config_error: Option<String>,
    state: ControllerState,
    fault: Fault,
    connected: bool,
    reset_required: bool,
    command: Option<MotionCommand>,
    feedback: Option<WheelSpeeds>,
    feedback_at: Option<u64>,
    last_sequence: Option<u64>,
    observed_host: Option<u64>,
    last_tick: Option<u64>,
    applied_speed: f64,
    applied_steering: f64,
    last_output: ActuatorOutput,
}
impl Controller {
    pub fn new(config: Config) -> Self {
        Self {
            encoders: EncoderEstimator::new(config.encoders, config.geometry.wheel_radius_m),
            wheels: WheelPid::new(config.wheel_pid, config.limits.motor_demand),
            config_error: validate_config(&config).err(),
            config,
            state: ControllerState::Disarmed,
            fault: Fault::None,
            connected: false,
            reset_required: true,
            command: None,
            feedback: None,
            feedback_at: None,
            last_sequence: None,
            observed_host: None,
            last_tick: None,
            applied_speed: 0.0,
            applied_steering: 0.0,
            last_output: ActuatorOutput::default(),
        }
    }
    fn clear_motion(&mut self) {
        self.command = None;
        self.last_tick = None;
        self.applied_speed = 0.0;
        self.wheels.reset();
        self.last_output = ActuatorOutput::default();
    }
    fn latch(&mut self, fault: Fault) {
        if self.fault == Fault::None {
            self.fault = fault;
        }
        self.state = ControllerState::Faulted;
        self.reset_required = true;
        self.clear_motion();
    }
    fn ready(&self) -> bool {
        self.connected
            && !self.reset_required
            && self.config_error.is_none()
            && self.state != ControllerState::Faulted
    }
    fn observe_time(&mut self, now: u64) -> bool {
        if self.observed_host.is_some_and(|old| now < old) {
            self.latch(Fault::ClockRegression);
            return false;
        }
        self.observed_host = Some(now);
        true
    }
    fn fresh_command(&self, now: u64) -> bool {
        self.command.is_some_and(|c| {
            c.deadman
                && now
                    .checked_sub(c.issued_at_ns)
                    .is_some_and(|age| age < self.config.timing.command_timeout_ns)
        })
    }
    fn fresh_feedback(&self, now: u64) -> bool {
        self.feedback.is_some()
            && self.feedback_at.is_some_and(|at| {
                now.checked_sub(at)
                    .is_some_and(|age| age < self.config.timing.feedback_timeout_ns)
            })
    }
    fn stopped(&self) -> ActuatorOutput {
        ActuatorOutput {
            state: self.state,
            fault: self.fault,
            ..Default::default()
        }
    }
    pub fn on_connect(&mut self) {
        if self.connected {
            return;
        }
        self.connected = true;
        self.reset_required = true;
        self.clear_motion();
    }
    pub fn on_disconnect(&mut self) {
        self.connected = false;
        self.latch(Fault::LinkDisconnected);
    }
    pub fn reset(&mut self) -> bool {
        self.clear_motion();
        self.encoders.reset();
        self.feedback = None;
        self.feedback_at = None;
        self.last_sequence = None;
        self.observed_host = None;
        self.state = ControllerState::Disarmed;
        self.fault = Fault::None;
        self.reset_required = true;
        if !self.connected {
            self.latch(Fault::LinkDisconnected);
            return false;
        }
        if self.config_error.is_some() {
            self.latch(Fault::Configuration);
            return false;
        }
        self.reset_required = false;
        true
    }
    pub fn update_feedback(&mut self, sample: EncoderSample, received_at: u64) -> bool {
        self.update_feedback_at(sample, received_at, received_at)
    }
    /// In a graph the serial receive time and controller ingestion time can differ.
    /// Observe processing order using `now`, but retain the original receipt time
    /// for freshness; queued feedback must not acquire another watchdog interval.
    pub fn update_feedback_at(
        &mut self,
        sample: EncoderSample,
        received_at: u64,
        now: u64,
    ) -> bool {
        if !self.ready() || !self.observe_time(now) {
            return false;
        }
        if received_at > now || self.feedback_at.is_some_and(|old| received_at < old) {
            self.latch(Fault::InvalidFeedback);
            return false;
        }
        if now - received_at >= self.config.timing.feedback_timeout_ns {
            self.latch(Fault::FeedbackTimeout);
            return false;
        }
        match self.encoders.update(sample) {
            Ok(speed) => {
                self.feedback_at = Some(received_at);
                if speed.is_some() {
                    self.feedback = speed;
                }
                true
            }
            Err(_) => {
                self.latch(Fault::InvalidFeedback);
                false
            }
        }
    }
    pub fn submit_command(&mut self, command: MotionCommand, received_at: u64) -> bool {
        if !self.ready() || !self.observe_time(received_at) {
            return false;
        }
        if !command.deadman {
            self.disarm();
            return true;
        }
        if !command.speed_mps.is_finite()
            || !command.steering_rad.is_finite()
            || command.speed_mps.abs() > self.config.limits.speed_mps
            || command.steering_rad.abs() > self.config.limits.steering_rad
            || command.issued_at_ns > received_at
        {
            self.latch(Fault::InvalidCommand);
            return false;
        }
        if received_at - command.issued_at_ns >= self.config.timing.command_timeout_ns {
            self.latch(Fault::CommandTimeout);
            return false;
        }
        if self.last_sequence.is_some_and(|s| command.sequence <= s)
            || self
                .command
                .is_some_and(|old| command.issued_at_ns < old.issued_at_ns)
        {
            return false;
        }
        self.last_sequence = Some(command.sequence);
        self.command = Some(command);
        true
    }
    pub fn arm(&mut self, now: u64) -> bool {
        if self.state == ControllerState::Armed {
            return true;
        }
        if !self.ready() || !self.observe_time(now) {
            return false;
        }
        if !self
            .command
            .is_some_and(|c| c.deadman && c.speed_mps == 0.0 && c.steering_rad == 0.0)
            || !self.fresh_command(now)
            || !self.fresh_feedback(now)
        {
            return false;
        }
        self.wheels.reset();
        self.applied_speed = 0.0;
        self.last_tick = Some(now);
        self.state = ControllerState::Armed;
        self.last_output = self.stopped();
        true
    }
    pub fn disarm(&mut self) {
        self.clear_motion();
        if self.state != ControllerState::Faulted {
            self.state = ControllerState::Disarmed;
        }
    }
    pub fn tick(&mut self, now: u64) -> ActuatorOutput {
        if !self.observe_time(now) || self.state != ControllerState::Armed {
            return self.stopped();
        }
        let fault = if !self.connected {
            Some(Fault::LinkDisconnected)
        } else if !self.fresh_command(now) {
            Some(Fault::CommandTimeout)
        } else if !self.fresh_feedback(now) {
            Some(Fault::FeedbackTimeout)
        } else {
            None
        };
        if let Some(f) = fault {
            self.latch(f);
            return self.stopped();
        }
        let elapsed = now - self.last_tick.unwrap_or(now);
        if elapsed == 0 {
            return self.last_output;
        }
        if elapsed > self.config.timing.maximum_tick_interval_ns {
            self.latch(Fault::ControlDeadline);
            return self.stopped();
        }
        let dt = elapsed as f64 * 1e-9;
        self.last_tick = Some(now);
        let command = self.command.unwrap_or_default();
        let l = self.config.limits;
        self.applied_speed += (command.speed_mps - self.applied_speed)
            .clamp(-l.acceleration_mps2 * dt, l.acceleration_mps2 * dt);
        self.applied_steering += (command.steering_rad - self.applied_steering)
            .clamp(-l.steering_rate_radps * dt, l.steering_rate_radps * dt);
        let computed = (|| {
            let targets = ackermann(
                self.applied_speed,
                self.applied_steering,
                self.config.geometry,
                l.wheel_speed_mps,
            )?;
            let pulse = steering_pulse(&self.config.steering, self.applied_steering)?;
            let motors = self
                .wheels
                .update(targets, self.feedback.unwrap_or_default(), dt)?;
            Ok::<_, String>((targets, pulse, motors))
        })();
        match computed {
            Ok((targets, pulse, motors)) => {
                self.last_output = ActuatorOutput {
                    left_motor: motors.left,
                    right_motor: motors.right,
                    steering_pulse_us: Some(pulse),
                    wheel_setpoints: targets,
                    state: self.state,
                    fault: self.fault,
                };
                self.last_output
            }
            Err(_) => {
                self.latch(Fault::ControlComputation);
                self.stopped()
            }
        }
    }
    pub fn state(&self) -> ControllerState {
        self.state
    }
    pub fn fault(&self) -> Fault {
        self.fault
    }
    pub fn is_connected(&self) -> bool {
        self.connected
    }
    pub fn config_error(&self) -> Option<&str> {
        self.config_error.as_deref()
    }
    pub fn measured_speeds(&self) -> Option<WheelSpeeds> {
        self.feedback
    }
}
