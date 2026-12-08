//! JetCar component factories. Serial ownership and final command authority live
//! in the gateway node; input, policy and calibrated control remain independent.
use crate::{
    Result,
    contracts::*,
    deployment::*,
    registry::{input, output},
};
use serde::{Deserialize, Serialize};
use std::{
    io::Read,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use xiaobots_data::ActionStage;
use xiaobots_jetcar::{
    control::{self, Controller, ControllerState, EncoderSample, MotionCommand},
    io::SerialTransport,
    link::{ByteTransport, CommandLink},
    manual::{self, ManualControl, ManualInput, Phase},
    protocol::{self, Feedback, Kind, State},
    simulation::Simulator,
};
use xiaobots_runtime::*;

const MS: u64 = 1_000_000;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FeedbackMessage {
    pub feedback: Option<Feedback>,
    /// Runtime monotonic time at which this *particular* MCU reply was received.
    pub received_ns: u64,
    pub connected: bool,
    pub fault: Option<String>,
    pub stop_acknowledged: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ControlMessage {
    pub candidate: Candidate,
    pub state: ControllerState,
    pub fault: control::Fault,
    pub measured_speeds: Option<control::WheelSpeeds>,
}

fn periodic(c: &ComponentConfig, maximum: u64) -> Result<()> {
    if !matches!(c.trigger, Trigger::Periodic {period_ns} if period_ns > 0 && period_ns <= maximum)
    {
        return Err(format!(
            "{} requires a periodic watchdog at most {} ns",
            c.name, maximum
        )
        .into());
    }
    Ok(())
}

fn fresh_operator(ctx: &InvocationContext) -> Option<Arc<OperatorState>> {
    ctx.optional_input::<OperatorState>("operator")
        .ok()
        .flatten()
        .filter(|o| {
            o.healthy
                && o.fresh
                && !o.quit
                && ctx
                    .input_stamp("operator")
                    .is_some_and(|s| s.valid_at(ctx.now_ns(), 100 * MS))
        })
}

fn stamp(now: u64, observation: u64) -> Stamp {
    let mut s = Stamp::new(now, observation);
    s.expires_at_ns = now.saturating_add(100 * MS);
    s
}

fn expected_producer(
    d: &Deployment,
    c: &ComponentConfig,
    port: &str,
    kinds: &[&str],
) -> Result<()> {
    let topic = c.input(port)?;
    let producers: Vec<_> = d
        .components
        .iter()
        .filter(|n| n.outputs.values().any(|v| v == topic))
        .collect();
    if producers.len() != 1 || !kinds.contains(&producers[0].component.as_str()) {
        return Err(format!(
            "{}.{} requires exactly one real producer from {:?}",
            c.name, port, kinds
        )
        .into());
    }
    Ok(())
}

fn control_config(d: &Deployment, c: &ComponentConfig) -> Result<control::Config> {
    let path: String = c.parameter("hardware_config", String::new())?;
    if d.mode == ExecutionMode::Live || !path.is_empty() {
        if path.is_empty() {
            return Err("live calibrated control requires hardware_config".into());
        }
        Ok(xiaobots_jetcar::config::load_hardware_config(path)?.control)
    } else {
        Ok(control::synthetic_config())
    }
}

/// Building registers functions and validates contracts without opening devices.
pub fn register(
    mut builder: RuntimeBuilder,
    bus: &Bus,
    d: &Deployment,
    c: &ComponentConfig,
) -> Result<RuntimeBuilder> {
    let mut spec = c.spec();
    match c.component.as_str() {
        "source.jetcar_synthetic" => {
            if d.mode != ExecutionMode::Simulation {
                return Err("synthetic operator is simulation-only".into());
            }
            let out = output::<OperatorState>(bus, d, c, &mut spec, "operator")?;
            let duration: u64 = c.parameter("duration_ns", 3_000 * MS)?;
            if duration < 1_000 * MS {
                return Err("synthetic scenario needs at least one second".into());
            }
            let mut origin = None;
            builder = builder.register(spec, move |ctx| {
                let now = ctx.now_ns();
                let elapsed = now.saturating_sub(*origin.get_or_insert(now));
                let stopped = elapsed >= duration / 10 * 7;
                let pressed = elapsed >= 200 * MS && !stopped;
                let driving = elapsed >= 500 * MS && !stopped;
                let o = OperatorState {
                    error: None,
                    healthy: true,
                    fresh: true,
                    neutral: !driving,
                    deadman: pressed,
                    rising: pressed && elapsed < 220 * MS,
                    arm: pressed,
                    reset: false,
                    quit: elapsed >= duration,
                    arm_sequence: u64::from(elapsed >= 200 * MS),
                    speed_mps: if driving { 0.15 } else { 0.0 },
                    steering_rad: if driving { 0.2 } else { 0.0 },
                    throttle: if driving { 0.2 } else { 0.0 },
                    steering: if driving { 0.25 } else { 0.0 },
                    release_generation: u64::from(stopped),
                };
                Ok(vec![Publication::new(
                    &out,
                    o,
                    stamp(now, ctx.invocation_id),
                )])
            });
        }
        "source.dualsense" | "source.gamepad" => {
            if d.mode != ExecutionMode::Live {
                return Err("device operator sources are live-only".into());
            }
            periodic(c, 20 * MS)?;
            let out = output::<OperatorState>(bus, d, c, &mut spec, "operator")?;
            let mut source = DeviceInput::new(d, c)?;
            builder = builder.register(spec, move |ctx| {
                let now = ctx.now_ns();
                // An input error is published as unhealthy immediately. A retained
                // healthy sample must not conceal a disconnected controller.
                let (o, source_time) = source.poll(now).unwrap_or_else(|error| {
                    (
                        OperatorState {
                            error: Some(error),
                            ..Default::default()
                        },
                        now,
                    )
                });
                Ok(vec![Publication::new(
                    &out,
                    o,
                    stamp(source_time, ctx.invocation_id),
                )])
            });
        }
        "teleop.jetcar_manual" => {
            input::<OperatorState>(bus, d, c, &mut spec, "operator", false)?;
            input::<Authority>(bus, d, c, &mut spec, "authority", true)?;
            let out = output::<Candidate>(bus, d, c, &mut spec, "candidate")?;
            let source = c.name.clone();
            builder = builder.register(spec, move |ctx| {
                let o = ctx.input::<OperatorState>("operator")?;
                if !o.throttle.is_finite() || !o.steering.is_finite() {
                    return Err("nonfinite manual input".into());
                }
                let s = ctx
                    .input_stamp("operator")
                    .ok_or("missing operator stamp")?;
                let demand = (o.throttle.clamp(-1.0, 1.0) * f64::from(manual::MOTOR_LIMIT_PERMILLE))
                    .round() as i16;
                let a = ctx.optional_input::<Authority>("authority")?;
                let candidate = Candidate {
                    source: source.clone(),
                    observation_id: s.observation_id,
                    origin_ns: s.source_time_ns,
                    valid_until_ns: s
                        .expires_at_ns
                        .min(s.source_time_ns.saturating_add(100 * MS)),
                    authority_generation: a.map_or(1, |a| a.generation),
                    sequence: ctx
                        .input_id("operator")
                        .ok_or("missing operator id")?
                        .sequence,
                    shadow: false,
                    model_revision: None,
                    action: GroundAction::RawActuators {
                        left_permille: demand,
                        right_permille: demand,
                        servo_us: manual::steering_pulse_us(o.steering)
                            .ok_or("invalid steering")?,
                    },
                };
                Ok(vec![Publication::new(&out, candidate, ctx.output_stamp())])
            });
        }
        "control.ackermann" => {
            periodic(c, 20 * MS)?;
            input::<OperatorState>(bus, d, c, &mut spec, "operator", true)?;
            input::<FeedbackMessage>(bus, d, c, &mut spec, "feedback", true)?;
            input::<Authority>(bus, d, c, &mut spec, "authority", true)?;
            let out = output::<ControlMessage>(bus, d, c, &mut spec, "control")?;
            let config = control_config(d, c)?;
            let timeout = config.timing.command_timeout_ns.min(100 * MS);
            let mut controller = Controller::new(config);
            let source = c.name.clone();
            let mut last_feedback = None;
            let mut last_operator = None;
            let mut last_arm = 0;
            let mut release = 0;
            let mut generation = None;
            builder = builder.register(spec, move |ctx| {
                let now = ctx.now_ns();
                if let Some(f) = ctx.optional_input::<FeedbackMessage>("feedback")? {
                    if f.connected && f.fault.is_none() {
                        if !controller.is_connected() {
                            controller.on_connect();
                            controller.reset();
                        }
                        if let Some(fb) = f.feedback {
                            let key = (fb.boot_id, fb.sample_us);
                            if last_feedback != Some(key) {
                                // Controller timestamps track ingestion order, while
                                // received_ns and the input expiry check retain source age.
                                if now
                                    .checked_sub(f.received_ns)
                                    .is_some_and(|age| age < 100 * MS)
                                {
                                    controller.update_feedback_at(
                                        EncoderSample {
                                            left_count: fb.left_count,
                                            right_count: fb.right_count,
                                            sample_us: fb.sample_us,
                                        },
                                        f.received_ns,
                                        now,
                                    );
                                }
                                last_feedback = Some(key);
                            }
                        }
                    } else if controller.is_connected() {
                        controller.on_disconnect();
                    }
                }
                let operator = fresh_operator(ctx);
                let opstamp = ctx.input_stamp("operator");
                let authority = ctx.optional_input::<Authority>("authority")?;
                if let Some(a) = authority.as_ref() {
                    if generation.is_some_and(|g| g != a.generation) {
                        controller.disarm();
                        last_arm = operator.as_ref().map_or(last_arm, |o| o.arm_sequence);
                    }
                    generation = Some(a.generation);
                }
                if let Some(o) = operator.as_deref() {
                    if o.reset && !o.deadman {
                        controller.reset();
                        last_feedback = None;
                    }
                    if release != o.release_generation {
                        controller.disarm();
                        release = o.release_generation;
                        last_arm = o.arm_sequence;
                    }
                    let id = ctx.input_id("operator").cloned();
                    if id != last_operator {
                        controller.submit_command(
                            MotionCommand {
                                speed_mps: o.speed_mps,
                                steering_rad: o.steering_rad,
                                issued_at_ns: opstamp.map_or(now, |s| s.source_time_ns),
                                sequence: id.as_ref().map_or(0, |id| id.sequence),
                                deadman: o.deadman,
                            },
                            now,
                        );
                        last_operator = id;
                    }
                    if o.arm_sequence != last_arm {
                        last_arm = o.arm_sequence;
                        if o.arm && o.deadman && o.neutral && !ctx.cancelled() {
                            controller.arm(now);
                        }
                    }
                    if !o.deadman {
                        controller.disarm();
                    }
                } else {
                    controller.disarm();
                }
                let result = controller.tick(now);
                let origin = opstamp.map_or(now, |s| s.source_time_ns);
                let candidate = Candidate {
                    source: source.clone(),
                    observation_id: opstamp.map_or(ctx.observation_id, |s| s.observation_id),
                    origin_ns: origin,
                    valid_until_ns: origin.saturating_add(timeout),
                    authority_generation: authority.map_or(1, |a| a.generation),
                    sequence: ctx.invocation_id,
                    shadow: false,
                    model_revision: None,
                    action: GroundAction::RawActuators {
                        left_permille: (result.left_motor * 1000.0).round() as i16,
                        right_permille: (result.right_motor * 1000.0).round() as i16,
                        servo_us: result.steering_pulse_us.map_or(0, |v| v.round() as u16),
                    },
                };
                Ok(vec![Publication::new(
                    &out,
                    ControlMessage {
                        candidate,
                        state: result.state,
                        fault: result.fault,
                        measured_speeds: controller.measured_speeds(),
                    },
                    stamp(now, ctx.invocation_id),
                )])
            });
        }
        "gateway.jetcar_manual" | "gateway.jetcar_calibrated" => {
            let manual = c.component == "gateway.jetcar_manual";
            periodic(c, if manual { 5 * MS } else { 10 * MS })?;
            input::<OperatorState>(bus, d, c, &mut spec, "operator", true)?;
            if manual {
                input::<Candidate>(bus, d, c, &mut spec, "candidate", true)?;
            } else {
                input::<ControlMessage>(bus, d, c, &mut spec, "control", true)?;
            }
            let outputs = GatewayOutputs {
                feedback: output(bus, d, c, &mut spec, "feedback")?,
                authority: output(bus, d, c, &mut spec, "authority")?,
                selected: output(bus, d, c, &mut spec, "selected")?,
            };
            let options = TransportOptions::new(d, c, false)?;
            if options.serial {
                expected_producer(
                    d,
                    c,
                    "operator",
                    &[if manual {
                        "source.dualsense"
                    } else {
                        "source.gamepad"
                    }],
                )?;
                expected_producer(
                    d,
                    c,
                    if manual { "candidate" } else { "control" },
                    &[if manual {
                        "teleop.jetcar_manual"
                    } else {
                        "control.ackermann"
                    }],
                )?;
            }
            let selected_source: String = c.parameter("selected_source", String::new())?;
            if selected_source.is_empty() {
                return Err("gateway requires selected_source component name".into());
            }
            let state = Arc::new(Mutex::new(Gateway::new(options, manual, selected_source)));
            let stop = state.clone();
            let stop_outputs = outputs.clone();
            let name = format!("{}:lifecycle", c.name);
            builder = builder.register_with_stop(
                spec,
                move |ctx| {
                    let mut state = state.lock().map_err(|_| "gateway state poisoned")?;
                    state.run(ctx, &outputs)
                },
                move || {
                    if let Ok(mut state) = stop.lock() {
                        state.shutdown();
                        let time = stamp(state.last_now, 0);
                        let _ = stop_outputs.feedback.publish(&name, time, state.status());
                        let _ =
                            stop_outputs
                                .authority
                                .publish(&name, time, state.authority.clone());
                    }
                },
            );
        }
        "hardware.jetcar_probe" => {
            periodic(c, 20 * MS)?;
            if d.mode != ExecutionMode::Live || d.actuation_enabled {
                return Err("probe requires live mode with actuation disabled".into());
            }
            let out = output::<FeedbackMessage>(bus, d, c, &mut spec, "feedback")?;
            let options = TransportOptions::new(d, c, true)?;
            let limit: u64 = c.parameter("duration_ns", 1_000 * MS)?;
            if limit == 0 || limit > 10_000 * MS {
                return Err("probe duration must be in (0, 10 seconds]".into());
            }
            let mut state: Option<(Transport, CommandLink, u64)> = None;
            builder = builder.register(spec, move |ctx| {
                let now = ctx.now_ns();
                if state.is_none() {
                    state = Some((
                        options.open()?,
                        CommandLink::new(options.session()?, 100 * MS),
                        now,
                    ));
                }
                let (transport, link, start) = state.as_mut().ok_or("probe state missing")?;
                if ctx.cancelled() || now.saturating_sub(*start) >= limit {
                    return Ok(vec![]);
                }
                if !link.pending() {
                    link.send_control(
                        if link.feedback().is_none() {
                            Kind::Hello
                        } else {
                            Kind::Poll
                        },
                        now,
                    );
                }
                // This node has no ARM/ACTUATE path and has no command input.
                let reply = link.pump(transport, now)?;
                if let Some(f) = reply {
                    if f.state != State::Disarmed || f.fault != protocol::Fault::None {
                        return Err("probe observed non-disarmed MCU".into());
                    }
                    Ok(vec![Publication::new(
                        &out,
                        FeedbackMessage {
                            feedback: Some(f),
                            received_ns: now,
                            connected: true,
                            fault: None,
                            stop_acknowledged: true,
                        },
                        stamp(now, ctx.invocation_id),
                    )])
                } else {
                    Ok(vec![])
                }
            });
        }
        _ => return Err(format!("unknown JetCar component {}", c.component).into()),
    }
    Ok(builder)
}

struct TransportOptions {
    serial: bool,
    path: String,
    can_actuate: bool,
}
impl TransportOptions {
    fn new(d: &Deployment, c: &ComponentConfig, probe: bool) -> Result<Self> {
        let kind: String = c.parameter(
            "transport",
            if probe {
                "serial".into()
            } else {
                "simulated".into()
            },
        )?;
        let serial = match kind.as_str() {
            "serial" => true,
            "simulated" => false,
            _ => return Err("transport must be serial or simulated".into()),
        };
        if serial && d.mode != ExecutionMode::Live || !serial && d.mode != ExecutionMode::Simulation
        {
            return Err(
                "serial transport is live-only and simulated transport is simulation-only".into(),
            );
        }
        let path: String = c.parameter("serial_device", String::new())?;
        if serial && path.is_empty() {
            return Err("serial_device is required".into());
        }
        Ok(Self {
            serial,
            path,
            can_actuate: !probe && (!serial || d.actuation_enabled),
        })
    }
    fn open(&self) -> std::result::Result<Transport, String> {
        if self.serial {
            Ok(Transport::Serial(SerialTransport::open(&self.path)?))
        } else {
            Ok(Transport::Simulated(Box::new(Simulator::new(
                control::synthetic_config(),
            ))))
        }
    }
    fn session(&self) -> std::result::Result<u64, String> {
        if !self.serial {
            return Ok(1);
        }
        let mut bytes = [0; 8];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut f| f.read_exact(&mut bytes))
            .map_err(|e| e.to_string())?;
        let id = u64::from_ne_bytes(bytes);
        if id == 0 {
            return Err("zero session entropy; restart connection".into());
        }
        Ok(id)
    }
}
enum Transport {
    Serial(SerialTransport),
    Simulated(Box<Simulator>),
}
impl Transport {
    fn advance(&mut self, now: u64) {
        if let Self::Simulated(s) = self {
            s.advance(now);
        }
    }
}
impl ByteTransport for Transport {
    fn read(&mut self, b: &mut [u8]) -> std::result::Result<usize, String> {
        match self {
            Self::Serial(s) => s.read(b),
            Self::Simulated(s) => s.read(b),
        }
    }
    fn write(&mut self, b: &[u8]) -> std::result::Result<usize, String> {
        match self {
            Self::Serial(s) => s.write(b),
            Self::Simulated(s) => s.write(b),
        }
    }
}

#[derive(Clone)]
struct GatewayOutputs {
    feedback: Topic<FeedbackMessage>,
    authority: Topic<Authority>,
    selected: Topic<SelectedAction>,
}
struct PendingSelection {
    candidate: Candidate,
    message_id: Option<MessageId>,
    command: protocol::Command,
    decision_ns: u64,
    transmitted: bool,
}
impl PendingSelection {
    fn event(&self, stage: ActionStage, evidence_ns: u64) -> SelectedAction {
        SelectedAction {
            candidate: self.candidate.clone(),
            decision_ns: self.decision_ns,
            stage,
            evidence_ns,
            candidate_message_id: self.message_id.clone(),
            command_id: Some(format!(
                "jetcar:{}:{}",
                self.command.session, self.command.sequence
            )),
        }
    }
}
struct Gateway {
    options: TransportOptions,
    transport: Option<Transport>,
    manual: Option<ManualControl>,
    link: Option<CommandLink>,
    manual_mode: bool,
    authority: Authority,
    last_now: u64,
    received: u64,
    feedback: Option<Feedback>,
    fault: Option<String>,
    arm_sequence: u64,
    release_generation: u64,
    last_candidate: Option<(u64, u64)>,
    stop_acknowledged: bool,
    stopping: bool,
    last_send: u64,
    required_arm_after: u64,
    pending_candidate: Option<PendingSelection>,
    fallback: Option<CommandLink>,
    fault_stop_origin: Option<u64>,
}
impl Gateway {
    fn new(options: TransportOptions, manual_mode: bool, selected_source: String) -> Self {
        Self {
            options,
            transport: None,
            manual: None,
            link: None,
            manual_mode,
            authority: Authority {
                generation: 1,
                selected_source,
                armed: false,
                reason: "startup".into(),
            },
            last_now: 0,
            received: 0,
            feedback: None,
            fault: None,
            arm_sequence: 0,
            release_generation: 0,
            last_candidate: None,
            stop_acknowledged: false,
            stopping: false,
            last_send: 0,
            required_arm_after: 0,
            pending_candidate: None,
            fallback: None,
            fault_stop_origin: None,
        }
    }
    fn invalidate(&mut self, reason: &str) {
        if self.authority.armed || !self.stopping {
            if let Some(generation) = self.authority.generation.checked_add(1) {
                self.authority.generation = generation;
            } else {
                self.fault = Some("authority generation exhausted".into());
            }
            self.authority.armed = false;
            self.authority.reason = reason.into();
            self.last_candidate = None;
        }
        self.stopping = true;
    }
    fn valid_candidate(&self, c: &Candidate, now: u64) -> bool {
        !c.shadow
            && c.source == self.authority.selected_source
            && c.authority_generation == self.authority.generation
            && c.origin_ns <= now
            && now < c.valid_until_ns
            && now.saturating_sub(c.origin_ns) < 100 * MS
            && self.last_candidate.is_none_or(|(generation, sequence)| {
                generation != c.authority_generation || c.sequence >= sequence
            })
            && matches!(c.action,GroundAction::RawActuators {left_permille,right_permille,servo_us}
                if left_permille.unsigned_abs()<=1000 && right_permille.unsigned_abs()<=1000 && (servo_us==0 || (500..=2500).contains(&servo_us)))
            && (!self.manual_mode
                || matches!(c.action,GroundAction::RawActuators {left_permille,right_permille,servo_us}
                if left_permille==right_permille && left_permille.unsigned_abs()<=750 && (500..=2500).contains(&servo_us)))
    }
    fn run(&mut self, ctx: &InvocationContext, out: &GatewayOutputs) -> NodeResult {
        let now = ctx.now_ns();
        self.last_now = now;
        if self.transport.is_none() && self.fault.is_none() {
            match (self.options.open(), self.options.session()) {
                (Ok(transport), Ok(session)) => {
                    self.transport = Some(transport);
                    if self.manual_mode {
                        self.manual = Some(ManualControl::new(session));
                    } else {
                        self.link = Some(CommandLink::new(session, 80 * MS));
                    }
                }
                (Err(e), _) | (_, Err(e)) => {
                    self.fault = Some(e);
                    self.invalidate("transport unavailable");
                }
            }
        }
        let operator = fresh_operator(ctx);
        let release_changed = operator
            .as_ref()
            .is_some_and(|o| o.release_generation != self.release_generation);
        if let Some(o) = operator.as_ref() {
            self.release_generation = o.release_generation;
        }
        let candidate = if self.manual_mode {
            ctx.optional_input::<Candidate>("candidate")?
                .map(|v| (*v).clone())
        } else {
            ctx.optional_input::<ControlMessage>("control")?
                .map(|v| v.candidate.clone())
        };
        let control_armed = if self.manual_mode {
            true
        } else {
            ctx.optional_input::<ControlMessage>("control")?
                .is_some_and(|c| {
                    c.state == ControllerState::Armed && c.fault == control::Fault::None
                })
        };
        let usable = candidate
            .as_ref()
            .is_some_and(|c| self.valid_candidate(c, now));
        let mut selected = Vec::new();
        if self.transport.is_some() {
            if self.manual_mode {
                self.run_manual(
                    ctx,
                    operator.as_deref(),
                    candidate.as_ref().filter(|_| usable),
                    release_changed,
                    &mut selected,
                );
            } else {
                self.run_calibrated(
                    ctx,
                    operator.as_deref(),
                    candidate.as_ref().filter(|_| usable),
                    control_armed,
                    release_changed,
                    &mut selected,
                );
            }
        }
        let status = self.status();
        let s = stamp(now, ctx.invocation_id);
        let mut results = vec![
            Publication::new(&out.feedback, status, s),
            Publication::new(&out.authority, self.authority.clone(), s),
        ];
        for action in selected {
            results.push(Publication::new(
                &out.selected,
                action.clone(),
                stamp(action.evidence_ns, action.candidate.observation_id),
            ));
        }
        Ok(results)
    }
    fn status(&self) -> FeedbackMessage {
        FeedbackMessage {
            feedback: self.feedback,
            received_ns: self.received,
            connected: self.feedback.is_some() && self.fault.is_none(),
            fault: self.fault.clone(),
            stop_acknowledged: self.stop_acknowledged,
        }
    }
    fn run_manual(
        &mut self,
        ctx: &InvocationContext,
        operator: Option<&OperatorState>,
        candidate: Option<&Candidate>,
        release_changed: bool,
        selected: &mut Vec<SelectedAction>,
    ) {
        let now = ctx.now_ns();
        let o = operator.cloned().unwrap_or_default();
        let rising = o.arm_sequence != self.arm_sequence;
        self.arm_sequence = o.arm_sequence;
        let active = self
            .manual
            .as_ref()
            .is_some_and(|m| matches!(m.phase(), Phase::Arming | Phase::Driving));
        let pending_valid = self
            .pending_candidate
            .as_ref()
            .is_none_or(|p| self.valid_candidate(&p.candidate, now));
        let invalid = ctx.cancelled()
            || operator.is_none()
            || (active && (candidate.is_none() || !pending_valid));
        if release_changed || active && (!o.deadman || invalid) {
            self.invalidate(if invalid {
                "stale operator or candidate"
            } else {
                "operator release"
            });
        }
        let Some(control) = self.manual.as_mut() else {
            return;
        };
        let Some(transport) = self.transport.as_mut() else {
            return;
        };
        transport.advance(now);
        if release_changed {
            control.stop(now, "operator release generation changed", false);
        }
        let (throttle, steering) = candidate
            .and_then(|c| match c.action {
                GroundAction::RawActuators {
                    left_permille,
                    right_permille,
                    servo_us,
                } if left_permille == right_permille
                    && left_permille.unsigned_abs() <= manual::MOTOR_LIMIT_PERMILLE as u16
                    && (500..=2500).contains(&servo_us) =>
                {
                    Some((
                        f64::from(left_permille) / f64::from(manual::MOTOR_LIMIT_PERMILLE),
                        (f64::from(servo_us) - 1500.0) / 1000.0,
                    ))
                }
                _ => None,
            })
            .unwrap_or((0.0, 0.0));
        let pending = control.pending_command();
        let input = ManualInput {
            healthy: (o.healthy || !active && operator.is_none()) && !ctx.cancelled(),
            fresh: o.fresh && !invalid,
            neutral: o.neutral,
            r2: o.deadman && self.options.can_actuate,
            rising: rising
                && o.arm
                && candidate.is_some()
                && throttle == 0.0
                && steering == 0.0
                && !release_changed,
            throttle,
            steering,
        };
        // Recheck cancellation directly before the operation that may write a frame.
        control.step(transport, now, input, ctx.cancelled());
        if let Some(p) = self.pending_candidate.as_mut() {
            if p.command.kind == Kind::Actuate
                && !p.transmitted
                && control.last_sent_command() == Some(p.command)
            {
                p.transmitted = true;
                selected.push(p.event(ActionStage::Transmitted, now));
            }
            if control.last_acknowledged_command() == Some(p.command) {
                if p.command.kind == Kind::Actuate {
                    selected.push(p.event(ActionStage::Acknowledged, now));
                }
                self.pending_candidate = None;
            }
        }
        if let Some(command) = control.pending_command()
            && matches!(command.kind, Kind::Arm | Kind::Actuate)
            && Some(command) != pending
        {
            self.pending_candidate = candidate.map(|c| PendingSelection {
                candidate: c.clone(),
                message_id: ctx.input_id("candidate").cloned(),
                command,
                decision_ns: now,
                transmitted: false,
            });
            if command.kind == Kind::Actuate
                && let Some(p) = self.pending_candidate.as_ref()
            {
                selected.push(p.event(ActionStage::Selected, now));
            }
        }
        if let Some(f) = control.feedback().copied()
            && self.feedback != Some(f)
        {
            self.feedback = Some(f);
            self.received = now;
        }
        let armed = matches!(control.phase(), Phase::Arming | Phase::Driving);
        self.stop_acknowledged = control.stop_acknowledged() && !armed;
        if armed {
            self.stopping = false;
            self.authority.reason = "manual supervisor armed".into();
        }
        self.authority.armed = armed;
        if control.failed() {
            self.fault = Some(control.reason().into());
        }
        if let Some(event) = selected.last() {
            self.last_candidate = Some((
                event.candidate.authority_generation,
                event.candidate.sequence,
            ));
        }
    }
    fn run_calibrated(
        &mut self,
        ctx: &InvocationContext,
        operator: Option<&OperatorState>,
        candidate: Option<&Candidate>,
        control_armed: bool,
        release_changed: bool,
        selected: &mut Vec<SelectedAction>,
    ) {
        let now = ctx.now_ns();
        if self.fault.is_some() {
            self.drain_fault(now);
            return;
        }
        let pending_valid = self
            .pending_candidate
            .as_ref()
            .is_none_or(|p| self.valid_candidate(&p.candidate, now));
        let permitted = operator
            .is_some_and(|o| o.deadman && o.arm_sequence > self.required_arm_after)
            && candidate.is_some()
            && control_armed
            && pending_valid
            && !release_changed
            && !ctx.cancelled()
            && self.options.can_actuate;
        if release_changed
            || !permitted
                && (self.authority.armed
                    || self.link.as_ref().is_some_and(CommandLink::motion_pending))
        {
            if let Some(o) = operator {
                self.required_arm_after = self.required_arm_after.max(o.arm_sequence);
            } else {
                self.required_arm_after = self.required_arm_after.max(self.arm_sequence);
            }
            self.invalidate("operator released, controller disarmed or command expired");
        }
        if let Some(o) = operator {
            self.arm_sequence = o.arm_sequence;
        }
        let Some(link) = self.link.as_mut() else {
            return;
        };
        let Some(transport) = self.transport.as_mut() else {
            return;
        };
        transport.advance(now);
        if link.feedback().is_none() && !link.pending() && link.error().is_none() {
            link.send_control(Kind::Hello, now);
        }
        if !permitted
            && (link.motion_pending() || self.feedback.is_some_and(|f| f.state == State::Armed))
        {
            link.request_disarm();
            self.stopping = true;
        }
        // A pending ARM/ACTUATE is revoked before pump can finish writing it.
        if ctx.cancelled() {
            link.request_disarm();
        }
        let response = link.pump(transport, now);
        if let Some(p) = self.pending_candidate.as_mut() {
            if p.command.kind == Kind::Actuate
                && !p.transmitted
                && link.last_sent_command() == Some(p.command)
            {
                p.transmitted = true;
                selected.push(p.event(ActionStage::Transmitted, now));
            }
            if p.command.kind == Kind::Actuate
                && link.last_acknowledged_command() == Some(p.command)
            {
                selected.push(p.event(ActionStage::Acknowledged, now));
            }
        }
        match response {
            Ok(Some(f)) => {
                self.feedback = Some(f);
                self.received = now;
                self.pending_candidate = None;
                self.stop_acknowledged =
                    f.state == State::Disarmed && f.fault == protocol::Fault::None;
                if f.fault != protocol::Fault::None {
                    self.fault = Some(format!("MCU fault {:?}", f.fault));
                    link.request_disarm();
                }
                self.authority.armed = f.state == State::Armed && permitted;
                if self.stopping && f.state == State::Disarmed {
                    self.stopping = false;
                }
            }
            Err(e) => {
                self.fault = Some(e);
                link.request_disarm();
                self.authority.armed = false;
                self.stop_acknowledged = false;
            }
            _ => {}
        }
        if !link.ready() {
            return;
        }
        if permitted && self.fault.is_none() && !self.stopping && !ctx.cancelled() {
            if self.feedback.is_some_and(|f| f.state == State::Disarmed) {
                if link.send_control(Kind::Arm, now) {
                    self.pending_candidate =
                        candidate.zip(link.pending_command()).map(|(c, command)| {
                            PendingSelection {
                                candidate: c.clone(),
                                message_id: ctx.input_id("control").cloned(),
                                command,
                                decision_ns: now,
                                transmitted: false,
                            }
                        });
                    self.stop_acknowledged = false;
                }
                self.authority.reason = "calibrated controller arming".into();
            } else if now.saturating_sub(self.last_send) >= 20 * MS
                && let Some(c) = candidate
                && let GroundAction::RawActuators {
                    left_permille,
                    right_permille,
                    servo_us,
                } = c.action
                && link.send(Kind::Actuate, now, left_permille, right_permille, servo_us)
            {
                self.last_send = now;
                self.last_candidate = Some((c.authority_generation, c.sequence));
                self.pending_candidate = link.pending_command().map(|command| PendingSelection {
                    candidate: c.clone(),
                    message_id: ctx.input_id("control").cloned(),
                    command,
                    decision_ns: now,
                    transmitted: false,
                });
                if let Some(p) = self.pending_candidate.as_ref() {
                    selected.push(p.event(ActionStage::Selected, now));
                }
                self.authority.reason = "calibrated controller armed".into();
            }
        } else if now.saturating_sub(self.last_send) >= 20 * MS {
            link.send_control(Kind::Poll, now);
            self.last_send = now;
        }
    }
    fn drain_fault(&mut self, now: u64) {
        self.invalidate("terminal gateway fault");
        let origin = *self.fault_stop_origin.get_or_insert(now);
        if now.saturating_sub(origin) >= 250 * MS || self.stop_acknowledged {
            return;
        }
        if self.fallback.is_none() {
            match self.options.session() {
                Ok(session) => {
                    let mut link = CommandLink::new(session.wrapping_add(1).max(1), 80 * MS);
                    link.send_control(Kind::Hello, now);
                    self.fallback = Some(link);
                }
                Err(error) => {
                    self.fault = Some(format!(
                        "{}; stop session unavailable: {error}",
                        self.fault.as_deref().unwrap_or("gateway fault")
                    ));
                    return;
                }
            }
        }
        if let (Some(link), Some(transport)) = (self.fallback.as_mut(), self.transport.as_mut()) {
            transport.advance(now);
            if let Ok(Some(f)) = link.pump(transport, now) {
                self.feedback = Some(f);
                self.received = now;
                self.stop_acknowledged =
                    f.state == State::Disarmed && f.fault == protocol::Fault::None;
            }
        }
    }
    fn shutdown(&mut self) {
        self.invalidate("runtime shutdown");
        self.stop_acknowledged = false;
        let Some(transport) = self.transport.as_mut() else {
            return;
        };
        let origin = Instant::now();
        let start = self.last_now;
        if let Some(manual) = self.manual.as_mut() {
            manual.stop(start, "runtime shutdown", true);
        }
        if let Some(link) = self.link.as_mut() {
            link.request_disarm();
        }
        let mut fallback = None;
        while origin.elapsed() < Duration::from_millis(260) {
            let now =
                start.saturating_add(origin.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64);
            self.last_now = now;
            transport.advance(now);
            if let Some(manual) = self.manual.as_mut() {
                manual.drain_stop(transport, now);
                if manual.done() {
                    self.stop_acknowledged = manual.stop_acknowledged();
                    self.feedback = manual.feedback().copied();
                    self.received = now;
                    break;
                }
            }
            if let Some(link) = self.link.as_mut() {
                let result = if let Some(stop) = fallback.as_mut() {
                    let stop: &mut CommandLink = stop;
                    stop.pump(transport, now)
                } else {
                    link.pump(transport, now)
                };
                if let Ok(Some(f)) = result
                    && f.state == State::Disarmed
                    && f.fault == protocol::Fault::None
                {
                    self.stop_acknowledged = true;
                    self.feedback = Some(f);
                    self.received = now;
                    break;
                }
                if fallback.is_none()
                    && (link.error().is_some() || origin.elapsed() >= Duration::from_millis(100))
                {
                    let session = self.options.session().unwrap_or(2).wrapping_add(1).max(1);
                    let mut stop = CommandLink::new(session, 80 * MS);
                    stop.send_control(Kind::Hello, now);
                    fallback = Some(stop);
                }
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        if !self.stop_acknowledged {
            self.fault = Some(format!(
                "{}; shutdown stop not acknowledged",
                self.fault.as_deref().unwrap_or("gateway shutdown")
            ));
        }
    }
}

/// Device source keeps short arm/release transitions in monotonically increasing
/// counters, so a Latest subscriber cannot erase an observed release/repress.
struct DeviceInput {
    config: ComponentConfig,
    #[cfg(target_os = "linux")]
    dualsense: Option<xiaobots_jetcar::io::DualSenseInput>,
    #[cfg(target_os = "linux")]
    gamepad: Option<xiaobots_jetcar::io::GamepadInput>,
    #[cfg(target_os = "linux")]
    hardware: Option<xiaobots_jetcar::config::HardwareConfig>,
    arm_sequence: u64,
    release_generation: u64,
    previous_deadman: bool,
    arm_eligible: bool,
}
impl DeviceInput {
    fn new(d: &Deployment, c: &ComponentConfig) -> Result<Self> {
        let hardware = if c.component == "source.gamepad" {
            let path: String = c.parameter("hardware_config", String::new())?;
            if path.is_empty() {
                return Err("gamepad requires verified hardware_config".into());
            }
            Some(xiaobots_jetcar::config::load_hardware_config(path)?)
        } else {
            let mac: String = c.parameter("controller_mac", String::new())?;
            if manual::normalize_controller_mac(&mac).is_none() {
                return Err("DualSense source requires controller_mac".into());
            }
            None
        };
        let _ = (d, &hardware);
        Ok(Self {
            config: c.clone(),
            #[cfg(target_os = "linux")]
            dualsense: None,
            #[cfg(target_os = "linux")]
            gamepad: None,
            #[cfg(target_os = "linux")]
            hardware,
            arm_sequence: 0,
            release_generation: 0,
            previous_deadman: false,
            arm_eligible: false,
        })
    }
    #[cfg(not(target_os = "linux"))]
    fn poll(&mut self, _now: u64) -> std::result::Result<(OperatorState, u64), String> {
        let _ = (
            &self.config,
            self.arm_sequence,
            self.release_generation,
            self.previous_deadman,
            self.arm_eligible,
        );
        Err("live gamepad sources require Linux evdev".into())
    }
    #[cfg(target_os = "linux")]
    fn poll(&mut self, now: u64) -> std::result::Result<(OperatorState, u64), String> {
        let param = |key: &str| {
            self.config
                .parameter::<String>(key, String::new())
                .map_err(|e| e.to_string())
        };
        if self.config.component == "source.dualsense" {
            if self.dualsense.is_none() {
                let mac = param("controller_mac")?;
                let mut gamepad = param("gamepad_device")?;
                let mut sensors = param("sensors_device")?;
                if gamepad.is_empty() && sensors.is_empty() {
                    let devices = xiaobots_jetcar::io::discover_controller(
                        "/sys/class/input",
                        "/dev/input",
                        &mac,
                    )?;
                    gamepad = devices.gamepad.to_string_lossy().into();
                    sensors = devices.sensors.to_string_lossy().into();
                }
                self.dualsense = Some(xiaobots_jetcar::io::DualSenseInput::open(
                    gamepad, sensors, &mac,
                )?);
            }
            let input = self.dualsense.as_mut().ok_or("DualSense not open")?;
            let value = input.read()?;
            let age = input
                .last_report_ns()
                .and_then(|t| xiaobots_jetcar::io::monotonic_ns().checked_sub(t));
            let source = age.and_then(|a| now.checked_sub(a));
            if value.rising {
                self.arm_sequence = self
                    .arm_sequence
                    .checked_add(1)
                    .ok_or("arm sequence exhausted")?;
                self.arm_eligible = value.fresh && value.neutral;
            }
            let o = OperatorState {
                error: None,
                healthy: value.healthy,
                fresh: value.fresh && source.is_some(),
                neutral: value.neutral,
                deadman: value.r2,
                rising: value.rising,
                arm: self.arm_eligible && value.r2,
                reset: false,
                quit: false,
                arm_sequence: self.arm_sequence,
                speed_mps: 0.0,
                steering_rad: 0.0,
                throttle: value.throttle,
                steering: value.steering,
                release_generation: input.release_generation(),
            };
            Ok((o, source.unwrap_or(now)))
        } else {
            if self.gamepad.is_none() {
                let h = self.hardware.as_ref().ok_or("gamepad config absent")?;
                self.gamepad = Some(xiaobots_jetcar::io::GamepadInput::open(
                    param("gamepad_device")?,
                    h.gamepad.clone(),
                    h.control.limits.speed_mps,
                    h.control.limits.steering_rad,
                )?);
            }
            let v = self.gamepad.as_mut().ok_or("gamepad not open")?.poll(now)?;
            if v.arm {
                self.arm_sequence = self
                    .arm_sequence
                    .checked_add(1)
                    .ok_or("arm sequence exhausted")?;
                self.arm_eligible = v.speed_mps == 0.0 && v.steering_rad == 0.0 && v.deadman;
            }
            if self.previous_deadman && !v.deadman {
                self.release_generation = self
                    .release_generation
                    .checked_add(1)
                    .ok_or("release generation exhausted")?;
            }
            self.previous_deadman = v.deadman;
            Ok((
                OperatorState {
                    error: None,
                    healthy: true,
                    fresh: true,
                    neutral: v.speed_mps == 0.0 && v.steering_rad == 0.0,
                    deadman: v.deadman,
                    rising: v.arm,
                    arm: v.deadman && self.arm_eligible,
                    reset: v.reset,
                    quit: v.quit,
                    arm_sequence: self.arm_sequence,
                    speed_mps: v.speed_mps,
                    steering_rad: v.steering_rad,
                    throttle: 0.0,
                    steering: 0.0,
                    release_generation: self.release_generation,
                },
                now,
            ))
        }
    }
}
