//! Raw-demand commissioning supervisor, separate from calibrated wheel-speed control.
use crate::{
    link::{ByteTransport, CommandLink},
    protocol::{Command, Fault, Feedback, Kind, State},
};
use serde::{Deserialize, Serialize};
pub const MS: u64 = 1_000_000;
pub const MOTOR_LIMIT_PERMILLE: i16 = 750;
pub const SERVO_MIN_US: u16 = 500;
pub const SERVO_CENTER_US: u16 = 1500;
pub const SERVO_MAX_US: u16 = 2500;
pub fn normalize_controller_mac(value: &str) -> Option<String> {
    if value.len() != 17 {
        return None;
    }
    if !value.as_bytes().iter().enumerate().all(|(i, c)| {
        if i % 3 == 2 {
            *c == b':'
        } else {
            c.is_ascii_hexdigit()
        }
    }) {
        return None;
    }
    Some(value.to_ascii_lowercase())
}
pub fn steering_pulse_us(input: f64) -> Option<u16> {
    if !input.is_finite() {
        return None;
    }
    let value = input.clamp(-1.0, 1.0);
    let span = if value < 0.0 {
        SERVO_CENTER_US - SERVO_MIN_US
    } else {
        SERVO_MAX_US - SERVO_CENTER_US
    };
    Some((f64::from(SERVO_CENTER_US) + (value * f64::from(span)).round()) as u16)
}
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct ManualInput {
    pub healthy: bool,
    pub fresh: bool,
    pub neutral: bool,
    pub r2: bool,
    pub rising: bool,
    pub throttle: f64,
    pub steering: f64,
}
impl Default for ManualInput {
    fn default() -> Self {
        Self {
            healthy: true,
            fresh: false,
            neutral: false,
            r2: false,
            rising: false,
            throttle: 0.0,
            steering: 0.0,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum Phase {
    Connecting,
    Waiting,
    Arming,
    Driving,
    Stopping,
    Done,
}
pub struct ManualControl {
    link: CommandLink,
    stop_link: CommandLink,
    started: bool,
    released: bool,
    fallback: bool,
    failed: bool,
    stop_acknowledged: bool,
    input: ManualInput,
    phase: Phase,
    inflight: Kind,
    last_now: u64,
    hello_ack: u64,
    last_poll: u64,
    next_output: u64,
    stop_origin: u64,
    reason: String,
    last_feedback: Option<Feedback>,
}
impl ManualControl {
    pub fn new(session: u64) -> Self {
        Self {
            link: CommandLink::new(session, 50 * MS),
            stop_link: CommandLink::new(if session == u64::MAX { 1 } else { session + 1 }, 80 * MS),
            started: false,
            released: false,
            fallback: false,
            failed: false,
            stop_acknowledged: false,
            input: ManualInput::default(),
            phase: Phase::Connecting,
            inflight: Kind::Hello,
            last_now: 0,
            hello_ack: 0,
            last_poll: 0,
            next_output: 0,
            stop_origin: 0,
            reason: String::new(),
            last_feedback: None,
        }
    }
    pub fn step(
        &mut self,
        transport: &mut impl ByteTransport,
        now: u64,
        input: ManualInput,
        interrupted: bool,
    ) {
        if self.phase == Phase::Done {
            return;
        }
        if !self.started {
            self.started = true;
            self.last_now = now;
            self.send(Kind::Hello, now);
        }
        if now < self.last_now {
            self.stop(now, "host clock moved backwards", true);
        }
        self.last_now = now;
        if interrupted {
            self.stop(now, "interrupted", true);
        }
        if !input.healthy {
            self.stop(now, "controller input failed", true);
        }
        if !input.throttle.is_finite() || !input.steering.is_finite() {
            self.stop(now, "invalid controller axis value", true);
        }
        self.input = input;
        if matches!(self.phase, Phase::Arming | Phase::Driving) {
            if !input.fresh {
                self.stop(now, "controller reports stale", true);
            } else if !input.r2 {
                self.stop(now, "R2 released", false);
            }
        }
        if self.phase == Phase::Stopping {
            self.drain_stop(transport, now);
            return;
        }
        let feedback = match self.link.pump(transport, now) {
            Ok(f) => f,
            Err(e) => {
                self.stop(now, &e, true);
                self.drain_stop(transport, now);
                return;
            }
        };
        if let Some(f) = feedback {
            let armed_expected = matches!(self.inflight, Kind::Arm | Kind::Actuate)
                || self.inflight == Kind::Poll && self.phase == Phase::Driving;
            if f.state
                != if armed_expected {
                    State::Armed
                } else {
                    State::Disarmed
                }
                || f.fault != Fault::None
                || f.challenge == 0
            {
                self.stop(now, "unexpected MCU state, fault or challenge", true);
                self.drain_stop(transport, now);
                return;
            }
            self.last_feedback = Some(f);
            if self.phase == Phase::Connecting {
                self.phase = Phase::Waiting;
                self.hello_ack = now;
            } else if self.phase == Phase::Arming && self.inflight == Kind::Arm {
                self.phase = Phase::Driving;
                self.next_output = now.saturating_add(25 * MS);
            }
        }
        if self.phase == Phase::Waiting {
            if !input.fresh || !input.neutral {
                self.released = false;
            } else if !input.r2 {
                self.released = true;
            }
            if self.released && input.fresh && input.neutral && input.r2 && input.rising {
                self.phase = Phase::Arming;
            }
        }
        if !self.link.ready() {
            return;
        }
        if self.phase == Phase::Arming {
            if now.saturating_sub(self.hello_ack) < 20 * MS {
                return;
            }
            if !self.fresh_challenge(now) {
                self.send(Kind::Poll, now);
                return;
            }
            self.send(Kind::Arm, now);
        } else if self.phase == Phase::Driving && now >= self.next_output {
            if !self.fresh_challenge(now) {
                self.stop(now, "actuation schedule missed challenge deadline", true);
                self.drain_stop(transport, now);
                return;
            }
            self.send(Kind::Actuate, now);
            self.next_output = now.saturating_add(40 * MS);
        } else if self.phase == Phase::Driving
            && now.saturating_sub(self.link.last_received_ns()) >= 20 * MS
        {
            // Keep the challenge fresh between 25 Hz outputs. Without this poll,
            // a 40 ms output interval and a strictly younger-than-40 ms ACK guard
            // leave only the previous queue-to-ACK delay as scheduling margin.
            // Small changes in callback cadence can exhaust that margin. POLL
            // neither applies demands nor refreshes the MCU motion watchdog.
            self.send(Kind::Poll, now);
        } else if self.phase == Phase::Waiting && now.saturating_sub(self.last_poll) >= 30 * MS {
            self.send(Kind::Poll, now);
        }
    }
    fn fresh_challenge(&self, now: u64) -> bool {
        self.link.feedback().is_some()
            && now
                .checked_sub(self.link.last_received_ns())
                .is_some_and(|age| age < 40 * MS)
    }
    fn send(&mut self, kind: Kind, now: u64) {
        let demand = if kind == Kind::Actuate {
            (self.input.throttle.clamp(-1.0, 1.0) * f64::from(MOTOR_LIMIT_PERMILLE)).round() as i16
        } else {
            0
        };
        let servo = if kind == Kind::Actuate {
            steering_pulse_us(self.input.steering).unwrap_or(0)
        } else {
            0
        };
        if !self.link.send(kind, now, demand, demand, servo) {
            self.stop(now, "could not queue command", true);
            return;
        }
        self.inflight = kind;
        self.last_poll = now;
    }
    /// A stop is handled before any further write. Fault stops cannot automatically rearm.
    pub fn stop(&mut self, now: u64, reason: &str, failed: bool) {
        if self.phase == Phase::Done {
            return;
        }
        if self.phase == Phase::Stopping {
            if failed && !self.failed {
                self.failed = true;
                self.reason.push_str("; ");
                self.reason.push_str(reason);
            }
            return;
        }
        self.phase = Phase::Stopping;
        self.stop_origin = now;
        self.reason = reason.into();
        self.failed = failed;
        self.stop_acknowledged = false;
        self.link.request_disarm();
    }
    pub fn drain_stop(&mut self, transport: &mut impl ByteTransport, now: u64) {
        if self.phase != Phase::Stopping {
            return;
        }
        if now
            .checked_sub(self.stop_origin)
            .is_none_or(|age| age >= 250 * MS)
        {
            self.failed = true;
            self.reason
                .push_str("; stop acknowledgement unavailable, MCU watchdog fallback");
            self.phase = Phase::Done;
            return;
        }
        if !self.fallback && (self.link.error().is_some() || self.link.feedback().is_none()) {
            self.fallback = true;
            self.stop_link.send_control(Kind::Hello, now);
        }
        let result = if self.fallback {
            self.stop_link.pump(transport, now)
        } else {
            self.link.pump(transport, now)
        };
        if let Ok(Some(f)) = result
            && f.state == State::Disarmed
            && f.fault == Fault::None
        {
            self.last_feedback = Some(f);
            self.stop_acknowledged = true;
            if !self.failed && !self.fallback {
                self.phase = Phase::Waiting;
                self.released = false;
                self.hello_ack = now;
            } else {
                self.phase = Phase::Done;
            }
            return;
        }
        if !self.fallback && (self.link.error().is_some() || now - self.stop_origin >= 100 * MS) {
            self.fallback = true;
            self.stop_link.send_control(Kind::Hello, now);
        }
    }
    pub fn phase(&self) -> Phase {
        self.phase
    }
    pub fn done(&self) -> bool {
        self.phase == Phase::Done
    }
    pub fn stop_acknowledged(&self) -> bool {
        self.stop_acknowledged
    }
    pub fn failed(&self) -> bool {
        self.failed
    }
    pub fn reason(&self) -> &str {
        &self.reason
    }
    pub fn feedback(&self) -> Option<&Feedback> {
        self.last_feedback.as_ref()
    }
    pub fn pending_command(&self) -> Option<Command> {
        if self.fallback {
            self.stop_link.pending_command()
        } else {
            self.link.pending_command()
        }
    }
    pub fn pending_bytes_written(&self) -> usize {
        if self.fallback {
            self.stop_link.pending_bytes_written()
        } else {
            self.link.pending_bytes_written()
        }
    }
    /// Complete transport write, distinct from an MCU ACK or physical actuation.
    pub fn last_sent_command(&self) -> Option<Command> {
        if self.fallback {
            self.stop_link
                .last_sent_command()
                .or_else(|| self.link.last_sent_command())
        } else {
            self.link.last_sent_command()
        }
    }
    pub fn last_acknowledged_command(&self) -> Option<Command> {
        if self.fallback {
            self.stop_link
                .last_acknowledged_command()
                .or_else(|| self.link.last_acknowledged_command())
        } else {
            self.link.last_acknowledged_command()
        }
    }
}
