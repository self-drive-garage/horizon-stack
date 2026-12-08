//! The existing JCAR v1 wire contract, independently implemented in Rust.
//! A protocol acknowledgement is not evidence of physical actuator motion.
use serde::{Deserialize, Serialize};
pub const FRAME_SIZE: usize = 64;
pub type Frame = [u8; FRAME_SIZE];
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum Kind {
    Hello = 1,
    Arm,
    Actuate,
    Disarm,
    Poll,
    Feedback = 128,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum State {
    #[default]
    Disarmed,
    Armed,
    Fault,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum Fault {
    #[default]
    None,
    Watchdog,
    InvalidConfiguration,
    Hardware,
    Clock,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum Status {
    #[default]
    Accepted,
    BadSession,
    Replay,
    ExpiredChallenge,
    NotArmed,
    InvalidCommand,
    ConfigBlocked,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub kind: Kind,
    pub session: u64,
    pub sequence: u32,
    pub boot_id: u64,
    pub challenge: u64,
    pub left_permille: i16,
    pub right_permille: i16,
    /// Zero means retain the existing servo pulse, never center it.
    pub servo_us: u16,
}
impl Command {
    pub fn new(kind: Kind, session: u64, sequence: u32) -> Self {
        Self {
            kind,
            session,
            sequence,
            boot_id: 0,
            challenge: 0,
            left_permille: 0,
            right_permille: 0,
            servo_us: 0,
        }
    }
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncoderCounts {
    pub left: u32,
    pub right: u32,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Feedback {
    pub session: u64,
    pub ack_sequence: u32,
    pub boot_id: u64,
    pub challenge: u64,
    /// MCU clock, independent of host monotonic and Unix epoch clocks.
    pub sample_us: u64,
    pub left_count: u32,
    pub right_count: u32,
    pub state: State,
    pub fault: Fault,
    pub status: Status,
}
pub fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xedb8_8320 & 0u32.wrapping_sub(crc & 1));
        }
    }
    !crc
}
fn put<const N: usize>(frame: &mut Frame, at: usize, bytes: [u8; N]) {
    frame[at..at + N].copy_from_slice(&bytes);
}
fn get<const N: usize>(frame: &Frame, at: usize) -> [u8; N] {
    let mut bytes = [0; N];
    bytes.copy_from_slice(&frame[at..at + N]);
    bytes
}
fn begin(kind: Kind) -> Frame {
    let mut f = [0; FRAME_SIZE];
    f[..4].copy_from_slice(b"JCAR");
    f[4] = 1;
    f[5] = kind as u8;
    f
}
fn finish(mut f: Frame) -> Frame {
    let crc = crc32(&f[..60]);
    put(&mut f, 60, crc.to_le_bytes());
    f
}
pub fn valid_frame(f: &Frame) -> bool {
    &f[..4] == b"JCAR"
        && f[4] == 1
        && f[6..8] == [0, 0]
        && u32::from_le_bytes(get(f, 60)) == crc32(&f[..60])
}
pub fn encode_command(c: Command) -> Frame {
    let mut f = begin(c.kind);
    put(&mut f, 8, c.session.to_le_bytes());
    put(&mut f, 16, c.sequence.to_le_bytes());
    put(&mut f, 20, c.boot_id.to_le_bytes());
    put(&mut f, 28, c.challenge.to_le_bytes());
    put(&mut f, 36, c.left_permille.to_le_bytes());
    put(&mut f, 38, c.right_permille.to_le_bytes());
    put(&mut f, 40, c.servo_us.to_le_bytes());
    finish(f)
}
pub fn decode_command(f: &Frame) -> Option<Command> {
    if !valid_frame(f) || f[42..60].iter().any(|x| *x != 0) {
        return None;
    }
    let kind = match f[5] {
        1 => Kind::Hello,
        2 => Kind::Arm,
        3 => Kind::Actuate,
        4 => Kind::Disarm,
        5 => Kind::Poll,
        _ => return None,
    };
    Some(Command {
        kind,
        session: u64::from_le_bytes(get(f, 8)),
        sequence: u32::from_le_bytes(get(f, 16)),
        boot_id: u64::from_le_bytes(get(f, 20)),
        challenge: u64::from_le_bytes(get(f, 28)),
        left_permille: i16::from_le_bytes(get(f, 36)),
        right_permille: i16::from_le_bytes(get(f, 38)),
        servo_us: u16::from_le_bytes(get(f, 40)),
    })
}
pub fn encode_feedback(t: Feedback) -> Frame {
    let mut f = begin(Kind::Feedback);
    put(&mut f, 8, t.session.to_le_bytes());
    put(&mut f, 16, t.ack_sequence.to_le_bytes());
    put(&mut f, 20, t.boot_id.to_le_bytes());
    put(&mut f, 28, t.challenge.to_le_bytes());
    put(&mut f, 36, t.sample_us.to_le_bytes());
    put(&mut f, 44, t.left_count.to_le_bytes());
    put(&mut f, 48, t.right_count.to_le_bytes());
    f[52] = t.state as u8;
    f[53] = t.fault as u8;
    f[54] = t.status as u8;
    finish(f)
}
pub fn decode_feedback(f: &Frame) -> Option<Feedback> {
    if !valid_frame(f) || f[5] != 128 || f[55..60].iter().any(|x| *x != 0) {
        return None;
    }
    let state = match f[52] {
        0 => State::Disarmed,
        1 => State::Armed,
        2 => State::Fault,
        _ => return None,
    };
    let fault = match f[53] {
        0 => Fault::None,
        1 => Fault::Watchdog,
        2 => Fault::InvalidConfiguration,
        3 => Fault::Hardware,
        4 => Fault::Clock,
        _ => return None,
    };
    let status = match f[54] {
        0 => Status::Accepted,
        1 => Status::BadSession,
        2 => Status::Replay,
        3 => Status::ExpiredChallenge,
        4 => Status::NotArmed,
        5 => Status::InvalidCommand,
        6 => Status::ConfigBlocked,
        _ => return None,
    };
    Some(Feedback {
        session: u64::from_le_bytes(get(f, 8)),
        ack_sequence: u32::from_le_bytes(get(f, 16)),
        boot_id: u64::from_le_bytes(get(f, 20)),
        challenge: u64::from_le_bytes(get(f, 28)),
        sample_us: u64::from_le_bytes(get(f, 36)),
        left_count: u32::from_le_bytes(get(f, 44)),
        right_count: u32::from_le_bytes(get(f, 48)),
        state,
        fault,
        status,
    })
}
#[derive(Debug, Clone)]
pub struct StreamDecoder {
    data: Frame,
    size: usize,
}
impl Default for StreamDecoder {
    fn default() -> Self {
        Self {
            data: [0; FRAME_SIZE],
            size: 0,
        }
    }
}
impl StreamDecoder {
    pub fn push(&mut self, byte: u8) -> Option<Frame> {
        self.data[self.size] = byte;
        self.size += 1;
        if self.size < FRAME_SIZE {
            return None;
        }
        if valid_frame(&self.data) {
            self.size = 0;
            return Some(self.data);
        }
        self.data.copy_within(1.., 0);
        self.size = FRAME_SIZE - 1;
        None
    }
    pub fn reset(&mut self) {
        self.size = 0;
    }
}
#[derive(Clone, Copy, Debug, Default)]
pub struct EndpointConfig {
    pub verified: bool,
    pub watchdog_us: u64,
    pub challenge_timeout_us: u64,
    pub servo_min_us: u16,
    pub servo_max_us: u16,
}
impl EndpointConfig {
    pub fn valid(self) -> bool {
        self.verified
            && self.watchdog_us > 0
            && self.challenge_timeout_us > 0
            && self.challenge_timeout_us <= self.watchdog_us
            && self.servo_min_us > 0
            && self.servo_max_us > self.servo_min_us
    }
}
pub trait HardwareIo {
    fn ready(&self) -> bool;
    fn apply(&mut self, left: i16, right: i16, servo: u16) -> bool;
    fn stop(&mut self) -> bool;
    fn read_encoders(&mut self) -> EncoderCounts;
}
/// Endpoint state for simulation/testing. The external MCU remains independently implemented.
/// Hardware is borrowed for each operation, avoiding self-referential simulator ownership.
pub struct Endpoint {
    config: EndpointConfig,
    boot_id: u64,
    session: u64,
    challenge: u64,
    challenge_counter: u64,
    challenge_issued_us: u64,
    last_motion_us: u64,
    last_time_us: u64,
    last_sequence: u32,
    state: State,
    fault: Fault,
}
impl Endpoint {
    pub fn new(hw: &mut impl HardwareIo, config: EndpointConfig, boot_id: u64) -> Self {
        let mut s = Self {
            config,
            boot_id,
            session: 0,
            challenge: 0,
            challenge_counter: 0,
            challenge_issued_us: 0,
            last_motion_us: 0,
            last_time_us: 0,
            last_sequence: 0,
            state: State::Disarmed,
            fault: Fault::None,
        };
        if !config.valid() || boot_id == 0 || !hw.ready() {
            s.state = State::Fault;
            s.fault = Fault::InvalidConfiguration;
        } else if !hw.stop() {
            s.state = State::Fault;
            s.fault = Fault::Hardware;
        }
        s
    }
    fn fail(&mut self, hw: &mut impl HardwareIo, fault: Fault) {
        if self.config.valid() && hw.ready() {
            hw.stop();
        }
        self.state = State::Fault;
        self.fault = fault;
    }
    fn stop_and_disarm(&mut self, hw: &mut impl HardwareIo) {
        self.state = State::Disarmed;
        self.fault = Fault::None;
        if !self.config.valid() || !hw.ready() || self.boot_id == 0 {
            self.state = State::Fault;
            self.fault = Fault::InvalidConfiguration;
        } else if !hw.stop() {
            self.state = State::Fault;
            self.fault = Fault::Hardware;
        }
    }
    fn new_challenge(&mut self, now: u64) {
        self.challenge_counter = self.challenge_counter.wrapping_add(1);
        if self.challenge_counter == 0 {
            self.challenge_counter = 1;
        }
        self.challenge = self.challenge_counter;
        self.challenge_issued_us = now;
    }
    pub fn tick(&mut self, hw: &mut impl HardwareIo, now: u64) {
        if now < self.last_time_us {
            self.fail(hw, Fault::Clock);
            self.challenge = 0;
        }
        self.last_time_us = now;
        if self.config.valid() && !hw.ready() {
            self.fail(hw, Fault::Hardware);
        }
        if self.state == State::Armed
            && now.saturating_sub(self.last_motion_us) >= self.config.watchdog_us
        {
            self.fail(hw, Fault::Watchdog);
        }
    }
    pub fn snapshot(
        &mut self,
        hw: &mut impl HardwareIo,
        now: u64,
        ack: u32,
        status: Status,
    ) -> Feedback {
        let c = hw.read_encoders();
        if self.config.valid() && !hw.ready() {
            self.fail(hw, Fault::Hardware);
        }
        Feedback {
            session: self.session,
            ack_sequence: ack,
            boot_id: self.boot_id,
            challenge: self.challenge,
            sample_us: now,
            left_count: c.left,
            right_count: c.right,
            state: self.state,
            fault: self.fault,
            status,
        }
    }
    pub fn handle(&mut self, hw: &mut impl HardwareIo, c: Command, now: u64) -> Feedback {
        self.tick(hw, now);
        let status = self.process(hw, c, now);
        self.snapshot(hw, now, c.sequence, status)
    }
    fn process(&mut self, hw: &mut impl HardwareIo, c: Command, now: u64) -> Status {
        if c.kind == Kind::Feedback || c.sequence == 0 || c.session == 0 {
            return Status::InvalidCommand;
        }
        if c.kind != Kind::Actuate
            && (c.left_permille != 0 || c.right_permille != 0 || c.servo_us != 0)
        {
            return Status::InvalidCommand;
        }
        if c.kind == Kind::Hello {
            self.stop_and_disarm(hw);
            self.session = c.session;
            self.last_sequence = c.sequence;
            self.new_challenge(now);
            return Status::Accepted;
        }
        if c.session != self.session || c.boot_id != self.boot_id {
            return Status::BadSession;
        }
        if c.sequence <= self.last_sequence {
            return Status::Replay;
        }
        if c.kind == Kind::Disarm {
            self.last_sequence = c.sequence;
            self.stop_and_disarm(hw);
            self.new_challenge(now);
            return Status::Accepted;
        }
        if c.kind == Kind::Poll {
            self.last_sequence = c.sequence;
            self.new_challenge(now);
            return Status::Accepted;
        }
        if !self.config.valid() || !hw.ready() || self.boot_id == 0 {
            self.fail(hw, Fault::InvalidConfiguration);
            return Status::ConfigBlocked;
        }
        if self.challenge == 0
            || c.challenge != self.challenge
            || now
                .checked_sub(self.challenge_issued_us)
                .is_none_or(|age| age >= self.config.challenge_timeout_us)
        {
            return Status::ExpiredChallenge;
        }
        self.last_sequence = c.sequence;
        self.new_challenge(now);
        if c.kind == Kind::Arm {
            if self.state == State::Armed {
                return Status::InvalidCommand;
            }
            if !hw.stop() {
                self.fail(hw, Fault::Hardware);
                return Status::ConfigBlocked;
            }
            self.state = State::Armed;
            self.fault = Fault::None;
            self.last_motion_us = now;
            return Status::Accepted;
        }
        if self.state != State::Armed {
            return Status::NotArmed;
        }
        if !(-1000..=1000).contains(&c.left_permille)
            || !(-1000..=1000).contains(&c.right_permille)
            || (c.servo_us != 0
                && !(self.config.servo_min_us..=self.config.servo_max_us).contains(&c.servo_us))
        {
            self.stop_and_disarm(hw);
            return Status::InvalidCommand;
        }
        if !hw.apply(c.left_permille, c.right_permille, c.servo_us) {
            self.fail(hw, Fault::Hardware);
            return Status::ConfigBlocked;
        }
        self.last_motion_us = now;
        Status::Accepted
    }
}
/// Motor wire encoding reference, useful for protocol fixtures only; host never writes this UART.
pub fn sabertooth_motor(address: u8, channel: u8, demand: i16) -> Option<[u8; 4]> {
    if !(128..=135).contains(&address)
        || !(1..=2).contains(&channel)
        || !(-1000..=1000).contains(&demand)
    {
        return None;
    }
    let command = if channel == 1 { 0 } else { 4 } + u8::from(demand < 0);
    let value = ((i32::from(demand).abs() * 127) / 1000) as u8;
    Some([
        address,
        command,
        value,
        address.wrapping_add(command).wrapping_add(value) & 127,
    ])
}
