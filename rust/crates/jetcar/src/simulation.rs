//! Explicit synthetic plant and wire-level MCU endpoint. Not a calibrated physical model.
use crate::{
    control::{Config, OperatorSample},
    link::ByteTransport,
    protocol::*,
};
#[derive(Clone, Debug)]
pub struct SimulatedHardware {
    pub config: Config,
    pub left_demand: f64,
    pub right_demand: f64,
    pub left_speed: f64,
    pub right_speed: f64,
    pub left_count: f64,
    pub right_count: f64,
    pub servo: u16,
    pub ready: bool,
    pub succeeds: bool,
    pub applications: u64,
    pub stops: u64,
}
impl SimulatedHardware {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            left_demand: 0.0,
            right_demand: 0.0,
            left_speed: 0.0,
            right_speed: 0.0,
            left_count: 0.0,
            right_count: 0.0,
            servo: 0,
            ready: true,
            succeeds: true,
            applications: 0,
            stops: 0,
        }
    }
    pub fn advance(&mut self, dt: f64) {
        let alpha = 1.0 - (-dt / 0.1).exp();
        self.left_speed +=
            alpha * (self.left_demand * self.config.limits.wheel_speed_mps - self.left_speed);
        self.right_speed +=
            alpha * (self.right_demand * self.config.limits.wheel_speed_mps - self.right_speed);
        let circumference = 2.0 * std::f64::consts::PI * self.config.geometry.wheel_radius_m;
        self.left_count +=
            self.left_speed * dt / circumference * self.config.encoders.left_counts_per_revolution;
        self.right_count += self.right_speed * dt / circumference
            * self.config.encoders.right_counts_per_revolution;
    }
}
impl HardwareIo for SimulatedHardware {
    fn ready(&self) -> bool {
        self.ready
    }
    fn apply(&mut self, l: i16, r: i16, s: u16) -> bool {
        self.applications += 1;
        self.left_demand = f64::from(l) / 1000.0;
        self.right_demand = f64::from(r) / 1000.0;
        if s != 0 {
            self.servo = s;
        }
        self.succeeds
    }
    fn stop(&mut self) -> bool {
        self.stops += 1;
        self.left_demand = 0.0;
        self.right_demand = 0.0;
        self.succeeds
    }
    fn read_encoders(&mut self) -> EncoderCounts {
        EncoderCounts {
            left: (self.left_count as i64) as u32,
            right: (self.right_count as i64) as u32,
        }
    }
}
pub struct Simulator {
    pub hardware: SimulatedHardware,
    endpoint: Endpoint,
    decoder: StreamDecoder,
    rx: Frame,
    rx_size: usize,
    rx_offset: usize,
    now_us: u64,
    previous_ns: Option<u64>,
}
impl Simulator {
    pub fn new(config: Config) -> Self {
        Self::with_endpoint(
            config,
            EndpointConfig {
                verified: true,
                watchdog_us: 100_000,
                challenge_timeout_us: 50_000,
                servo_min_us: 500,
                servo_max_us: 2500,
            },
            0x5349_4d01,
        )
    }
    pub fn with_endpoint(config: Config, endpoint_config: EndpointConfig, boot_id: u64) -> Self {
        let mut hardware = SimulatedHardware::new(config);
        let endpoint = Endpoint::new(&mut hardware, endpoint_config, boot_id);
        Self {
            hardware,
            endpoint,
            decoder: StreamDecoder::default(),
            rx: [0; FRAME_SIZE],
            rx_size: 0,
            rx_offset: 0,
            now_us: 0,
            previous_ns: None,
        }
    }
    pub fn advance(&mut self, now_ns: u64) {
        if let Some(previous) = self.previous_ns
            && let Some(dt) = now_ns.checked_sub(previous)
        {
            self.hardware.advance((dt as f64 * 1e-9).min(0.1));
        }
        self.previous_ns = Some(now_ns);
        self.now_us = now_ns / 1000;
        self.endpoint.tick(&mut self.hardware, self.now_us);
    }
    pub fn reboot(&mut self, config: EndpointConfig, boot_id: u64) {
        self.endpoint = Endpoint::new(&mut self.hardware, config, boot_id);
        self.decoder.reset();
        self.rx_size = 0;
        self.rx_offset = 0;
    }
    pub fn snapshot(&mut self) -> Feedback {
        self.endpoint
            .snapshot(&mut self.hardware, self.now_us, 0, Status::Accepted)
    }
}
impl ByteTransport for Simulator {
    fn write(&mut self, bytes: &[u8]) -> Result<usize, String> {
        for b in bytes {
            if let Some(frame) = self.decoder.push(*b)
                && let Some(command) = decode_command(&frame)
            {
                if self.rx_size != 0 {
                    return Err("simulation receive queue overflow".into());
                }
                self.rx = encode_feedback(self.endpoint.handle(
                    &mut self.hardware,
                    command,
                    self.now_us,
                ));
                self.rx_size = FRAME_SIZE;
                self.rx_offset = 0;
            }
        }
        Ok(bytes.len())
    }
    fn read(&mut self, bytes: &mut [u8]) -> Result<usize, String> {
        let n = bytes.len().min(self.rx_size);
        bytes[..n].copy_from_slice(&self.rx[self.rx_offset..self.rx_offset + n]);
        self.rx_size -= n;
        self.rx_offset += n;
        Ok(n)
    }
}
pub struct SyntheticInput {
    origin: Option<u64>,
    duration_ns: u64,
    arm_sent: bool,
}
impl SyntheticInput {
    pub fn new(duration_ns: u64) -> Self {
        Self {
            origin: None,
            duration_ns,
            arm_sent: false,
        }
    }
    pub fn poll(&mut self, now: u64) -> OperatorSample {
        let origin = *self.origin.get_or_insert(now);
        let elapsed = now.saturating_sub(origin);
        let arm = !self.arm_sent && elapsed >= 200_000_000;
        self.arm_sent |= arm;
        let stop = self.duration_ns / 10 * 7;
        let driving = elapsed >= 500_000_000 && elapsed < stop;
        OperatorSample {
            speed_mps: if driving { 0.15 } else { 0.0 },
            steering_rad: if driving { 0.20 } else { 0.0 },
            deadman: elapsed < stop,
            arm,
            reset: false,
            quit: elapsed >= self.duration_ns,
        }
    }
}
