#![allow(dead_code)]
use std::collections::VecDeque;
use xiaobots_jetcar::{link::ByteTransport, protocol::*};
#[derive(Default)]
pub struct Hardware {
    pub left: i16,
    pub right: i16,
    pub servo: u16,
    pub applies: u64,
    pub stops: u64,
    pub fail: bool,
    pub unready: bool,
    pub counts: EncoderCounts,
}
impl HardwareIo for Hardware {
    fn ready(&self) -> bool {
        !self.unready
    }
    fn apply(&mut self, l: i16, r: i16, s: u16) -> bool {
        self.left = l;
        self.right = r;
        if s != 0 {
            self.servo = s;
        }
        self.applies += 1;
        !self.fail
    }
    fn stop(&mut self) -> bool {
        self.left = 0;
        self.right = 0;
        self.stops += 1;
        !self.fail
    }
    fn read_encoders(&mut self) -> EncoderCounts {
        self.counts
    }
}
pub fn endpoint_config() -> EndpointConfig {
    EndpointConfig {
        verified: true,
        watchdog_us: 100_000,
        challenge_timeout_us: 50_000,
        servo_min_us: 500,
        servo_max_us: 2500,
    }
}
pub struct Transport {
    pub hardware: Hardware,
    pub endpoint: Endpoint,
    pub commands: Vec<Command>,
    pub times: Vec<u64>,
    pub now: u64,
    pub fail_next_write: bool,
    pub silent: bool,
    pub hold_reads: bool,
    pub write_limit: usize,
    pub read_limit: usize,
    pub rx: VecDeque<u8>,
    pub decoder: StreamDecoder,
}
impl Default for Transport {
    fn default() -> Self {
        let mut hardware = Hardware::default();
        let endpoint = Endpoint::new(&mut hardware, endpoint_config(), 99);
        Self {
            hardware,
            endpoint,
            commands: vec![],
            times: vec![],
            now: 1_000_000_000,
            fail_next_write: false,
            silent: false,
            hold_reads: false,
            write_limit: usize::MAX,
            read_limit: usize::MAX,
            rx: VecDeque::new(),
            decoder: StreamDecoder::default(),
        }
    }
}
impl Transport {
    pub fn advance(&mut self, now: u64) {
        self.now = now;
        self.endpoint.tick(&mut self.hardware, now / 1000);
    }
}
impl ByteTransport for Transport {
    fn write(&mut self, bytes: &[u8]) -> Result<usize, String> {
        if self.fail_next_write {
            self.fail_next_write = false;
            return Err("injected serial failure".into());
        }
        let n = bytes.len().min(self.write_limit);
        for byte in &bytes[..n] {
            if let Some(f) = self.decoder.push(*byte) {
                let c = decode_command(&f).ok_or("invalid test command")?;
                self.commands.push(c);
                self.times.push(self.now);
                let feedback = self.endpoint.handle(&mut self.hardware, c, self.now / 1000);
                if !self.silent {
                    self.rx.extend(encode_feedback(feedback));
                }
            }
        }
        Ok(n)
    }
    fn read(&mut self, bytes: &mut [u8]) -> Result<usize, String> {
        if self.hold_reads {
            return Ok(0);
        }
        let n = bytes.len().min(self.rx.len()).min(self.read_limit);
        for out in &mut bytes[..n] {
            *out = self.rx.pop_front().unwrap();
        }
        Ok(n)
    }
}
