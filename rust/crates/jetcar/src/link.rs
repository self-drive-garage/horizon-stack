//! Bounded, single-outstanding-transaction host link. Only its caller owns the transport.
use crate::protocol::*;
pub trait ByteTransport {
    fn read(&mut self, bytes: &mut [u8]) -> Result<usize, String>;
    fn write(&mut self, bytes: &[u8]) -> Result<usize, String>;
}
pub struct CommandLink {
    session: u64,
    timeout_ns: u64,
    sent_at: u64,
    last_received_ns: u64,
    sequence: u32,
    frame: Frame,
    offset: usize,
    pending: bool,
    priority_stop: bool,
    kind: Kind,
    decoder: StreamDecoder,
    feedback: Option<Feedback>,
    last_sent: Option<Command>,
    last_sent_at_ns: Option<u64>,
    last_acknowledged: Option<Command>,
    error: Option<String>,
}
impl CommandLink {
    pub fn new(session: u64, timeout_ns: u64) -> Self {
        Self {
            session,
            timeout_ns,
            sent_at: 0,
            last_received_ns: 0,
            sequence: 0,
            frame: [0; FRAME_SIZE],
            offset: 0,
            pending: false,
            priority_stop: false,
            kind: Kind::Hello,
            decoder: StreamDecoder::default(),
            feedback: None,
            last_sent: None,
            last_sent_at_ns: None,
            last_acknowledged: None,
            error: None,
        }
    }
    pub fn send(&mut self, kind: Kind, now_ns: u64, left: i16, right: i16, servo: u16) -> bool {
        if self.pending || self.error.is_some() || self.session == 0 || self.timeout_ns == 0 {
            return false;
        }
        let Some(sequence) = self.sequence.checked_add(1) else {
            self.error = Some("sequence exhausted; reconnect with a new session".into());
            return false;
        };
        if kind != Kind::Hello && self.feedback.is_none() {
            return false;
        }
        if kind == Kind::Feedback {
            return false;
        }
        self.kind = kind;
        self.sequence = sequence;
        let (boot_id, challenge) = if kind == Kind::Hello {
            (0, 0)
        } else {
            self.feedback
                .map(|f| (f.boot_id, f.challenge))
                .unwrap_or_default()
        };
        self.frame = encode_command(Command {
            kind,
            session: self.session,
            sequence,
            boot_id,
            challenge,
            left_permille: left,
            right_permille: right,
            servo_us: servo,
        });
        self.offset = 0;
        self.sent_at = now_ns;
        self.pending = true;
        true
    }
    pub fn send_control(&mut self, kind: Kind, now_ns: u64) -> bool {
        self.send(kind, now_ns, 0, 0, 0)
    }
    pub fn pump(
        &mut self,
        transport: &mut impl ByteTransport,
        now_ns: u64,
    ) -> Result<Option<Feedback>, String> {
        if let Some(e) = &self.error {
            return Err(e.clone());
        }
        let result = self.pump_inner(transport, now_ns);
        if let Err(error) = &result {
            self.error = Some(error.clone());
        }
        result
    }
    fn pump_inner(
        &mut self,
        transport: &mut impl ByteTransport,
        now_ns: u64,
    ) -> Result<Option<Feedback>, String> {
        if self.priority_stop && self.feedback.is_some() {
            if !(self.pending && self.kind == Kind::Disarm) {
                self.pending = false;
                if !self.send_control(Kind::Disarm, now_ns) {
                    return Err(self
                        .error
                        .clone()
                        .unwrap_or_else(|| "could not queue disarm".into()));
                }
            }
            self.priority_stop = false;
        }
        if self.pending
            && now_ns
                .checked_sub(self.sent_at)
                .is_none_or(|age| age >= self.timeout_ns)
        {
            return Err("serial transaction deadline exceeded".into());
        }
        if self.pending && self.offset < FRAME_SIZE {
            let n = transport.write(&self.frame[self.offset..])?;
            if n > FRAME_SIZE - self.offset {
                return Err("invalid transport write size".into());
            }
            self.offset += n;
            if self.offset == FRAME_SIZE {
                self.last_sent = decode_command(&self.frame);
                self.last_sent_at_ns = Some(now_ns);
            }
        }
        let mut bytes = [0; FRAME_SIZE * 4];
        let n = transport.read(&mut bytes)?;
        if n > bytes.len() {
            return Err("invalid transport read size".into());
        }
        let mut result = None;
        for byte in &bytes[..n] {
            let Some(frame) = self.decoder.push(*byte) else {
                continue;
            };
            let Some(reply) = decode_feedback(&frame) else {
                continue;
            };
            if !self.pending
                || self.offset != FRAME_SIZE
                || reply.session != self.session
                || reply.ack_sequence != self.sequence
            {
                continue;
            }
            if self.feedback.is_some_and(|f| f.boot_id != reply.boot_id) {
                return Err("MCU rebooted; restart and explicitly rearm".into());
            }
            if reply.boot_id == 0 || reply.status != Status::Accepted {
                return Err(format!("MCU rejected command, status={:?}", reply.status));
            }
            self.feedback = Some(reply);
            self.last_received_ns = now_ns;
            self.last_acknowledged = decode_command(&self.frame);
            self.pending = false;
            result = Some(reply);
        }
        Ok(result)
    }
    pub fn ready(&self) -> bool {
        self.feedback.is_some() && !self.pending && self.error.is_none()
    }
    pub fn request_disarm(&mut self) {
        self.priority_stop = true;
    }
    pub fn motion_pending(&self) -> bool {
        self.pending && matches!(self.kind, Kind::Arm | Kind::Actuate)
    }
    pub fn pending(&self) -> bool {
        self.pending
    }
    /// Includes fully written commands still awaiting acknowledgement. A caller can
    /// retain the original candidate ID/expiry until this transaction completes.
    pub fn pending_command(&self) -> Option<Command> {
        self.pending.then(|| decode_command(&self.frame)).flatten()
    }
    pub fn pending_bytes_written(&self) -> usize {
        if self.pending { self.offset } else { 0 }
    }
    /// Most recent complete frame accepted by the transport's write operation.
    /// This does not establish physical delivery, acceptance, or actuator output.
    pub fn last_sent_command(&self) -> Option<Command> {
        self.last_sent
    }
    pub fn last_sent_at_ns(&self) -> Option<u64> {
        self.last_sent_at_ns
    }
    /// Last command with a matching accepted MCU acknowledgement, not measured motion.
    pub fn last_acknowledged_command(&self) -> Option<Command> {
        self.last_acknowledged
    }
    pub fn feedback(&self) -> Option<&Feedback> {
        self.feedback.as_ref()
    }
    pub fn last_received_ns(&self) -> u64 {
        self.last_received_ns
    }
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }
}
