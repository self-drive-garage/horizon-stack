mod common;
use common::*;
use xiaobots_jetcar::{
    link::{ByteTransport, CommandLink},
    protocol::*,
};
#[test]
fn crc_and_golden_hello_match_existing_mcu() {
    assert_eq!(crc32(b"123456789"), 0xcbf43926);
    let hello = encode_command(Command::new(Kind::Hello, 77, 1));
    let hex: String = hello.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(
        hex,
        "4a434152010100004d000000000000000100000000000000000000000000000000000000000000000000000000000000000000000000000000000000240f5815"
    );
}
#[test]
fn wire_round_trip_and_all_single_bit_errors() {
    let c = Command {
        kind: Kind::Actuate,
        session: 0x1122334455667788,
        sequence: 42,
        boot_id: 11,
        challenge: 12,
        left_permille: -1000,
        right_permille: 999,
        servo_us: 1500,
    };
    let f = encode_command(c);
    assert_eq!(decode_command(&f), Some(c));
    assert_eq!(f[36..38], [0x18, 0xfc]);
    for i in 0..64 {
        for bit in 0..8 {
            let mut corrupt = f;
            corrupt[i] ^= 1 << bit;
            assert!(decode_command(&corrupt).is_none());
        }
    }
    let t = Feedback {
        session: 77,
        ack_sequence: 9,
        boot_id: 12,
        challenge: 13,
        sample_us: 0x100000001,
        left_count: u32::MAX,
        state: State::Fault,
        fault: Fault::Watchdog,
        status: Status::NotArmed,
        ..Default::default()
    };
    assert_eq!(decode_feedback(&encode_feedback(t)), Some(t));
    assert!(decode_command(&encode_feedback(t)).is_none());
    assert!(decode_feedback(&f).is_none());
}
#[test]
fn valid_crc_does_not_allow_reserved_or_invalid_enum_fields() {
    for index in [6, 7, 42, 59] {
        let mut f = encode_command(Command::new(Kind::Hello, 77, 1));
        f[index] = 1;
        let crc = crc32(&f[..60]);
        f[60..].copy_from_slice(&crc.to_le_bytes());
        assert!(decode_command(&f).is_none());
    }
    for index in [52, 53, 54, 55] {
        let mut f = encode_feedback(Feedback::default());
        f[index] = 255;
        let crc = crc32(&f[..60]);
        f[60..].copy_from_slice(&crc.to_le_bytes());
        assert!(decode_feedback(&f).is_none());
    }
}
#[test]
fn decoder_recovers_from_noise_insertion_and_truncation() {
    let frame = encode_command(Command::new(Kind::Hello, 1, 1));
    for prefix in 0..64 {
        let mut d = StreamDecoder::default();
        for _ in 0..4096 {
            assert!(d.push(0x55).is_none());
        }
        for b in &frame[..prefix] {
            assert!(d.push(*b).is_none());
        }
        let mut found = vec![];
        for b in frame {
            if let Some(f) = d.push(b) {
                found.push(f);
            }
        }
        assert_eq!(found, vec![frame]);
    }
}
struct Fixture {
    hw: Hardware,
    endpoint: Endpoint,
    c: Command,
}
impl Fixture {
    fn new() -> Self {
        let mut hw = Hardware::default();
        let endpoint = Endpoint::new(&mut hw, endpoint_config(), 99);
        Self {
            hw,
            endpoint,
            c: Command::new(Kind::Hello, 77, 1),
        }
    }
    fn send(&mut self, kind: Kind, now: u64) -> Feedback {
        self.c.kind = kind;
        let f = self.endpoint.handle(&mut self.hw, self.c, now);
        self.c.boot_id = f.boot_id;
        self.c.challenge = f.challenge;
        self.c.sequence = self.c.sequence.wrapping_add(1);
        f
    }
    fn start(&mut self) {
        assert_eq!(self.send(Kind::Hello, 100).state, State::Disarmed);
        assert_eq!(self.send(Kind::Arm, 200).state, State::Armed);
    }
}
#[test]
fn watchdog_is_not_refreshed_by_poll_replay_or_repeated_arm() {
    let mut f = Fixture::new();
    f.start();
    assert_eq!(f.hw.servo, 0);
    f.c.left_permille = 300;
    f.c.servo_us = 1500;
    f.c.kind = Kind::Actuate;
    let motion = f.c;
    assert_eq!(f.send(Kind::Actuate, 300).status, Status::Accepted);
    assert_eq!(
        f.endpoint.handle(&mut f.hw, motion, 400).status,
        Status::Replay
    );
    f.c.left_permille = 0;
    f.c.servo_us = 0;
    assert_eq!(f.send(Kind::Arm, 500).status, Status::InvalidCommand);
    f.send(Kind::Poll, 90_000);
    f.endpoint.tick(&mut f.hw, 100_300);
    assert_eq!(f.hw.left, 0);
    assert_eq!(f.hw.servo, 1500);
    assert_eq!(f.send(Kind::Actuate, 100_301).status, Status::NotArmed);
    assert_eq!(f.send(Kind::Arm, 100_302).state, State::Armed);
    assert_eq!(f.send(Kind::Hello, 100_303).state, State::Disarmed);
}
#[test]
fn endpoint_checks_challenge_boot_session_and_range() {
    let mut f = Fixture::new();
    f.start();
    let mut stale = f.c;
    f.send(Kind::Poll, 300);
    stale.kind = Kind::Actuate;
    stale.sequence = f.c.sequence;
    assert_eq!(
        f.endpoint.handle(&mut f.hw, stale, 301).status,
        Status::ExpiredChallenge
    );
    assert_eq!(
        f.send(Kind::Actuate, 50_300).status,
        Status::ExpiredChallenge
    );
    f.send(Kind::Poll, 50_301);
    let mut wrong = f.c;
    wrong.boot_id = 100;
    assert_eq!(
        f.endpoint.handle(&mut f.hw, wrong, 50_302).status,
        Status::BadSession
    );
    f.c.servo_us = 400;
    assert_eq!(f.send(Kind::Actuate, 50_303).status, Status::InvalidCommand);
    assert_eq!(f.hw.applies, 0);
    f.c.servo_us = 0;
    f.send(Kind::Arm, 50_304);
    f.endpoint.tick(&mut f.hw, 50_000);
    assert_eq!(
        f.endpoint
            .snapshot(&mut f.hw, 50_000, 0, Status::Accepted)
            .fault,
        Fault::Clock
    );
}
#[test]
fn blocked_configuration_reports_encoders_without_actuation() {
    let mut hw = Hardware {
        unready: true,
        counts: EncoderCounts {
            left: 2139,
            right: 2190,
        },
        ..Default::default()
    };
    let mut ep = Endpoint::new(&mut hw, EndpointConfig::default(), 99);
    let f = ep.handle(&mut hw, Command::new(Kind::Hello, 77, 1), 100);
    assert_eq!(f.left_count, 2139);
    assert_eq!(f.fault, Fault::InvalidConfiguration);
    let c = Command {
        kind: Kind::Arm,
        sequence: 2,
        boot_id: f.boot_id,
        challenge: f.challenge,
        ..Command::new(Kind::Arm, 77, 2)
    };
    assert_eq!(ep.handle(&mut hw, c, 200).status, Status::ConfigBlocked);
    assert_eq!(hw.applies, 0);
    assert_eq!(hw.stops, 0);
}
#[test]
fn hardware_failures_and_sequence_wrap_fail_closed() {
    let mut f = Fixture::new();
    f.start();
    f.hw.fail = true;
    assert_eq!(f.send(Kind::Actuate, 300).fault, Fault::Hardware);
    let mut f = Fixture::new();
    f.start();
    f.c.sequence = u32::MAX;
    f.send(Kind::Poll, 300);
    f.c.sequence = 1;
    assert_eq!(f.send(Kind::Actuate, 301).status, Status::Replay);
    assert_eq!(f.send(Kind::Hello, 302).state, State::Disarmed);
}
fn connect(t: &mut Transport, l: &mut CommandLink) {
    assert!(l.send_control(Kind::Hello, t.now));
    assert!(l.pump(t, t.now).unwrap().is_some());
}
#[test]
fn link_partial_reads_and_writes_are_bounded() {
    let mut t = Transport {
        write_limit: 7,
        read_limit: 5,
        ..Default::default()
    };
    let mut l = CommandLink::new(10, 100_000_000);
    assert!(l.send_control(Kind::Hello, t.now));
    for _ in 0..30 {
        l.pump(&mut t, 1_000_000_000).unwrap();
    }
    assert!(l.ready());
    assert_eq!(t.commands.len(), 1);
}
#[test]
fn stop_supersedes_unsent_and_partial_motion() {
    for partial in [0, 7, 63] {
        let mut t = Transport::default();
        let mut l = CommandLink::new(10, 100_000_000);
        connect(&mut t, &mut l);
        assert!(l.send_control(Kind::Arm, t.now));
        l.pump(&mut t, 1_000_000_000).unwrap();
        assert!(l.send(Kind::Actuate, t.now, 500, 500, 1500));
        if partial > 0 {
            t.write_limit = partial;
            l.pump(&mut t, 1_000_000_000).unwrap();
        }
        l.request_disarm();
        t.write_limit = usize::MAX;
        l.pump(&mut t, 1_000_000_000).unwrap();
        assert!(l.ready());
        assert_eq!(t.hardware.applies, 0);
        assert_eq!(t.commands.last().unwrap().kind, Kind::Disarm);
    }
}
#[test]
fn silence_timeout_and_clock_regression_are_sticky() {
    for now in [999_999_999, 1_100_000_000] {
        let mut t = Transport {
            silent: true,
            ..Default::default()
        };
        let mut l = CommandLink::new(10, 100_000_000);
        l.send_control(Kind::Hello, 1_000_000_000);
        l.pump(&mut t, 1_000_000_000).unwrap();
        assert!(l.pump(&mut t, now).is_err());
        assert!(l.pump(&mut t, 1_000_000_001).is_err());
        assert!(!l.send_control(Kind::Hello, 1_000_000_001));
    }
}
#[test]
fn rejected_or_rebooted_feedback_latches_link_error() {
    for reboot in [false, true] {
        let mut t = Transport::default();
        let mut l = CommandLink::new(10, 100_000_000);
        connect(&mut t, &mut l);
        l.send_control(Kind::Poll, t.now);
        t.silent = true;
        let f = Feedback {
            session: 10,
            ack_sequence: 2,
            boot_id: if reboot { 100 } else { 99 },
            status: if reboot {
                Status::Accepted
            } else {
                Status::Replay
            },
            ..Default::default()
        };
        t.rx.extend(encode_feedback(f));
        assert!(l.pump(&mut t, 1_000_000_000).is_err());
    }
}
#[test]
fn wrong_session_or_old_ack_cannot_complete_transaction() {
    let mut t = Transport {
        silent: true,
        ..Default::default()
    };
    let mut l = CommandLink::new(10, 100_000_000);
    l.send_control(Kind::Hello, t.now);
    for (session, seq) in [(11, 1), (10, 0)] {
        t.rx.extend(encode_feedback(Feedback {
            session,
            ack_sequence: seq,
            boot_id: 99,
            ..Default::default()
        }));
        assert!(l.pump(&mut t, 1_000_000_000).unwrap().is_none());
        assert!(l.pending());
    }
}
#[test]
fn malformed_transport_lengths_are_errors() {
    struct Bad(bool);
    impl ByteTransport for Bad {
        fn read(&mut self, b: &mut [u8]) -> Result<usize, String> {
            Ok(b.len() + 1)
        }
        fn write(&mut self, b: &[u8]) -> Result<usize, String> {
            Ok(if self.0 { b.len() + 1 } else { b.len() })
        }
    }
    for bad_write in [false, true] {
        let mut l = CommandLink::new(1, 100);
        l.send_control(Kind::Hello, 0);
        assert!(l.pump(&mut Bad(bad_write), 0).is_err());
    }
}
#[test]
fn sabertooth_truncates_small_demand() {
    assert_eq!(sabertooth_motor(128, 1, 1000), Some([128, 0, 127, 127]));
    assert_eq!(sabertooth_motor(128, 2, -1000), Some([128, 5, 127, 4]));
    assert_eq!(sabertooth_motor(128, 1, 7).unwrap()[2], 0);
    for args in [(0, 1, 0), (128, 0, 0), (128, 1, 1001)] {
        assert!(sabertooth_motor(args.0, args.1, args.2).is_none());
    }
}

#[test]
fn queued_sent_and_acknowledged_commands_are_distinct_evidence() {
    let mut t = Transport {
        write_limit: 7,
        hold_reads: true,
        ..Default::default()
    };
    let mut link = CommandLink::new(10, 100_000_000);
    assert!(link.send_control(Kind::Hello, t.now));
    let queued = link.pending_command().unwrap();
    assert_eq!(link.pending_bytes_written(), 0);
    assert_eq!(link.last_sent_command(), None);
    link.pump(&mut t, 1_000_000_000).unwrap();
    assert_eq!(link.pending_bytes_written(), 7);
    assert_eq!(link.last_sent_command(), None);
    t.write_limit = usize::MAX;
    link.pump(&mut t, 1_000_000_001).unwrap();
    assert_eq!(link.pending_bytes_written(), 64);
    assert_eq!(link.last_sent_command(), Some(queued));
    assert_eq!(link.last_sent_at_ns(), Some(1_000_000_001));
    assert_eq!(link.last_acknowledged_command(), None);
    t.hold_reads = false;
    link.pump(&mut t, 1_000_000_002).unwrap();
    assert_eq!(link.pending_command(), None);
    assert_eq!(link.last_acknowledged_command(), Some(queued));
    assert!(link.send_control(Kind::Arm, 1_000_000_003));
    link.request_disarm();
    link.pump(&mut t, 1_000_000_003).unwrap();
    assert_eq!(link.last_sent_command().unwrap().kind, Kind::Disarm);
    assert_eq!(link.last_acknowledged_command().unwrap().kind, Kind::Disarm);
    assert!(t.commands.iter().all(|command| command.kind != Kind::Arm));
}
