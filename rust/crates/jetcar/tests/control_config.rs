use serde_json::{Value, json};
use xiaobots_jetcar::{config::parse_hardware_config, control::*};
const STEP: u64 = 10_000_000;
fn near(a: f64, b: f64) {
    assert!((a - b).abs() < 1e-9, "{a} != {b}");
}
#[test]
fn default_hardware_and_every_verification_gate_fail_closed() {
    assert!(validate_config(&Config::default()).is_err());
    let synthetic = synthetic_config();
    assert!(validate_config(&synthetic).is_ok());
    assert!(!synthetic.geometry.verified);
    for gate in 0..9 {
        let mut c = synthetic.clone();
        c.kind = ConfigurationKind::Hardware;
        c.geometry.verified = true;
        c.encoders.verified = true;
        c.steering.verified = true;
        c.wheel_pid.verified = true;
        c.limits.verified = true;
        c.hardware = HardwareVerification {
            wiring: true,
            power: true,
            motor_controller: true,
            independent_stop: true,
        };
        match gate {
            0 => c.geometry.verified = false,
            1 => c.encoders.verified = false,
            2 => c.steering.verified = false,
            3 => c.wheel_pid.verified = false,
            4 => c.limits.verified = false,
            5 => c.hardware.wiring = false,
            6 => c.hardware.power = false,
            7 => c.hardware.motor_controller = false,
            8 => c.hardware.independent_stop = false,
            _ => {}
        }
        assert!(validate_config(&c).is_err());
    }
}
#[test]
fn kinematics_straight_turn_reverse_and_saturation() {
    let c = synthetic_config();
    let straight = ackermann(0.4, 0.0, c.geometry, 1.0).unwrap();
    near(straight.left_mps, 0.4);
    near(straight.right_mps, 0.4);
    let left = ackermann(0.4, 0.3, c.geometry, 1.0).unwrap();
    assert!(left.left_mps < left.right_mps);
    let right = ackermann(0.4, -0.3, c.geometry, 1.0).unwrap();
    near(left.left_mps, right.right_mps);
    let reverse = ackermann(-0.4, 0.3, c.geometry, 1.0).unwrap();
    near(reverse.left_mps, -left.left_mps);
    let saturated = ackermann(4.0, 0.3, c.geometry, 1.0).unwrap();
    near(saturated.right_mps, 1.0);
    near(
        saturated.left_mps / saturated.right_mps,
        left.left_mps / left.right_mps,
    );
    for a in [f64::NAN, f64::INFINITY, std::f64::consts::FRAC_PI_2] {
        assert!(ackermann(1.0, a, c.geometry, 1.0).is_err());
    }
}
#[test]
fn steering_asymmetric_reverse_and_invalid_maps() {
    let mut s = SteeringConfig {
        verified: false,
        points: vec![
            SteeringPoint {
                angle_rad: -0.5,
                pulse_us: 2000.0,
            },
            SteeringPoint {
                angle_rad: 0.0,
                pulse_us: 1400.0,
            },
            SteeringPoint {
                angle_rad: 0.5,
                pulse_us: 1100.0,
            },
        ],
    };
    near(steering_pulse(&s, -0.25).unwrap(), 1700.0);
    near(steering_pulse(&s, 0.25).unwrap(), 1250.0);
    assert!(steering_pulse(&s, 0.6).is_err());
    s.points[2].pulse_us = 1500.0;
    assert!(validate_steering(&s).is_err());
    s.points[2].pulse_us = 1100.0;
    s.points[1].angle_rad = -0.5;
    assert!(validate_steering(&s).is_err());
}
#[test]
fn counter_wrap_signs_quantization_and_rejected_sample_baseline() {
    assert_eq!(counter_delta(2, u32::MAX - 2).unwrap(), 5);
    assert_eq!(counter_delta(u32::MAX - 2, 2).unwrap(), -5);
    assert!(counter_delta(1 << 31, 0).is_err());
    let mut c = synthetic_config();
    c.encoders.right_sign = -1;
    c.encoders.right_counts_per_revolution = 2000.0;
    let mut e = EncoderEstimator::new(c.encoders, c.geometry.wheel_radius_m);
    assert!(
        e.update(EncoderSample {
            left_count: u32::MAX - 2,
            right_count: 2,
            sample_us: 1
        })
        .unwrap()
        .is_none()
    );
    let s = e
        .update(EncoderSample {
            left_count: 2,
            right_count: u32::MAX - 2,
            sample_us: 10001,
        })
        .unwrap()
        .unwrap();
    near(s.left_mps, 2.0 * s.right_mps);
    assert!(s.left_mps > 0.0);
    assert!(
        e.update(EncoderSample {
            left_count: 200_000,
            right_count: 0,
            sample_us: 10001
        })
        .is_err()
    );
    assert!(
        e.update(EncoderSample {
            left_count: 200_000,
            right_count: 0,
            sample_us: 20001
        })
        .is_err()
    );
    assert!(
        e.update(EncoderSample {
            left_count: 2,
            right_count: u32::MAX - 2,
            sample_us: 20001
        })
        .is_ok()
    );
}
#[test]
fn encoder_interval_and_ambiguous_window_rejected() {
    let mut c = synthetic_config();
    let mut e = EncoderEstimator::new(c.encoders, c.geometry.wheel_radius_m);
    e.update(EncoderSample {
        sample_us: 10,
        ..Default::default()
    })
    .unwrap();
    for time in [10, 9, 10 + c.encoders.maximum_sample_interval_us + 1] {
        assert!(
            e.update(EncoderSample {
                sample_us: time,
                ..Default::default()
            })
            .is_err()
        );
    }
    c.encoders.left_counts_per_revolution = 1e15;
    assert!(validate_config(&c).is_err());
}
#[test]
fn pid_antiwindup_derivative_and_overflow() {
    let mut p = WheelPid::new(
        PidConfig {
            kp: 1.0,
            ki: 1.0,
            kd: 0.0,
            maximum_integral: 10.0,
            verified: false,
        },
        0.5,
    );
    for _ in 0..1000 {
        near(
            p.update(
                WheelSpeeds {
                    left_mps: 10.0,
                    right_mps: 10.0,
                },
                WheelSpeeds::default(),
                0.01,
            )
            .unwrap()
            .left,
            0.5,
        );
    }
    near(
        p.update(WheelSpeeds::default(), WheelSpeeds::default(), 0.01)
            .unwrap()
            .left,
        0.0,
    );
    let mut p = WheelPid::new(
        PidConfig {
            kp: 0.0,
            ki: 0.0,
            kd: 1.0,
            maximum_integral: 1.0,
            verified: false,
        },
        1.0,
    );
    p.update(WheelSpeeds::default(), WheelSpeeds::default(), 0.01)
        .unwrap();
    near(
        p.update(
            WheelSpeeds {
                left_mps: 10.0,
                right_mps: 10.0,
            },
            WheelSpeeds::default(),
            0.01,
        )
        .unwrap()
        .left,
        0.0,
    );
    assert!(
        p.update(WheelSpeeds::default(), WheelSpeeds::default(), 0.0)
            .is_err()
    );
    let mut p = WheelPid::new(
        PidConfig {
            kp: f64::MAX,
            ki: 0.0,
            kd: 0.0,
            maximum_integral: 1.0,
            verified: false,
        },
        1.0,
    );
    assert!(
        p.update(
            WheelSpeeds {
                left_mps: 2.0,
                right_mps: 2.0
            },
            WheelSpeeds::default(),
            0.01
        )
        .is_err()
    );
}
struct Fixture {
    c: Controller,
    config: Config,
    now: u64,
    sample: u64,
    seq: u64,
}
impl Fixture {
    fn new() -> Self {
        let config = synthetic_config();
        let mut f = Self {
            c: Controller::new(config.clone()),
            config,
            now: 1_000_000_000,
            sample: 9_000_000_000,
            seq: 0,
        };
        f.c.on_connect();
        assert!(f.c.reset());
        assert!(f.c.update_feedback(
            EncoderSample {
                sample_us: f.sample,
                ..Default::default()
            },
            f.now
        ));
        f.feedback();
        assert!(f.command(0.0, 0.0, true));
        assert!(f.c.arm(f.now));
        f
    }
    fn feedback(&mut self) {
        self.now += STEP;
        self.sample += STEP / 1000;
        assert!(self.c.update_feedback(
            EncoderSample {
                sample_us: self.sample,
                ..Default::default()
            },
            self.now
        ));
    }
    fn command(&mut self, speed: f64, steer: f64, deadman: bool) -> bool {
        self.seq += 1;
        self.c.submit_command(
            MotionCommand {
                speed_mps: speed,
                steering_rad: steer,
                issued_at_ns: self.now,
                sequence: self.seq,
                deadman,
            },
            self.now,
        )
    }
}
fn stopped(o: ActuatorOutput) {
    assert_eq!((o.left_motor, o.right_motor), (0.0, 0.0));
    assert_eq!(o.steering_pulse_us, None);
}
#[test]
fn startup_requires_reset_two_feedback_samples_neutral_and_explicit_arm() {
    let mut c = Controller::new(synthetic_config());
    stopped(c.tick(0));
    c.on_connect();
    assert!(!c.arm(0));
    assert!(!c.submit_command(
        MotionCommand {
            deadman: true,
            ..Default::default()
        },
        0
    ));
    assert!(c.reset());
    assert!(c.update_feedback(
        EncoderSample {
            sample_us: 1,
            ..Default::default()
        },
        0
    ));
    assert!(c.submit_command(
        MotionCommand {
            deadman: true,
            sequence: 1,
            ..Default::default()
        },
        0
    ));
    assert!(!c.arm(0));
    assert!(c.update_feedback(
        EncoderSample {
            sample_us: 10001,
            ..Default::default()
        },
        STEP
    ));
    assert!(c.arm(STEP));
    stopped(c.tick(STEP));
}
#[test]
fn control_slew_limits_reverse_and_no_servo_snap() {
    let mut f = Fixture::new();
    stopped(f.c.tick(f.now));
    f.feedback();
    assert!(f.command(0.8, 0.5, true));
    let o = f.c.tick(f.now);
    assert!(o.right_motor > o.left_motor && o.left_motor > 0.0);
    near(o.steering_pulse_us.unwrap(), 1507.2);
    near(
        (o.wheel_setpoints.left_mps + o.wheel_setpoints.right_mps) / 2.0,
        0.005,
    );
    for _ in 0..300 {
        f.feedback();
        assert!(f.command(0.8, 0.5, true));
        let o = f.c.tick(f.now);
        assert_eq!(o.state, ControllerState::Armed);
        assert!(o.right_motor <= 0.6);
        assert!(o.wheel_setpoints.right_mps <= 1.0);
    }
    assert!(f.command(0.8, 0.5, false));
    stopped(f.c.tick(f.now));
    assert!(f.command(0.8, 0.5, true));
    assert!(!f.c.arm(f.now));
    assert!(f.command(0.0, 0.3, true));
    assert!(!f.c.arm(f.now));
    assert!(f.command(0.0, 0.0, true));
    assert!(f.c.arm(f.now));
    let mut reverse = Fixture::new();
    reverse.feedback();
    assert!(reverse.command(-0.4, 0.2, true));
    let o = reverse.c.tick(reverse.now);
    assert!(o.right_motor < o.left_motor && o.left_motor < 0.0);
}
#[test]
fn stale_command_repeated_sequence_and_relabelled_timestamp_fault() {
    for mode in 0..3 {
        let mut f = Fixture::new();
        let origin = f.now;
        let seq = f.seq;
        while f.now - origin < f.config.timing.command_timeout_ns {
            f.feedback();
            if mode > 0 {
                let ok = f.c.submit_command(
                    MotionCommand {
                        deadman: true,
                        issued_at_ns: if mode == 1 { f.now } else { origin },
                        sequence: if mode == 1 { seq } else { f.seq + 1 },
                        ..Default::default()
                    },
                    f.now,
                );
                if mode == 1 {
                    assert!(!ok);
                } else {
                    f.seq += 1;
                }
            }
            f.c.tick(f.now);
        }
        assert_eq!(f.c.fault(), Fault::CommandTimeout);
        f.c.disarm();
        assert_eq!(f.c.state(), ControllerState::Faulted);
        assert!(!f.c.arm(f.now));
    }
}
#[test]
fn fresh_commands_do_not_mask_feedback_loss() {
    let mut f = Fixture::new();
    let origin = f.now;
    while f.now - origin < f.config.timing.feedback_timeout_ns {
        f.now += STEP;
        assert!(f.command(0.2, 0.0, true));
        f.c.tick(f.now);
    }
    assert_eq!(f.c.fault(), Fault::FeedbackTimeout);
    stopped(f.c.tick(f.now));
}
#[test]
fn clock_and_control_deadline_faults() {
    let mut f = Fixture::new();
    f.now += f.config.timing.maximum_tick_interval_ns + 1;
    stopped(f.c.tick(f.now));
    assert_eq!(f.c.fault(), Fault::ControlDeadline);
    assert!(f.c.reset());
    assert!(f.c.update_feedback(
        EncoderSample {
            sample_us: 1,
            ..Default::default()
        },
        f.now
    ));
    assert!(!f.c.update_feedback(
        EncoderSample {
            sample_us: 2,
            ..Default::default()
        },
        f.now - 1
    ));
    assert_eq!(f.c.fault(), Fault::ClockRegression);
}
#[test]
fn invalid_commands_feedback_and_reconnect_cannot_rearm() {
    for mode in 0..4 {
        let mut f = Fixture::new();
        let ok = match mode {
            0 => f.command(f64::NAN, 0.0, true),
            1 => f.command(0.81, 0.0, true),
            2 => f.command(0.0, 0.51, true),
            _ => f.c.submit_command(
                MotionCommand {
                    deadman: true,
                    issued_at_ns: f.now + 1,
                    sequence: 2,
                    ..Default::default()
                },
                f.now,
            ),
        };
        assert!(!ok);
        assert_eq!(f.c.fault(), Fault::InvalidCommand);
        stopped(f.c.tick(f.now));
    }
    let mut f = Fixture::new();
    assert!(!f.c.update_feedback(
        EncoderSample {
            sample_us: f.sample,
            ..Default::default()
        },
        f.now
    ));
    assert_eq!(f.c.fault(), Fault::InvalidFeedback);
    f.c.on_disconnect();
    f.c.on_connect();
    assert!(!f.c.arm(f.now));
    assert!(!f.command(0.0, 0.0, true));
    assert!(f.c.reset());
    assert!(!f.c.arm(f.now));
}
fn hardware_json() -> Value {
    let mut c = synthetic_config();
    c.kind = ConfigurationKind::Hardware;
    c.geometry.verified = true;
    c.encoders.verified = true;
    c.steering.verified = true;
    c.wheel_pid.verified = true;
    c.limits.verified = true;
    c.hardware = HardwareVerification {
        wiring: true,
        power: true,
        motor_controller: true,
        independent_stop: true,
    };
    let mut j = serde_json::to_value(c).unwrap();
    j["schema_version"] = json!(1);
    j["gamepad"] = json!({"speed_axis":1,"steering_axis":3,"deadman_button":313,"arm_button":304,"reset_button":305,"invert_speed":true,"invert_steering":false,"verified":true,"deadzone":0.12});
    for name in [
        "geometry",
        "encoders",
        "steering",
        "wheel_pid",
        "limits",
        "hardware_verification",
        "gamepad",
    ] {
        j[name]["source"] = json!("test fixture, not physical verification");
    }
    j
}
#[test]
fn strict_config_accepts_complete_fixture_and_rejects_missing_sources() {
    let mut j = hardware_json();
    assert!(parse_hardware_config(&j.to_string()).is_ok());
    for section in [
        "geometry",
        "encoders",
        "steering",
        "wheel_pid",
        "limits",
        "hardware_verification",
        "gamepad",
    ] {
        let mut bad = j.clone();
        bad[section]["source"] = json!(" \n ");
        assert!(parse_hardware_config(&bad.to_string()).is_err());
    }
    j["kind"] = json!("synthetic");
    assert!(parse_hardware_config(&j.to_string()).is_err());
}
#[test]
fn strict_config_integer_types_bounds_and_wrong_booleans() {
    let base = hardware_json();
    for key in [
        "command_timeout_ns",
        "feedback_timeout_ns",
        "maximum_tick_interval_ns",
    ] {
        for value in [
            json!(-1),
            json!(1.5),
            json!(true),
            json!(0),
            json!(1_000_000_001u64),
            json!(u64::MAX),
        ] {
            let mut j = base.clone();
            j["timing"][key] = value;
            assert!(parse_hardware_config(&j.to_string()).is_err(), "{j}");
        }
    }
    for value in [json!(0), json!(2), json!(1.0), json!(true)] {
        let mut j = base.clone();
        j["schema_version"] = value;
        assert!(parse_hardware_config(&j.to_string()).is_err());
    }
    let mut j = base.clone();
    j["geometry"]["verified"] = json!(1);
    assert!(parse_hardware_config(&j.to_string()).is_err());
    let mut j = base.clone();
    j["encoders"]["left_sign"] = json!(0);
    assert!(parse_hardware_config(&j.to_string()).is_err());
    let mut j = base.clone();
    j["gamepad"]["arm_button"] = json!(313);
    assert!(parse_hardware_config(&j.to_string()).is_err());
    let mut j = base;
    j["timing"]["feedback_timeout_ns"] = json!(40_000_000);
    assert!(parse_hardware_config(&j.to_string()).is_err());
}

#[test]
fn queued_feedback_keeps_source_receive_age_without_false_clock_regression() {
    let mut f = Fixture::new();
    let received = f.now + STEP;
    let ingested = received + 20_000_000;
    // Another local operation after receipt must not make valid queued feedback a clock regression.
    f.c.tick(received + 10_000_000);
    assert!(f.c.update_feedback_at(
        EncoderSample {
            sample_us: f.sample + STEP / 1000,
            ..Default::default()
        },
        received,
        ingested
    ));
    let expiry = received + f.config.timing.feedback_timeout_ns;
    let mut now = ingested;
    while now < expiry {
        now = (now + STEP).min(expiry);
        f.seq += 1;
        assert!(f.c.submit_command(
            MotionCommand {
                sequence: f.seq,
                issued_at_ns: now,
                deadman: true,
                ..Default::default()
            },
            now
        ));
        f.c.tick(now);
    }
    assert_eq!(f.c.fault(), Fault::FeedbackTimeout);
}

#[test]
fn future_or_already_expired_feedback_is_rejected_at_ingestion() {
    for future in [false, true] {
        let mut f = Fixture::new();
        let now = f.now + STEP;
        let received = if future {
            now + 1
        } else {
            now - f.config.timing.feedback_timeout_ns
        };
        assert!(!f.c.update_feedback_at(
            EncoderSample {
                sample_us: f.sample + STEP / 1000,
                ..Default::default()
            },
            received,
            now
        ));
        assert!(matches!(
            f.c.fault(),
            Fault::InvalidFeedback | Fault::FeedbackTimeout
        ));
        stopped(f.c.tick(now));
    }
}
