mod common;
use common::*;
use xiaobots_jetcar::{manual::*, protocol::Kind};
struct Fixture {
    t: Transport,
    c: ManualControl,
    input: ManualInput,
    now: u64,
}
impl Fixture {
    fn new() -> Self {
        Self {
            t: Transport::default(),
            c: ManualControl::new(10),
            input: ManualInput {
                fresh: true,
                neutral: true,
                ..Default::default()
            },
            now: 1000 * MS,
        }
    }
    fn tick(&mut self, n: usize, interrupt: bool) {
        for _ in 0..n {
            self.t.advance(self.now);
            self.c.step(&mut self.t, self.now, self.input, interrupt);
            self.now += 2 * MS;
            self.input.rising = false;
        }
    }
    fn start(&mut self) {
        self.tick(20, false);
        self.input.r2 = true;
        self.input.rising = true;
        self.tick(20, false);
        assert_eq!(self.c.phase(), Phase::Driving);
    }
}
#[test]
fn complete_mac_only_and_case_normalization() {
    assert_eq!(
        normalize_controller_mac("AA:BB:CC:DD:EE:FF").as_deref(),
        Some("aa:bb:cc:dd:ee:ff")
    );
    for s in [
        "",
        "AA:BB:CC:DD:EE",
        "AA-BB-CC-DD-EE-FF",
        "GG:BB:CC:DD:EE:FF",
        "AA:BB:CC:DD:EE:FF\n",
    ] {
        assert!(normalize_controller_mac(s).is_none());
    }
}
#[test]
fn no_motion_without_r2_or_held_at_startup() {
    for held in [false, true] {
        let mut f = Fixture::new();
        f.input.r2 = held;
        f.tick(100, false);
        assert_eq!(f.t.hardware.applies, 0);
        assert_eq!(f.c.phase(), Phase::Waiting);
    }
    let mut f = Fixture::new();
    f.input.neutral = false;
    f.input.throttle = 1.0;
    f.tick(100, false);
    f.input.r2 = true;
    f.input.rising = true;
    f.tick(100, false);
    f.input.neutral = true;
    f.input.throttle = 0.0;
    f.tick(100, false);
    assert!(
        f.t.commands
            .iter()
            .all(|c| !matches!(c.kind, Kind::Arm | Kind::Actuate))
    );
}
#[test]
fn sustained_25hz_bounded_demands_and_clamping() {
    let mut f = Fixture::new();
    f.start();
    f.input.neutral = false;
    f.input.throttle = 3.0;
    f.input.steering = -2.0;
    f.tick(800, false);
    assert_eq!(f.c.phase(), Phase::Driving);
    assert_eq!(
        (f.t.hardware.left, f.t.hardware.right, f.t.hardware.servo),
        (750, 750, 500)
    );
    f.input.throttle = -3.0;
    f.input.steering = 2.0;
    f.tick(30, false);
    assert_eq!(
        (f.t.hardware.left, f.t.hardware.right, f.t.hardware.servo),
        (-750, -750, 2500)
    );
    let times: Vec<_> =
        f.t.commands
            .iter()
            .zip(&f.t.times)
            .filter(|(c, _)| c.kind == Kind::Actuate)
            .map(|(_, t)| *t)
            .collect();
    assert!(times.windows(2).all(|w| w[1] - w[0] >= 40 * MS));
}
#[test]
fn variable_callback_cadence_refreshes_challenge_without_increasing_output_rate() {
    let mut f = Fixture::new();
    f.start();
    f.input.neutral = false;
    f.input.throttle = 0.2;
    let start = f.now;
    // Observed wall-clock gateway intervals, with phase drift relative to 40 ms.
    // The old code fails even though no callback interval reaches 3 ms.
    for index in 0..1500 {
        f.t.advance(f.now);
        f.c.step(&mut f.t, f.now, f.input, false);
        assert_eq!(f.c.phase(), Phase::Driving, "{}", f.c.reason());
        f.now += [2_645_000, 2_359_000, 2_667_000, 2_710_000][index % 4];
    }
    let driving_commands: Vec<_> =
        f.t.commands
            .iter()
            .zip(&f.t.times)
            .filter(|(_, t)| **t >= start)
            .collect();
    assert!(
        driving_commands
            .iter()
            .filter(|(c, _)| c.kind == Kind::Poll)
            .count()
            > 50
    );
    let outputs: Vec<_> = driving_commands
        .iter()
        .filter(|(c, _)| c.kind == Kind::Actuate)
        .map(|(_, t)| **t)
        .collect();
    assert!(outputs.len() > 80);
    assert!(outputs.windows(2).all(|w| w[1] - w[0] >= 40 * MS));
    assert_eq!((f.t.hardware.left, f.t.hardware.right), (150, 150));
}
#[test]
fn challenge_refresh_does_not_relax_the_forty_ms_freshness_guard() {
    let mut f = Fixture::new();
    f.start();
    f.input.throttle = 0.2;
    // Stop immediately after an ACTUATE ACK, with no other frame queued.
    while f
        .c
        .last_acknowledged_command()
        .is_none_or(|c| c.kind != Kind::Actuate)
        || f.c.pending_command().is_some()
    {
        f.tick(1, false);
    }
    f.now += 41 * MS;
    f.tick(1, false);
    assert!(f.c.failed() && f.c.stop_acknowledged());
    assert!(f.c.reason().contains("challenge deadline"));
    assert_eq!(f.t.hardware.left, 0);
}
#[test]
fn release_cancels_queued_actuate_retains_servo_and_requires_new_neutral_press() {
    let mut f = Fixture::new();
    f.start();
    f.input.neutral = false;
    f.input.throttle = 1.0;
    f.input.steering = 1.0;
    f.tick(25, false);
    let outputs = f.t.hardware.applies;
    while f.t.hardware.applies == outputs {
        f.tick(1, false);
    }
    f.tick(19, false);
    f.input.r2 = false;
    f.tick(1, false);
    assert_eq!(f.t.commands.last().unwrap().kind, Kind::Disarm);
    assert_eq!((f.t.hardware.left, f.t.hardware.servo), (0, 2500));
    assert_eq!(f.c.phase(), Phase::Waiting);
    f.input.r2 = true;
    f.input.rising = true;
    f.tick(40, false);
    assert_eq!(f.c.phase(), Phase::Waiting);
    f.input.neutral = true;
    f.input.throttle = 0.0;
    f.input.steering = 0.0;
    f.tick(40, false);
    assert_eq!(f.c.phase(), Phase::Waiting);
    f.input.r2 = false;
    f.tick(3, false);
    f.input.r2 = true;
    f.input.rising = true;
    f.tick(25, false);
    assert_eq!(f.c.phase(), Phase::Driving);
}
#[test]
fn release_preempts_arm_before_transmission() {
    let mut f = Fixture::new();
    f.tick(20, false);
    f.input.r2 = true;
    f.input.rising = true;
    f.tick(1, false);
    assert_eq!(f.c.phase(), Phase::Arming);
    f.input.r2 = false;
    f.tick(3, false);
    assert!(f.t.commands.iter().all(|c| c.kind != Kind::Arm));
    assert_eq!(f.c.phase(), Phase::Waiting);
}
#[test]
fn stale_failed_input_signal_and_nan_are_fatal() {
    for mode in 0..4 {
        let mut f = Fixture::new();
        f.start();
        f.input.throttle = 1.0;
        f.tick(25, false);
        match mode {
            0 => f.input.fresh = false,
            1 => f.input.healthy = false,
            3 => f.input.throttle = f64::NAN,
            _ => {}
        }
        f.tick(5, mode == 2);
        assert!(f.c.done());
        assert!(f.c.failed());
        assert!(f.c.stop_acknowledged());
        assert_eq!(f.t.hardware.left, 0);
        f.input = ManualInput {
            fresh: true,
            neutral: true,
            r2: true,
            rising: true,
            ..Default::default()
        };
        f.tick(100, false);
        assert!(f.c.done());
    }
}
#[test]
fn transient_input_error_during_release_remains_fatal() {
    let mut f = Fixture::new();
    f.start();
    f.input.throttle = 1.0;
    f.tick(25, false);
    f.t.hold_reads = true;
    f.input.r2 = false;
    f.tick(1, false);
    assert_eq!(f.c.phase(), Phase::Stopping);
    f.input.healthy = false;
    f.tick(1, false);
    f.input.healthy = true;
    f.t.hold_reads = false;
    f.tick(1, false);
    assert!(f.c.done() && f.c.failed() && f.c.stop_acknowledged());
}
#[test]
fn serial_failure_uses_new_session_stop_only_hello() {
    let mut f = Fixture::new();
    f.start();
    f.input.throttle = 1.0;
    f.tick(25, false);
    f.t.fail_next_write = true;
    f.tick(50, false);
    assert!(f.c.done() && f.c.failed() && f.c.stop_acknowledged());
    let last = f.t.commands.last().unwrap();
    assert_eq!((last.kind, last.session), (Kind::Hello, 11));
    assert_eq!(f.t.hardware.left, 0);
}
#[test]
fn silence_has_bounded_drain_and_mcu_watchdog() {
    let mut f = Fixture::new();
    f.start();
    f.input.throttle = 1.0;
    f.tick(25, false);
    f.t.silent = true;
    f.tick(200, false);
    assert!(f.c.done() && f.c.failed() && !f.c.stop_acknowledged());
    assert_eq!(f.t.hardware.left, 0);
}
#[test]
fn host_clock_regression_fails_closed() {
    let mut f = Fixture::new();
    f.start();
    f.now -= 4 * MS;
    f.tick(5, false);
    assert!(f.c.failed());
    assert_eq!(f.t.hardware.left, 0);
}
