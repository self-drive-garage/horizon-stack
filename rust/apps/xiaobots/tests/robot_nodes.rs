//! Exercise the registered graph components through the actual serial protocol
//! simulator. No device files or physical robot are opened by these tests.
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};
use xiaobots::{contracts::*, deployment::*, registry, robot::*};
use xiaobots_data::ActionStage;
use xiaobots_jetcar::{control::ControllerState, protocol::State};
use xiaobots_runtime::*;

const MS: u64 = 1_000_000;
fn topic(name: &str, message_type: MessageType) -> TopicConfig {
    TopicConfig {
        name: name.into(),
        message_type,
        delivery: DeliveryPolicy::Latest,
    }
}
fn node(
    name: &str,
    kind: &str,
    ports: &[(&str, &str)],
    outputs: &[(&str, &str)],
    period: u64,
) -> ComponentConfig {
    ComponentConfig {
        name: name.into(),
        component: kind.into(),
        group: name.into(),
        inputs: ports
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        outputs: outputs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        trigger: Trigger::Periodic { period_ns: period },
        dependencies: vec![],
        input_selection: InputSelection::Latest,
        timing: Timing {
            execution_budget_ns: 20 * MS,
            deadline_ns: 50 * MS,
            max_input_age_ns: 100 * MS,
            overrun: OverrunPolicy::Discard,
        },
        parameters: json!({}),
    }
}
fn deployment(manual: bool) -> Deployment {
    let policy = if manual {
        node(
            "policy",
            "teleop.jetcar_manual",
            &[("operator", "/operator"), ("authority", "/authority")],
            &[("candidate", "/candidate")],
            2 * MS,
        )
    } else {
        node(
            "policy",
            "control.ackermann",
            &[
                ("operator", "/operator"),
                ("authority", "/authority"),
                ("feedback", "/feedback"),
            ],
            &[("control", "/control")],
            10 * MS,
        )
    };
    let mut gateway = node(
        "gateway",
        if manual {
            "gateway.jetcar_manual"
        } else {
            "gateway.jetcar_calibrated"
        },
        &[
            ("operator", "/operator"),
            if manual {
                ("candidate", "/candidate")
            } else {
                ("control", "/control")
            },
        ],
        &[
            ("feedback", "/feedback"),
            ("authority", "/authority"),
            ("selected", "/selected"),
        ],
        2 * MS,
    );
    gateway.parameters = json!({"transport":"simulated","selected_source":"policy"});
    Deployment {
        schema_version: 1,
        name: "test".into(),
        robot: "jetcar".into(),
        mode: ExecutionMode::Simulation,
        actuation_enabled: false,
        groups: vec![
            GroupSpec::new("policy", 1, 8),
            GroupSpec::new("gateway", 1, 8),
        ],
        topics: vec![
            topic("/operator", MessageType::Operator),
            topic("/candidate", MessageType::Candidate),
            topic("/control", MessageType::JetcarControl),
            topic("/feedback", MessageType::JetcarFeedback),
            topic("/authority", MessageType::Authority),
            topic("/selected", MessageType::Selected),
        ],
        components: vec![policy, gateway],
        metadata: BTreeMap::new(),
    }
}
struct Harness {
    runtime: Runtime,
    clock: Arc<ManualClock>,
    operator: Topic<OperatorState>,
    selected: Subscriber<SelectedAction>,
    feedback: Topic<FeedbackMessage>,
    control: Topic<ControlMessage>,
    sequence: u64,
}
impl Harness {
    fn new(manual: bool) -> Self {
        let d = deployment(manual);
        Self::from_deployment(d)
    }
    fn from_deployment(d: Deployment) -> Self {
        let clock = Arc::new(ManualClock::new(1_000 * MS));
        let runtime = registry::build(&d, clock.clone()).unwrap();
        let bus = runtime.bus();
        Self {
            operator: registry::topic(bus, &d, "/operator").unwrap(),
            selected: registry::topic::<SelectedAction>(bus, &d, "/selected")
                .unwrap()
                .subscribe_observer(10_000)
                .unwrap(),
            feedback: registry::topic(bus, &d, "/feedback").unwrap(),
            control: registry::topic(bus, &d, "/control").unwrap(),
            runtime,
            clock,
            sequence: 0,
        }
    }
    fn tick(&mut self, operator: Option<OperatorState>) {
        self.sequence += 1;
        if let Some(o) = operator {
            let now = self.clock.now_ns();
            let mut stamp = Stamp::new(now, self.sequence);
            stamp.expires_at_ns = now + 100 * MS;
            self.operator.publish("fixture", stamp, o).unwrap();
        }
        let start = Instant::now();
        loop {
            self.runtime.step().unwrap();
            if self.runtime.metrics().values().all(|m| !m.running) {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(2),
                "callback failed to finish: {:?}",
                self.runtime.metrics()
            );
            std::thread::yield_now();
        }
        self.clock.advance(2 * MS).unwrap();
    }
    fn run(&mut self, ms: u64, o: OperatorState) {
        for _ in 0..ms / 2 {
            self.tick(Some(o.clone()));
        }
    }
    fn selections(&mut self) -> Vec<SelectedAction> {
        let mut v = vec![];
        while let Some(m) = self.selected.try_recv().unwrap() {
            v.push((*m.value).clone());
        }
        v
    }
    fn feedback(&self) -> FeedbackMessage {
        (*self.feedback.latest().unwrap().unwrap().value).clone()
    }
    fn shutdown(&mut self) {
        assert!(self.runtime.shutdown(Duration::from_millis(500)).completed);
        let final_feedback = self.feedback.latest().unwrap().unwrap();
        assert_eq!(final_feedback.id.source, "gateway:lifecycle");
        assert!(
            final_feedback.value.stop_acknowledged,
            "{:?}",
            final_feedback.value
        );
        assert_eq!(
            final_feedback.value.feedback.unwrap().state,
            State::Disarmed
        );
    }
}
fn op(arm_sequence: u64, deadman: bool, moving: bool) -> OperatorState {
    OperatorState {
        healthy: true,
        fresh: true,
        neutral: !moving,
        deadman,
        arm: deadman,
        arm_sequence,
        speed_mps: if moving { 0.15 } else { 0.0 },
        steering_rad: if moving { 0.2 } else { 0.0 },
        throttle: if moving { 0.2 } else { 0.0 },
        steering: if moving { 0.25 } else { 0.0 },
        ..Default::default()
    }
}

#[test]
fn manual_graph_arms_drives_and_release_preempts_before_new_output() {
    let mut h = Harness::new(true);
    h.run(100, op(0, false, false));
    h.run(100, op(1, true, false));
    h.run(250, op(1, true, true));
    assert_eq!(h.feedback().feedback.unwrap().state, State::Armed);
    let chosen = h.selections();
    assert!(
        chosen.iter().any(|s| matches!(
            s.candidate.action,
            GroundAction::RawActuators {
                left_permille: 150,
                right_permille: 150,
                servo_us: 1750
            }
        )),
        "{chosen:?}"
    );
    let mut release = op(2, true, false);
    release.release_generation = 1;
    // A release+repress collapsed into a single Latest sample still disarms.
    h.run(100, release.clone());
    assert_eq!(h.feedback().feedback.unwrap().state, State::Disarmed);
    assert!(h.selections().is_empty());
    h.run(200, release);
    assert_eq!(h.feedback().feedback.unwrap().state, State::Disarmed);
    let mut released = op(2, false, false);
    released.release_generation = 1;
    h.run(80, released);
    let mut pressed = op(3, true, false);
    pressed.release_generation = 1;
    h.run(100, pressed);
    assert_eq!(h.feedback().feedback.unwrap().state, State::Armed);
    h.shutdown();
}

#[test]
fn manual_graph_stale_source_disarms_without_blocking_on_missing_input() {
    let mut h = Harness::new(true);
    h.run(100, op(0, false, false));
    h.run(100, op(1, true, false));
    h.run(200, op(1, true, true));
    assert_eq!(h.feedback().feedback.unwrap().state, State::Armed);
    h.selections();
    for _ in 0..120 {
        h.tick(None);
    }
    let f = h.feedback();
    assert_eq!(f.feedback.unwrap().state, State::Disarmed);
    assert!(f.fault.is_some());
    // Refreshed healthy samples cannot reset a terminal stale-input stop.
    h.run(150, op(2, true, false));
    assert_eq!(h.feedback().feedback.unwrap().state, State::Disarmed);
    h.shutdown();
}

#[test]
fn calibrated_graph_consumes_encoder_feedback_and_generates_distinct_wheel_demands() {
    let mut h = Harness::new(false);
    h.run(150, op(0, false, false));
    h.run(100, op(1, true, false));
    h.run(500, op(1, true, true));
    let control = h.control.latest().unwrap().unwrap();
    assert_eq!(
        control.value.state,
        ControllerState::Armed,
        "{:?}",
        control.value
    );
    assert!(control.value.measured_speeds.is_some());
    assert_eq!(h.feedback().feedback.unwrap().state, State::Armed);
    let selections = h.selections();
    assert!(selections.iter().any(|s|matches!(s.candidate.action,GroundAction::RawActuators{left_permille,right_permille,..}if left_permille!=right_permille && right_permille!=0)),"{selections:?}");
    let mut release = op(1, false, false);
    release.release_generation = 1;
    h.run(100, release);
    assert_eq!(h.feedback().feedback.unwrap().state, State::Disarmed);
    h.shutdown();
}

#[test]
fn calibrated_graph_requires_new_arm_after_operator_stale() {
    let mut h = Harness::new(false);
    h.run(150, op(0, false, false));
    h.run(100, op(1, true, false));
    h.run(100, op(1, true, true));
    assert_eq!(h.feedback().feedback.unwrap().state, State::Armed);
    for _ in 0..100 {
        h.tick(None);
    }
    assert_eq!(h.feedback().feedback.unwrap().state, State::Disarmed);
    h.run(100, op(1, true, false));
    assert_eq!(h.feedback().feedback.unwrap().state, State::Disarmed);
    h.shutdown();
}

#[test]
fn device_capabilities_and_watchdog_schedule_validated_without_opening_devices() {
    let mut d = deployment(true);
    d.mode = ExecutionMode::Replay;
    assert!(registry::build(&d, Arc::new(ManualClock::new(0))).is_err());
    d.mode = ExecutionMode::Live;
    d.components[1].parameters =
        json!({"transport":"serial","serial_device":"/never/open/this","selected_source":"policy"});
    assert!(registry::build(&d, Arc::new(ManualClock::new(0))).is_err());
    d.actuation_enabled = true;
    // A live gateway cannot accept a replay/fixture operator producer.
    assert!(registry::build(&d, Arc::new(ManualClock::new(0))).is_err());
    let mut d = deployment(true);
    d.components[1].trigger = Trigger::OnInputs;
    assert!(registry::build(&d, Arc::new(ManualClock::new(0))).is_err());
}

#[test]
fn missing_initial_operator_waits_disarmed_and_can_later_arm() {
    let mut h = Harness::new(true);
    for _ in 0..25 {
        h.tick(None);
    }
    assert_eq!(h.feedback().feedback.unwrap().state, State::Disarmed);
    assert!(h.feedback().fault.is_none());
    h.run(100, op(0, false, false));
    h.run(100, op(1, true, false));
    assert_eq!(h.feedback().feedback.unwrap().state, State::Armed);
    h.shutdown();
}

#[test]
fn manual_gateway_rejects_shadow_wrong_source_generation_and_invalid_integer_range() {
    for invalid in 0..4 {
        let mut d = deployment(true);
        d.components.retain(|c| c.name == "gateway");
        let mut h = Harness::from_deployment(d);
        let topic = h
            .runtime
            .bus()
            .topic::<Candidate>("/candidate", DeliveryPolicy::Latest)
            .unwrap();
        for tick in 0..130 {
            let now = h.clock.now_ns();
            let reject = tick >= 100;
            let c = Candidate {
                source: if reject && invalid == 0 {
                    "wrong".into()
                } else {
                    "policy".into()
                },
                observation_id: h.sequence + 1,
                origin_ns: now,
                valid_until_ns: now + 100 * MS,
                authority_generation: if reject && invalid == 1 { 999 } else { 1 },
                sequence: h.sequence + 1,
                shadow: reject && invalid == 2,
                model_revision: None,
                action: GroundAction::RawActuators {
                    left_permille: if reject && invalid == 3 { i16::MIN } else { 0 },
                    right_permille: 0,
                    servo_us: 1500,
                },
            };
            topic
                .publish("fixture", Stamp::new(now, h.sequence + 1), c)
                .unwrap();
            h.tick(Some(if tick < 40 {
                op(0, false, false)
            } else {
                op(1, true, false)
            }));
            if tick == 99 {
                assert_eq!(h.feedback().feedback.unwrap().state, State::Armed);
            }
        }
        assert_eq!(h.feedback().feedback.unwrap().state, State::Disarmed);
        assert!(h.feedback().fault.is_some());
        h.shutdown();
    }
}

#[test]
fn disabled_live_graph_can_be_inspected_without_opening_devices() {
    let mut d = deployment(true);
    d.mode = ExecutionMode::Live;
    d.components[1].parameters = json!({"transport":"serial","serial_device":"/not/a/real/serial","selected_source":"policy"});
    let mut source = node(
        "operator",
        "source.dualsense",
        &[],
        &[("operator", "/operator")],
        10 * MS,
    );
    source.parameters = json!({"controller_mac":"aa:bb:cc:dd:ee:ff","gamepad_device":"/not/a/gamepad","sensors_device":"/not/a/sensor"});
    d.components.push(source);
    d.groups.push(GroupSpec::new("operator", 1, 8));
    let mut runtime = registry::build(&d, Arc::new(ManualClock::new(0))).unwrap();
    assert!(runtime.shutdown(Duration::from_millis(100)).completed);
}

#[test]
fn both_gateways_record_distinct_selection_write_and_acknowledgement_evidence() {
    for manual in [true, false] {
        let mut h = Harness::new(manual);
        h.run(150, op(0, false, false));
        h.run(100, op(1, true, false));
        h.run(300, op(1, true, true));
        let mut commands = BTreeMap::<String, Vec<SelectedAction>>::new();
        for event in h.selections() {
            commands
                .entry(event.command_id.clone().expect("wire command identity"))
                .or_default()
                .push(event);
        }
        assert!(!commands.is_empty());
        let mut acknowledged = 0;
        for events in commands.values() {
            assert_eq!(events[0].stage, ActionStage::Selected);
            assert_eq!(events[0].decision_ns, events[0].evidence_ns);
            for event in events {
                assert_eq!(event.decision_ns, events[0].decision_ns);
                assert_eq!(event.candidate.sequence, events[0].candidate.sequence);
                assert_eq!(event.candidate_message_id, events[0].candidate_message_id);
                assert_eq!(
                    event.candidate_message_id.as_ref().unwrap().source,
                    "policy"
                );
                assert!(event.evidence_ns >= event.decision_ns);
            }
            if events.last().unwrap().stage == ActionStage::Acknowledged {
                acknowledged += 1;
                assert_eq!(events.len(), 3);
                assert_eq!(events[1].stage, ActionStage::Transmitted);
                assert!(events[2].evidence_ns >= events[1].evidence_ns);
            }
        }
        assert!(acknowledged > 2);
        h.shutdown();
    }
}

#[test]
fn device_source_publishes_open_failure_diagnostic_instead_of_hiding_it() {
    let mut d = deployment(true);
    d.mode = ExecutionMode::Live;
    d.components.clear();
    d.groups = vec![GroupSpec::new("operator", 1, 8)];
    let mut source = node(
        "operator",
        "source.dualsense",
        &[],
        &[("operator", "/operator")],
        10 * MS,
    );
    source.parameters = json!({"controller_mac":"aa:bb:cc:dd:ee:ff","gamepad_device":"/not/a/gamepad","sensors_device":"/not/a/sensor"});
    d.components.push(source);
    let mut runtime = registry::build(&d, Arc::new(ManualClock::new(1_000 * MS))).unwrap();
    let operator = registry::topic::<OperatorState>(runtime.bus(), &d, "/operator").unwrap();
    let started = Instant::now();
    loop {
        runtime.step().unwrap();
        if runtime.metrics()["operator"].completed > 0 {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(2));
        std::thread::yield_now();
    }
    let message = operator.latest().unwrap().unwrap();
    assert!(!message.value.healthy && !message.value.fresh);
    assert!(
        message
            .value
            .error
            .as_deref()
            .is_some_and(|s| !s.is_empty())
    );
    assert!(runtime.shutdown(Duration::from_millis(100)).completed);
}
