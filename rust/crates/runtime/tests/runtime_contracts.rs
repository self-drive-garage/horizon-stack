use std::sync::{
    Arc, Barrier,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::thread;
use std::time::{Duration, Instant};
use xiaobots_runtime::*;

fn generous(spec: &mut NodeSpec) {
    spec.timing = Timing {
        execution_budget_ns: 1_000_000_000,
        deadline_ns: 2_000_000_000,
        max_input_age_ns: 10_000_000_000,
        overrun: OverrunPolicy::Discard,
    };
}
fn until(runtime: &mut Runtime, predicate: impl Fn(&Runtime) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        runtime.step().unwrap();
        if predicate(runtime) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "runtime did not reach expected state: {:?}",
            runtime.metrics()
        );
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn topics_reject_type_and_policy_mismatch() {
    let bus = Bus::new();
    bus.topic::<u32>("state", DeliveryPolicy::Latest).unwrap();
    assert!(matches!(
        bus.topic::<String>("state", DeliveryPolicy::Latest),
        Err(BusError::TypeMismatch(_))
    ));
    assert!(matches!(
        bus.topic::<u32>("state", DeliveryPolicy::Critical { capacity: 1 }),
        Err(BusError::PolicyMismatch(_))
    ));
    assert!(
        bus.topic::<u32>("bad", DeliveryPolicy::Critical { capacity: 0 })
            .is_err()
    );
}

#[test]
fn latest_fanout_is_zero_copy_and_bounded() {
    let topic = Bus::new()
        .topic::<Vec<u8>>("camera", DeliveryPolicy::Latest)
        .unwrap();
    let mut a = topic.subscribe().unwrap();
    let mut b = topic.subscribe().unwrap();
    topic
        .publish("camera", Stamp::new(10, 1), vec![1; 4096])
        .unwrap();
    topic
        .publish("camera", Stamp::new(11, 2), vec![2; 4096])
        .unwrap();
    let first = a.try_recv().unwrap().unwrap();
    let second = b.try_recv().unwrap().unwrap();
    assert!(Arc::ptr_eq(&first.value, &second.value));
    assert_eq!(first.stamp.observation_id, 2);
    assert_eq!(a.stats().unwrap().superseded, 1);
    assert!(a.try_recv().unwrap().is_none());
    assert_eq!(
        topic
            .subscribe()
            .unwrap()
            .try_recv()
            .unwrap()
            .unwrap()
            .stamp
            .observation_id,
        2
    );
}

#[test]
fn critical_overflow_rejects_entire_fanout_and_latches_loss() {
    let topic = Bus::new()
        .topic::<bool>("release", DeliveryPolicy::Critical { capacity: 1 })
        .unwrap();
    let mut a = topic.subscribe().unwrap();
    let mut b = topic.subscribe().unwrap();
    topic.publish("joy", Stamp::new(1, 1), false).unwrap();
    a.try_recv().unwrap();
    assert!(matches!(
        topic.publish("joy", Stamp::new(2, 2), true),
        Err(BusError::Overflow(_))
    ));
    assert!(
        a.try_recv().unwrap().is_none(),
        "partial fanout must not occur"
    );
    assert!(b.stats().unwrap().overflow_latched);
    assert!(!*b.try_recv().unwrap().unwrap().value);
    assert_eq!(topic.rejected_publications().unwrap(), 1);
    assert!(
        topic.subscribe().unwrap().try_recv().unwrap().is_none(),
        "event subscriber cannot replay old arm events"
    );
}

#[test]
fn lossy_history_preserves_order_and_reports_drops() {
    let topic = Bus::new()
        .topic::<u8>(
            "telemetry",
            DeliveryPolicy::Bounded {
                capacity: 2,
                overflow: OverflowPolicy::DropNewest,
            },
        )
        .unwrap();
    let mut subscriber = topic.subscribe().unwrap();
    for i in 0..3 {
        topic
            .publish("state", Stamp::new(i as u64, i as u64), i)
            .unwrap();
    }
    assert_eq!(*subscriber.try_recv().unwrap().unwrap().value, 0);
    assert_eq!(*subscriber.try_recv().unwrap().unwrap().value, 1);
    assert_eq!(subscriber.stats().unwrap().dropped, 1);
}

#[test]
fn graph_rejects_current_cycles_and_allows_explicit_delayed_feedback() {
    let mut a = NodeSpec::new("a", "control", Trigger::Periodic { period_ns: 10 });
    let mut b = NodeSpec::new("b", "control", Trigger::Periodic { period_ns: 10 });
    a.dependencies.push(Dependency::current("b"));
    b.dependencies.push(Dependency::current("a"));
    let mut graph = GraphSpec {
        name: "robot".into(),
        groups: vec![GroupSpec::new("control", 1, 2)],
        nodes: vec![a, b],
    };
    assert!(graph.validate(&Bus::new()).unwrap_err().0.contains("cycle"));
    graph.nodes[0].dependencies[0].delayed = true;
    assert_eq!(graph.validate(&Bus::new()).unwrap(), vec![0, 1]);
}

#[test]
fn graph_checks_ports_groups_and_trigger_names() {
    let bus = Bus::new();
    bus.topic::<u32>("state", DeliveryPolicy::Latest).unwrap();
    let mut node = NodeSpec::new(
        "a",
        "control",
        Trigger::OnInput {
            port: "input".into(),
        },
    );
    node.inputs.push(PortSpec::new::<String>("input", "state"));
    let graph = GraphSpec {
        name: "robot".into(),
        groups: vec![GroupSpec::new("control", 1, 1)],
        nodes: vec![node],
    };
    assert!(
        graph
            .validate(&bus)
            .unwrap_err()
            .0
            .contains("type mismatch")
    );
}

#[test]
fn actual_parallel_workers_resolve_dependency_join_and_preserve_lineage() {
    let bus = Bus::new();
    let clock = Arc::new(MonotonicClock::default());
    let source = bus.topic::<u32>("source", DeliveryPolicy::Latest).unwrap();
    let left = bus.topic::<u32>("left", DeliveryPolicy::Latest).unwrap();
    let right = bus.topic::<u32>("right", DeliveryPolicy::Latest).unwrap();
    let result = bus.topic::<u32>("result", DeliveryPolicy::Latest).unwrap();
    let mut subscriber = result.subscribe().unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let mut builder =
        RuntimeBuilder::new(bus, clock.clone()).group(GroupSpec::new("perception", 2, 4));
    for (name, output, delta) in [("left", left.clone(), 1), ("right", right.clone(), 2)] {
        let mut spec = NodeSpec::new(name, "perception", Trigger::OnInputs);
        generous(&mut spec);
        spec.inputs.push(PortSpec::new::<u32>("image", "source"));
        spec.outputs.push(PortSpec::new::<u32>("output", name));
        let barrier = barrier.clone();
        builder = builder.register(spec, move |ctx| {
            barrier.wait();
            Ok(vec![Publication::new(
                &output,
                *ctx.input::<u32>("image")? + delta,
                ctx.output_stamp(),
            )])
        });
    }
    let mut join = NodeSpec::new("join", "perception", Trigger::OnInputs);
    generous(&mut join);
    join.inputs = vec![
        PortSpec::new::<u32>("left", "left"),
        PortSpec::new::<u32>("right", "right"),
    ];
    join.outputs.push(PortSpec::new::<u32>("result", "result"));
    join.dependencies = vec![Dependency::current("left"), Dependency::current("right")];
    join.input_selection = InputSelection::SameObservation;
    let mut runtime = builder
        .register(join, move |ctx| {
            assert_eq!(ctx.input_ids().len(), 2);
            Ok(vec![Publication::new(
                &result,
                *ctx.input::<u32>("left")? + *ctx.input::<u32>("right")?,
                ctx.output_stamp(),
            )])
        })
        .build()
        .unwrap();
    source
        .publish("camera", Stamp::new(clock.now_ns(), 42), 10)
        .unwrap();
    until(&mut runtime, |r| r.metrics()["join"].completed == 1);
    let output = subscriber.try_recv().unwrap().unwrap();
    assert_eq!(*output.value, 23);
    assert_eq!(output.stamp.observation_id, 42);
    let records = runtime.take_records();
    assert_eq!(
        records
            .iter()
            .find(|r| r.component == "join")
            .unwrap()
            .input_ids
            .len(),
        2
    );
    assert!(runtime.shutdown(Duration::from_secs(1)).completed);
}

#[test]
fn coherent_join_waits_for_same_observation_instead_of_mixing_latest() {
    let bus = Bus::new();
    let clock = Arc::new(ManualClock::new(100));
    let policy = DeliveryPolicy::Bounded {
        capacity: 8,
        overflow: OverflowPolicy::DropNewest,
    };
    let a = bus.topic::<u32>("a", policy.clone()).unwrap();
    let b = bus.topic::<u32>("b", policy).unwrap();
    let observed = Arc::new(AtomicUsize::new(0));
    let check = observed.clone();
    let mut spec = NodeSpec::new("join", "worker", Trigger::OnInputs);
    generous(&mut spec);
    spec.inputs = vec![
        PortSpec::new::<u32>("a", "a"),
        PortSpec::new::<u32>("b", "b"),
    ];
    spec.input_selection = InputSelection::SameObservation;
    let mut runtime = RuntimeBuilder::new(bus, clock)
        .group(GroupSpec::new("worker", 1, 2))
        .register(spec, move |ctx| {
            assert_eq!(
                ctx.input_stamp("a").unwrap().observation_id,
                ctx.input_stamp("b").unwrap().observation_id
            );
            check.store(ctx.observation_id as usize, Ordering::SeqCst);
            Ok(vec![])
        })
        .build()
        .unwrap();
    a.publish("a", Stamp::new(10, 2), 2).unwrap();
    b.publish("b", Stamp::new(10, 1), 1).unwrap();
    assert_eq!(runtime.step().unwrap(), 0);
    b.publish("b", Stamp::new(10, 2), 2).unwrap();
    until(&mut runtime, |r| r.metrics()["join"].completed == 1);
    assert_eq!(observed.load(Ordering::SeqCst), 2);
    runtime.shutdown(Duration::from_secs(1));
}

#[test]
fn blocking_inference_does_not_stall_control_or_bounded_shutdown() {
    let bus = Bus::new();
    let release = Arc::new(AtomicBool::new(false));
    let worker_release = release.clone();
    let entered = Arc::new(AtomicBool::new(false));
    let worker_entered = entered.clone();
    let ticks = Arc::new(AtomicUsize::new(0));
    let worker_ticks = ticks.clone();
    let mut slow = NodeSpec::new(
        "inference",
        "gpu",
        Trigger::Periodic {
            period_ns: 1_000_000_000,
        },
    );
    generous(&mut slow);
    let mut fast = NodeSpec::new(
        "control",
        "control",
        Trigger::Periodic {
            period_ns: 1_000_000,
        },
    );
    generous(&mut fast);
    let mut runtime = RuntimeBuilder::new(bus, Arc::new(MonotonicClock::default()))
        .group(GroupSpec::new("gpu", 1, 1))
        .group(GroupSpec::new("control", 1, 1))
        .register(slow, move |_| {
            worker_entered.store(true, Ordering::SeqCst);
            while !worker_release.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(1));
            }
            Ok(vec![])
        })
        .register(fast, move |_| {
            worker_ticks.fetch_add(1, Ordering::SeqCst);
            Ok(vec![])
        })
        .build()
        .unwrap();
    until(&mut runtime, |_| {
        entered.load(Ordering::SeqCst) && ticks.load(Ordering::SeqCst) >= 5
    });
    let start = Instant::now();
    let report = runtime.shutdown(Duration::from_millis(10));
    assert!(start.elapsed() < Duration::from_millis(300));
    assert!(!report.completed);
    assert!(report.unfinished_components.contains(&"inference".into()));
    release.store(true, Ordering::SeqCst);
}

#[test]
fn execution_budget_discards_staged_outputs() {
    let bus = Bus::new();
    let clock = Arc::new(ManualClock::new(100));
    let work_clock = clock.clone();
    let output = bus.topic::<u32>("output", DeliveryPolicy::Latest).unwrap();
    let mut subscriber = output.subscribe().unwrap();
    let mut spec = NodeSpec::new("model", "inference", Trigger::Periodic { period_ns: 1000 });
    spec.timing = Timing {
        execution_budget_ns: 10,
        deadline_ns: 100,
        max_input_age_ns: 1000,
        overrun: OverrunPolicy::Discard,
    };
    spec.outputs.push(PortSpec::new::<u32>("out", "output"));
    let mut runtime = RuntimeBuilder::new(bus, clock)
        .group(GroupSpec::new("inference", 1, 1))
        .register(spec, move |ctx| {
            work_clock.advance(11).unwrap();
            Ok(vec![Publication::new(&output, 1, ctx.output_stamp())])
        })
        .build()
        .unwrap();
    until(&mut runtime, |r| r.metrics()["model"].completed == 1);
    assert!(subscriber.try_recv().unwrap().is_none());
    assert_eq!(runtime.metrics()["model"].budget_misses, 1);
    assert_eq!(runtime.metrics()["model"].discarded, 1);
    runtime.shutdown(Duration::from_secs(1));
}

#[test]
fn deadline_and_generation_cancellation_reject_late_results() {
    let bus = Bus::new();
    let clock = Arc::new(ManualClock::new(100));
    let work_clock = clock.clone();
    let output = bus.topic::<u32>("output", DeliveryPolicy::Latest).unwrap();
    let mut subscriber = output.subscribe().unwrap();
    let mut spec = NodeSpec::new("model", "inference", Trigger::Periodic { period_ns: 1000 });
    spec.timing = Timing {
        execution_budget_ns: 100,
        deadline_ns: 10,
        max_input_age_ns: 1000,
        overrun: OverrunPolicy::Fault,
    };
    spec.outputs.push(PortSpec::new::<u32>("out", "output"));
    let mut runtime = RuntimeBuilder::new(bus, clock)
        .group(GroupSpec::new("inference", 1, 1))
        .register(spec, move |ctx| {
            work_clock.advance(11).unwrap();
            Ok(vec![Publication::new(&output, 1, ctx.output_stamp())])
        })
        .build()
        .unwrap();
    until(&mut runtime, |r| r.metrics()["model"].completed == 1);
    assert!(subscriber.try_recv().unwrap().is_none());
    assert_eq!(runtime.metrics()["model"].deadline_misses, 1);
    assert!(runtime.metrics()["model"].faulted);
    runtime.shutdown(Duration::from_secs(1));
}

#[test]
fn critical_input_loss_faults_component_instead_of_using_later_press() {
    let bus = Bus::new();
    let clock = Arc::new(ManualClock::new(100));
    let events = bus
        .topic::<bool>("events", DeliveryPolicy::Critical { capacity: 1 })
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let called = calls.clone();
    let mut spec = NodeSpec::new("authority", "control", Trigger::OnInputs);
    generous(&mut spec);
    spec.inputs.push(PortSpec::new::<bool>("event", "events"));
    let mut runtime = RuntimeBuilder::new(bus, clock)
        .group(GroupSpec::new("control", 1, 1))
        .register(spec, move |_| {
            called.fetch_add(1, Ordering::SeqCst);
            Ok(vec![])
        })
        .build()
        .unwrap();
    events.publish("joy", Stamp::new(10, 1), false).unwrap();
    assert!(events.publish("joy", Stamp::new(11, 2), true).is_err());
    runtime.step().unwrap();
    assert!(runtime.metrics()["authority"].faulted);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    runtime.reset_component("authority").unwrap();
    assert!(!runtime.metrics()["authority"].faulted);
    assert_eq!(runtime.step().unwrap(), 0);
    runtime.shutdown(Duration::from_secs(1));
}

#[test]
fn periodic_components_reuse_valid_state_but_do_not_refresh_source_age() {
    let bus = Bus::new();
    let clock = Arc::new(ManualClock::new(100));
    let topic = bus.topic::<u32>("state", DeliveryPolicy::Latest).unwrap();
    let mut spec = NodeSpec::new("control", "control", Trigger::Periodic { period_ns: 10 });
    spec.timing = Timing {
        execution_budget_ns: 100,
        deadline_ns: 100,
        max_input_age_ns: 30,
        overrun: OverrunPolicy::Discard,
    };
    spec.inputs.push(PortSpec::new::<u32>("state", "state"));
    let mut runtime = RuntimeBuilder::new(bus, clock.clone())
        .group(GroupSpec::new("control", 1, 1))
        .register(spec, |ctx| {
            assert_eq!(ctx.output_stamp().source_time_ns, 100);
            Ok(vec![])
        })
        .build()
        .unwrap();
    topic.publish("sensor", Stamp::new(100, 1), 42).unwrap();
    until(&mut runtime, |r| r.metrics()["control"].completed == 1);
    clock.set(110);
    until(&mut runtime, |r| r.metrics()["control"].completed == 2);
    clock.set(131);
    assert_eq!(runtime.step().unwrap(), 0);
    runtime.shutdown(Duration::from_secs(1));
}

#[test]
fn backwards_clock_stops_admission_and_manual_clock_checks_overflow() {
    let clock = Arc::new(ManualClock::new(100));
    let mut runtime = RuntimeBuilder::new(Bus::new(), clock.clone())
        .build()
        .unwrap();
    clock.set(99);
    assert!(runtime.step().unwrap_err().0.contains("backwards"));
    clock.set(u64::MAX);
    assert!(clock.advance(1).is_err());
    runtime.shutdown(Duration::from_secs(1));
}

#[test]
fn reset_invalidates_already_running_result() {
    let bus = Bus::new();
    let clock = Arc::new(ManualClock::new(100));
    let source = bus.topic::<u32>("input", DeliveryPolicy::Latest).unwrap();
    let output = bus.topic::<u32>("output", DeliveryPolicy::Latest).unwrap();
    let mut sink = output.subscribe().unwrap();
    let started = Arc::new(AtomicBool::new(false));
    let seen = started.clone();
    let release = Arc::new(AtomicBool::new(false));
    let wait = release.clone();
    let mut spec = NodeSpec::new("model", "gpu", Trigger::OnInputs);
    generous(&mut spec);
    spec.timing.overrun = OverrunPolicy::Fault;
    spec.inputs.push(PortSpec::new::<u32>("input", "input"));
    spec.outputs.push(PortSpec::new::<u32>("output", "output"));
    let mut runtime = RuntimeBuilder::new(bus, clock)
        .group(GroupSpec::new("gpu", 1, 1))
        .register(spec, move |ctx| {
            seen.store(true, Ordering::SeqCst);
            while !wait.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(1));
            }
            Ok(vec![Publication::new(
                &output,
                *ctx.input::<u32>("input")?,
                ctx.output_stamp(),
            )])
        })
        .build()
        .unwrap();
    source.publish("sensor", Stamp::new(100, 1), 42).unwrap();
    until(&mut runtime, |_| started.load(Ordering::SeqCst));
    runtime.reset_component("model").unwrap();
    release.store(true, Ordering::SeqCst);
    until(&mut runtime, |r| r.metrics()["model"].completed == 1);
    assert!(sink.try_recv().unwrap().is_none());
    assert_eq!(runtime.metrics()["model"].discarded, 1);
    assert!(
        !runtime.metrics()["model"].faulted,
        "old generation must not refault the reset component"
    );
    runtime.shutdown(Duration::from_secs(1));
}

#[test]
fn stop_hook_waits_for_its_own_callback_even_in_multiworker_group() {
    let active = Arc::new(AtomicBool::new(false));
    let during = active.clone();
    let at_stop = active.clone();
    let stopped = Arc::new(AtomicBool::new(false));
    let after = stopped.clone();
    let mut spec = NodeSpec::new(
        "component",
        "workers",
        Trigger::Periodic {
            period_ns: 1_000_000_000,
        },
    );
    generous(&mut spec);
    let mut runtime = RuntimeBuilder::new(Bus::new(), Arc::new(MonotonicClock::default()))
        .group(GroupSpec::new("workers", 2, 1))
        .register_with_stop(
            spec,
            move |_| {
                during.store(true, Ordering::SeqCst);
                thread::sleep(Duration::from_millis(20));
                during.store(false, Ordering::SeqCst);
                Ok(vec![])
            },
            move || {
                assert!(!at_stop.load(Ordering::SeqCst));
                after.store(true, Ordering::SeqCst);
            },
        )
        .build()
        .unwrap();
    until(&mut runtime, |_| active.load(Ordering::SeqCst));
    assert!(runtime.shutdown(Duration::from_secs(1)).completed);
    assert!(stopped.load(Ordering::SeqCst));
}

#[test]
fn ordered_critical_events_preserve_release_then_press() {
    let bus = Bus::new();
    let events = bus
        .topic::<bool>("events", DeliveryPolicy::Critical { capacity: 4 })
        .unwrap();
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let values = observed.clone();
    let mut spec = NodeSpec::new("authority", "control", Trigger::OnInputs);
    generous(&mut spec);
    spec.inputs.push(PortSpec::new::<bool>("event", "events"));
    let mut runtime = RuntimeBuilder::new(bus, Arc::new(ManualClock::new(100)))
        .group(GroupSpec::new("control", 1, 1))
        .register(spec, move |ctx| {
            values.lock().unwrap().push(*ctx.input::<bool>("event")?);
            Ok(vec![])
        })
        .build()
        .unwrap();
    events.publish("joy", Stamp::new(10, 1), false).unwrap();
    events.publish("joy", Stamp::new(11, 2), true).unwrap();
    until(&mut runtime, |r| r.metrics()["authority"].completed == 2);
    assert_eq!(*observed.lock().unwrap(), vec![false, true]);
    runtime.shutdown(Duration::from_secs(1));
}

#[test]
fn budget_fault_is_visible_while_uncooperative_component_is_still_running() {
    let clock = Arc::new(ManualClock::new(100));
    let started = Arc::new(AtomicBool::new(false));
    let seen = started.clone();
    let release = Arc::new(AtomicBool::new(false));
    let wait = release.clone();
    let mut spec = NodeSpec::new("model", "gpu", Trigger::Periodic { period_ns: 1000 });
    spec.timing = Timing {
        execution_budget_ns: 10,
        deadline_ns: 100,
        max_input_age_ns: 1000,
        overrun: OverrunPolicy::Fault,
    };
    let mut runtime = RuntimeBuilder::new(Bus::new(), clock.clone())
        .group(GroupSpec::new("gpu", 1, 1))
        .register(spec, move |_| {
            seen.store(true, Ordering::SeqCst);
            while !wait.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(1));
            }
            Ok(vec![])
        })
        .build()
        .unwrap();
    until(&mut runtime, |_| started.load(Ordering::SeqCst));
    clock.advance(11).unwrap();
    runtime.step().unwrap();
    assert!(runtime.metrics()["model"].faulted);
    assert!(runtime.metrics()["model"].running);
    assert_eq!(runtime.metrics()["model"].budget_misses, 1);
    release.store(true, Ordering::SeqCst);
    until(&mut runtime, |r| r.metrics()["model"].completed == 1);
    assert_eq!(runtime.metrics()["model"].budget_misses, 1);
    runtime.shutdown(Duration::from_secs(1));
}

#[test]
fn ordering_dependency_without_data_ports_inherits_parent_activation() {
    let count = Arc::new(AtomicUsize::new(0));
    let observed = count.clone();
    let mut parent = NodeSpec::new(
        "parent",
        "workers",
        Trigger::Periodic {
            period_ns: 1_000_000,
        },
    );
    generous(&mut parent);
    let mut child = NodeSpec::new(
        "child",
        "workers",
        Trigger::Periodic {
            period_ns: 1_000_000,
        },
    );
    generous(&mut child);
    child.dependencies.push(Dependency::current("parent"));
    let mut runtime = RuntimeBuilder::new(Bus::new(), Arc::new(MonotonicClock::default()))
        .group(GroupSpec::new("workers", 1, 2))
        .register(parent, |_| Ok(vec![]))
        .register(child, move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(vec![])
        })
        .build()
        .unwrap();
    until(&mut runtime, |_| count.load(Ordering::SeqCst) > 0);
    runtime.shutdown(Duration::from_secs(1));
}

#[test]
fn missing_join_input_expires_and_cannot_be_resurrected_by_late_peer() {
    let bus = Bus::new();
    let clock = Arc::new(ManualClock::new(100));
    let policy = DeliveryPolicy::Bounded {
        capacity: 8,
        overflow: OverflowPolicy::DropNewest,
    };
    let a = bus.topic::<u32>("a", policy.clone()).unwrap();
    let b = bus.topic::<u32>("b", policy).unwrap();
    let mut spec = NodeSpec::new("join", "worker", Trigger::OnInputs);
    spec.timing = Timing {
        execution_budget_ns: 100,
        deadline_ns: 20,
        max_input_age_ns: 1000,
        overrun: OverrunPolicy::Discard,
    };
    spec.input_selection = InputSelection::SameObservation;
    spec.inputs = vec![
        PortSpec::new::<u32>("a", "a"),
        PortSpec::new::<u32>("b", "b"),
    ];
    let mut runtime = RuntimeBuilder::new(bus, clock.clone())
        .group(GroupSpec::new("worker", 1, 1))
        .register(spec, |_| Ok(vec![]))
        .build()
        .unwrap();
    a.publish("a", Stamp::new(100, 1), 1).unwrap();
    runtime.step().unwrap();
    clock.set(121);
    runtime.step().unwrap();
    assert_eq!(runtime.metrics()["join"].join_deadline_misses, 1);
    b.publish("b", Stamp::new(121, 1), 1).unwrap();
    assert_eq!(runtime.step().unwrap(), 0);
    a.publish("a", Stamp::new(121, 2), 2).unwrap();
    b.publish("b", Stamp::new(121, 2), 2).unwrap();
    until(&mut runtime, |r| r.metrics()["join"].completed == 1);
    runtime.shutdown(Duration::from_secs(1));
}

#[test]
fn slow_recorder_cannot_backpressure_critical_control_subscriber() {
    let topic = Bus::new()
        .topic::<u64>("critical", DeliveryPolicy::Critical { capacity: 2 })
        .unwrap();
    let mut control = topic.subscribe().unwrap();
    let mut recorder = topic.subscribe_observer(1).unwrap();
    for sequence in 1..=4 {
        topic
            .publish("operator", Stamp::new(sequence, sequence), sequence)
            .unwrap();
        assert_eq!(*control.try_recv().unwrap().unwrap().value, sequence);
    }
    assert_eq!(topic.rejected_publications().unwrap(), 0);
    assert_eq!(recorder.stats().unwrap().dropped, 3);
    assert_eq!(*recorder.try_recv().unwrap().unwrap().value, 1);
    assert!(!control.stats().unwrap().overflow_latched);
}

#[test]
fn failed_stop_hook_is_reported_and_repeated_shutdown_preserves_failure() {
    let mut runtime = RuntimeBuilder::new(Bus::new(), Arc::new(ManualClock::new(0)))
        .group(GroupSpec::new("io", 1, 2))
        .register_with_stop(
            NodeSpec::new("gateway", "io", Trigger::Periodic { period_ns: 10 }),
            |_| Ok(vec![]),
            || panic!("stop adapter failed"),
        )
        .build()
        .unwrap();
    let report = runtime.shutdown(Duration::from_secs(1));
    assert!(!report.completed);
    assert_eq!(report.stop_hook_failures, ["gateway"]);
    assert_eq!(report.unfinished_workers, 0);
    assert!(!runtime.shutdown(Duration::from_secs(1)).completed);
}
