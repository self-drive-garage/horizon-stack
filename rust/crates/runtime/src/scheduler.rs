use crate::bus::{ErasedEnvelope, InputQueue};
use crate::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeError(pub String);
impl From<&str> for NodeError {
    fn from(value: &str) -> Self {
        Self(value.into())
    }
}
impl From<String> for NodeError {
    fn from(value: String) -> Self {
        Self(value)
    }
}
impl From<BusError> for NodeError {
    fn from(value: BusError) -> Self {
        Self(value.to_string())
    }
}
impl std::fmt::Display for NodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for NodeError {}
pub type NodeResult = Result<Vec<Publication>, NodeError>;
type Callback = Box<dyn FnMut(&InvocationContext) -> NodeResult + Send + 'static>;
type StopCallback = Box<dyn FnMut() + Send + 'static>;

pub struct InvocationContext {
    pub component: String,
    pub invocation_id: u64,
    pub observation_id: u64,
    pub scheduled_ns: u64,
    pub deadline_ns: u64,
    pub generation: u64,
    inputs: BTreeMap<String, ErasedEnvelope>,
    cancelled: Arc<AtomicBool>,
    execution_started_ns: Arc<AtomicU64>,
    execution_budget_ns: u64,
    clock: Arc<dyn Clock>,
}
impl InvocationContext {
    pub fn now_ns(&self) -> u64 {
        self.clock.now_ns()
    }
    pub fn cancelled(&self) -> bool {
        let now = self.now_ns();
        let started = self.execution_started_ns.load(Ordering::Acquire);
        self.cancelled.load(Ordering::Acquire)
            || now >= self.deadline_ns
            || (started != u64::MAX && (now < started || now - started > self.execution_budget_ns))
    }
    pub fn input<T: Send + Sync + 'static>(&self, port: &str) -> Result<Arc<T>, NodeError> {
        self.optional_input(port)?
            .ok_or_else(|| NodeError(format!("missing input port {port}")))
    }
    pub fn optional_input<T: Send + Sync + 'static>(
        &self,
        port: &str,
    ) -> Result<Option<Arc<T>>, NodeError> {
        self.inputs
            .get(port)
            .map(|v| {
                v.value
                    .clone()
                    .downcast::<T>()
                    .map_err(|_| NodeError(format!("wrong input type for {port}")))
            })
            .transpose()
    }
    pub fn input_stamp(&self, port: &str) -> Option<Stamp> {
        self.inputs.get(port).map(|v| v.stamp)
    }
    pub fn input_id(&self, port: &str) -> Option<&MessageId> {
        self.inputs.get(port).map(|v| &v.id)
    }
    pub fn input_ids(&self) -> Vec<MessageId> {
        self.inputs.values().map(|v| v.id.clone()).collect()
    }
    pub fn output_stamp(&self) -> Stamp {
        Stamp {
            observation_id: self.observation_id,
            source_time_ns: self
                .inputs
                .values()
                .map(|e| e.stamp.source_time_ns)
                .min()
                .unwrap_or(self.scheduled_ns),
            published_time_ns: self.now_ns(),
            expires_at_ns: self
                .inputs
                .values()
                .map(|e| e.stamp.expires_at_ns)
                .min()
                .unwrap_or(u64::MAX),
            authority_generation: self
                .inputs
                .values()
                .map(|e| e.stamp.authority_generation)
                .max()
                .unwrap_or(0),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NodeMetrics {
    pub admitted: u64,
    pub completed: u64,
    pub published: u64,
    pub discarded: u64,
    pub deadline_misses: u64,
    pub budget_misses: u64,
    pub input_unavailable: u64,
    pub join_deadline_misses: u64,
    pub group_busy: u64,
    pub errors: u64,
    pub last_queue_delay_ns: u64,
    pub last_execution_ns: u64,
    pub last_completed_ns: Option<u64>,
    pub last_error: Option<String>,
    pub faulted: bool,
    pub running: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InvocationRecord {
    pub component: String,
    pub invocation_id: u64,
    pub observation_id: u64,
    pub input_ids: Vec<MessageId>,
    pub scheduled_ns: u64,
    pub started_ns: u64,
    pub completed_ns: u64,
    pub output_ids: Vec<MessageId>,
    pub accepted: bool,
    pub error: Option<String>,
}

struct Registration {
    spec: NodeSpec,
    callback: Callback,
    stop: Option<StopCallback>,
}
pub struct RuntimeBuilder {
    bus: Bus,
    clock: Arc<dyn Clock>,
    name: String,
    groups: Vec<GroupSpec>,
    nodes: Vec<Registration>,
}
impl RuntimeBuilder {
    pub fn new(bus: Bus, clock: Arc<dyn Clock>) -> Self {
        Self {
            bus,
            clock,
            name: "deployment".into(),
            groups: Vec::new(),
            nodes: Vec::new(),
        }
    }
    pub fn name(mut self, name: &str) -> Self {
        self.name = name.into();
        self
    }
    pub fn group(mut self, group: GroupSpec) -> Self {
        self.groups.push(group);
        self
    }
    pub fn register<F>(mut self, spec: NodeSpec, callback: F) -> Self
    where
        F: FnMut(&InvocationContext) -> NodeResult + Send + 'static,
    {
        self.nodes.push(Registration {
            spec,
            callback: Box::new(callback),
            stop: None,
        });
        self
    }
    /// Stop hooks run on the component's execution group after its admitted
    /// work. They must be bounded/cooperative just like processing callbacks.
    pub fn register_with_stop<F, S>(mut self, spec: NodeSpec, callback: F, stop: S) -> Self
    where
        F: FnMut(&InvocationContext) -> NodeResult + Send + 'static,
        S: FnMut() + Send + 'static,
    {
        self.nodes.push(Registration {
            spec,
            callback: Box::new(callback),
            stop: Some(Box::new(stop)),
        });
        self
    }
    pub fn build(self) -> Result<Runtime, GraphError> {
        let graph = GraphSpec {
            name: self.name,
            groups: self.groups,
            nodes: self.nodes.iter().map(|n| n.spec.clone()).collect(),
        };
        let order = graph.validate(&self.bus)?;
        let (completion_tx, completion_rx) = mpsc::channel();
        let stop_failures = Arc::new(Mutex::new(Vec::new()));
        let mut groups = BTreeMap::new();
        for spec in &graph.groups {
            let (tx, rx) = mpsc::sync_channel::<Work>(spec.queue_capacity);
            let rx = Arc::new(Mutex::new(rx));
            let mut workers = Vec::new();
            for worker in 0..spec.workers {
                let rx = rx.clone();
                let completions = completion_tx.clone();
                let clock = self.clock.clone();
                let stop_failures = stop_failures.clone();
                let name = format!("xiaobots-{}-{worker}", spec.name);
                let handle = thread::Builder::new()
                    .name(name)
                    .spawn(move || {
                        loop {
                            let work = match rx.lock() {
                                Ok(receiver) => receiver.recv(),
                                Err(_) => break,
                            };
                            let Ok(work) = work else {
                                break;
                            };
                            match work {
                                Work::Run {
                                    node,
                                    context,
                                    callback,
                                } => {
                                    let started_ns = clock.now_ns();
                                    context
                                        .execution_started_ns
                                        .store(started_ns, Ordering::Release);
                                    let result = if context.cancelled() {
                                        Err(NodeError("invocation cancelled before start".into()))
                                    } else {
                                        match callback.lock() {
                                            Ok(mut callback) => std::panic::catch_unwind(
                                                std::panic::AssertUnwindSafe(|| callback(&context)),
                                            )
                                            .unwrap_or_else(|_| {
                                                Err(NodeError("component panicked".into()))
                                            }),
                                            Err(_) => {
                                                Err(NodeError("component state poisoned".into()))
                                            }
                                        }
                                    };
                                    let completed_ns = clock.now_ns();
                                    let _ = completions.send(Completion {
                                        node,
                                        context,
                                        started_ns,
                                        completed_ns,
                                        result,
                                    });
                                }
                                Work::Stop(name, mut callback) => {
                                    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                                        &mut callback,
                                    ))
                                    .is_err()
                                        && let Ok(mut failed) = stop_failures.lock()
                                    {
                                        failed.push(name);
                                    }
                                }
                            }
                        }
                    })
                    .map_err(|e| GraphError(format!("worker creation failed: {e}")))?;
                workers.push(handle);
            }
            groups.insert(
                spec.name.clone(),
                Group {
                    tx: Some(tx),
                    workers,
                },
            );
        }
        let now = self.clock.now_ns();
        let mut states = Vec::new();
        for registration in self.nodes {
            let mut queues = BTreeMap::new();
            for input in &registration.spec.inputs {
                queues.insert(
                    input.name.clone(),
                    self.bus
                        .subscribe_erased(&input.topic)
                        .map_err(|e| GraphError(e.to_string()))?,
                );
            }
            states.push(NodeState {
                callback: Arc::new(Mutex::new(registration.callback)),
                stop: registration.stop,
                queues,
                cache: BTreeMap::new(),
                last_inputs: BTreeMap::new(),
                join_seen: BTreeMap::new(),
                rejected_observations: VecDequeIds::default(),
                running: None,
                next_due_ns: now,
                generation: 0,
                completed_observations: VecDequeIds::default(),
                metrics: NodeMetrics::default(),
            });
        }
        Ok(Runtime {
            bus: self.bus,
            clock: self.clock,
            graph,
            order,
            states,
            groups,
            completions: completion_rx,
            next_invocation: 1,
            last_now_ns: now,
            stopping: false,
            records: std::collections::VecDeque::new(),
            record_capacity: 4096,
            dropped_records: 0,
            stop_failures,
            shutdown_report: None,
        })
    }
}

struct Group {
    tx: Option<mpsc::SyncSender<Work>>,
    workers: Vec<JoinHandle<()>>,
}
enum Work {
    Run {
        node: usize,
        context: InvocationContext,
        callback: Arc<Mutex<Callback>>,
    },
    Stop(String, StopCallback),
}
struct Completion {
    node: usize,
    context: InvocationContext,
    started_ns: u64,
    completed_ns: u64,
    result: NodeResult,
}
struct Running {
    id: u64,
    cancel: Arc<AtomicBool>,
    deadline_ns: u64,
    missed: bool,
    started_ns: Arc<AtomicU64>,
    budget_missed: bool,
}
#[derive(Default)]
struct VecDequeIds(std::collections::VecDeque<u64>);
impl VecDequeIds {
    fn insert(&mut self, id: u64) {
        if self.0.len() == 256 {
            self.0.pop_front();
        }
        self.0.push_back(id);
    }
    fn contains(&self, id: u64) -> bool {
        self.0.contains(&id)
    }
}
struct NodeState {
    callback: Arc<Mutex<Callback>>,
    stop: Option<StopCallback>,
    queues: BTreeMap<String, InputQueue>,
    cache: BTreeMap<String, ErasedEnvelope>,
    last_inputs: BTreeMap<String, u64>,
    join_seen: BTreeMap<u64, u64>,
    rejected_observations: VecDequeIds,
    running: Option<Running>,
    next_due_ns: u64,
    generation: u64,
    completed_observations: VecDequeIds,
    metrics: NodeMetrics,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ShutdownReport {
    pub completed: bool,
    pub unfinished_components: Vec<String>,
    pub unfinished_workers: usize,
    pub unqueued_stop_hooks: usize,
    pub stop_hook_failures: Vec<String>,
}

pub struct Runtime {
    bus: Bus,
    clock: Arc<dyn Clock>,
    graph: GraphSpec,
    order: Vec<usize>,
    states: Vec<NodeState>,
    groups: BTreeMap<String, Group>,
    completions: mpsc::Receiver<Completion>,
    next_invocation: u64,
    last_now_ns: u64,
    stopping: bool,
    records: std::collections::VecDeque<InvocationRecord>,
    record_capacity: usize,
    dropped_records: u64,
    stop_failures: Arc<Mutex<Vec<String>>>,
    shutdown_report: Option<ShutdownReport>,
}
impl Runtime {
    pub fn graph(&self) -> &GraphSpec {
        &self.graph
    }
    pub fn bus(&self) -> &Bus {
        &self.bus
    }
    pub fn metrics(&self) -> BTreeMap<String, NodeMetrics> {
        self.graph
            .nodes
            .iter()
            .zip(&self.states)
            .map(|(s, n)| (s.name.clone(), n.metrics.clone()))
            .collect()
    }
    pub fn take_records(&mut self) -> Vec<InvocationRecord> {
        self.records.drain(..).collect()
    }
    pub fn dropped_records(&self) -> u64 {
        self.dropped_records
    }
    /// Cancels in-flight output and invalidates previously queued inputs. A
    /// component still executing retains its state until it actually returns.
    pub fn reset_component(&mut self, name: &str) -> Result<(), NodeError> {
        let i = self
            .graph
            .nodes
            .iter()
            .position(|s| s.name == name)
            .ok_or_else(|| NodeError("unknown component".into()))?;
        let state = &mut self.states[i];
        state.generation = state
            .generation
            .checked_add(1)
            .ok_or_else(|| NodeError("component generation exhausted".into()))?;
        if let Some(running) = &state.running {
            running.cancel.store(true, Ordering::Release);
        }
        for queue in state.queues.values() {
            queue.reset()?;
        }
        state.cache.clear();
        state.last_inputs.clear();
        state.join_seen.clear();
        state.rejected_observations.0.clear();
        state.completed_observations.0.clear();
        state.metrics.faulted = false;
        state.next_due_ns = self.clock.now_ns();
        Ok(())
    }
    /// Nonblocking scheduling iteration; processing executes on bounded groups.
    pub fn step(&mut self) -> Result<usize, NodeError> {
        let now = self.clock.now_ns();
        if now < self.last_now_ns {
            self.request_stop();
            return Err(NodeError("runtime monotonic clock moved backwards".into()));
        }
        self.last_now_ns = now;
        self.collect_completions(now);
        for (spec, state) in self.graph.nodes.iter().zip(&mut self.states) {
            if let Some(running) = &mut state.running {
                let started = running.started_ns.load(Ordering::Acquire);
                if started != u64::MAX
                    && now >= started
                    && now - started > spec.timing.execution_budget_ns
                    && !running.budget_missed
                {
                    running.cancel.store(true, Ordering::Release);
                    running.budget_missed = true;
                    state.metrics.budget_misses += 1;
                    if spec.timing.overrun == OverrunPolicy::Fault {
                        state.metrics.faulted = true;
                    }
                }
                if now >= running.deadline_ns && !running.missed {
                    running.cancel.store(true, Ordering::Release);
                    running.missed = true;
                    state.metrics.deadline_misses += 1;
                    if spec.timing.overrun == OverrunPolicy::Fault {
                        state.metrics.faulted = true;
                    }
                }
            }
        }
        if self.stopping {
            return Ok(0);
        }
        let mut admitted = 0;
        for &i in &self.order {
            let spec = &self.graph.nodes[i];
            let state = &mut self.states[i];
            if spec.input_selection == InputSelection::SameObservation && state.running.is_none() {
                update_join_deadlines(spec, state, now)?;
            }
            let state = &self.states[i];
            if state.running.is_some() || state.metrics.faulted {
                continue;
            }
            if state.queues.values().any(InputQueue::overflowed) {
                let state = &mut self.states[i];
                state.metrics.faulted = true;
                state.metrics.errors += 1;
                state.metrics.last_error =
                    Some("input queue overflow requires explicit reset".into());
                continue;
            }
            if matches!(spec.trigger, Trigger::Periodic { .. }) && now < state.next_due_ns {
                continue;
            }
            let Some(inputs) = snapshot(spec, state, now)? else {
                self.states[i].metrics.input_unavailable += 1;
                continue;
            };
            let changed = |port: &str| {
                inputs
                    .get(port)
                    .is_some_and(|m| state.last_inputs.get(port) != Some(&m.id.sequence))
            };
            let triggered = match &spec.trigger {
                Trigger::Periodic { .. } => true,
                Trigger::OnInput { port } => changed(port),
                Trigger::OnInputs => inputs.keys().any(|p| changed(p)),
            };
            if !triggered {
                continue;
            }
            let observation_id =
                if let Some(id) = inputs.values().map(|m| m.stamp.observation_id).max() {
                    id
                } else {
                    let mut completed: Option<BTreeSet<u64>> = None;
                    for dependency in spec.dependencies.iter().filter(|d| !d.delayed) {
                        let parent = self
                            .graph
                            .nodes
                            .iter()
                            .position(|s| s.name == dependency.component)
                            .expect("validated dependency");
                        let ids = self.states[parent]
                            .completed_observations
                            .0
                            .iter()
                            .copied()
                            .collect::<BTreeSet<_>>();
                        completed = Some(match completed {
                            Some(old) => old.intersection(&ids).copied().collect(),
                            None => ids,
                        });
                    }
                    match completed {
                        Some(ids) => {
                            let Some(id) = ids.last().copied() else {
                                continue;
                            };
                            id
                        }
                        None => self.next_invocation,
                    }
                };
            let dependencies_ready = spec.dependencies.iter().filter(|d| !d.delayed).all(|dep| {
                let index = self
                    .graph
                    .nodes
                    .iter()
                    .position(|s| s.name == dep.component)
                    .expect("validated graph dependency");
                self.states[index]
                    .completed_observations
                    .contains(observation_id)
            });
            if !dependencies_ready {
                continue;
            }
            let activation_ns = if spec.input_selection == InputSelection::SameObservation {
                state.join_seen.get(&observation_id).copied().unwrap_or(now)
            } else {
                now
            };
            let deadline_ns = activation_ns
                .checked_add(spec.timing.deadline_ns)
                .ok_or_else(|| NodeError("invocation deadline overflow".into()))?;
            let cancel = Arc::new(AtomicBool::new(false));
            let execution_started_ns = Arc::new(AtomicU64::new(u64::MAX));
            let context = InvocationContext {
                component: spec.name.clone(),
                invocation_id: self.next_invocation,
                observation_id,
                scheduled_ns: now,
                deadline_ns,
                generation: state.generation,
                inputs: inputs.clone(),
                cancelled: cancel.clone(),
                execution_started_ns: execution_started_ns.clone(),
                execution_budget_ns: spec.timing.execution_budget_ns,
                clock: self.clock.clone(),
            };
            let work = Work::Run {
                node: i,
                context,
                callback: state.callback.clone(),
            };
            let group = self.groups.get(&spec.group).expect("validated group");
            let Some(tx) = &group.tx else {
                continue;
            };
            match tx.try_send(work) {
                Ok(()) => {
                    let state = &mut self.states[i];
                    for (port, message) in inputs {
                        let queue = state.queues.get(&port).expect("validated input");
                        queue.consume_through(message.id.sequence)?;
                        state.last_inputs.insert(port.clone(), message.id.sequence);
                        if !queue.critical && spec.input_selection != InputSelection::Ordered {
                            state.cache.insert(port, message);
                        }
                    }
                    state.join_seen.remove(&observation_id);
                    state.running = Some(Running {
                        id: self.next_invocation,
                        cancel,
                        deadline_ns,
                        missed: false,
                        started_ns: execution_started_ns,
                        budget_missed: false,
                    });
                    state.metrics.running = true;
                    state.metrics.admitted += 1;
                    if let Trigger::Periodic { period_ns } = spec.trigger {
                        state.next_due_ns = now.saturating_add(period_ns);
                    }
                    self.next_invocation = self
                        .next_invocation
                        .checked_add(1)
                        .ok_or_else(|| NodeError("invocation identity exhausted".into()))?;
                    admitted += 1;
                }
                Err(mpsc::TrySendError::Full(_)) => {
                    self.states[i].metrics.group_busy += 1;
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    let state = &mut self.states[i];
                    state.metrics.faulted = true;
                    state.metrics.errors += 1;
                    state.metrics.last_error = Some("execution group disconnected".into());
                }
            }
        }
        Ok(admitted)
    }
    fn collect_completions(&mut self, now: u64) {
        while let Ok(completion) = self.completions.try_recv() {
            let i = completion.node;
            let spec = &self.graph.nodes[i];
            let state = &mut self.states[i];
            let Some(running) = state.running.take() else {
                continue;
            };
            state.metrics.running = false;
            if running.id != completion.context.invocation_id {
                state.metrics.errors += 1;
                continue;
            }
            state.metrics.completed += 1;
            state.metrics.last_completed_ns = Some(completion.completed_ns);
            let elapsed = completion.completed_ns.checked_sub(completion.started_ns);
            state.metrics.last_queue_delay_ns = completion
                .started_ns
                .saturating_sub(completion.context.scheduled_ns);
            state.metrics.last_execution_ns = elapsed.unwrap_or(u64::MAX);
            let over_budget =
                elapsed.is_none_or(|duration| duration > spec.timing.execution_budget_ns);
            if over_budget && !running.budget_missed {
                state.metrics.budget_misses += 1;
            }
            let deadline_missed = completion.completed_ns >= completion.context.deadline_ns
                || now >= completion.context.deadline_ns;
            if deadline_missed && !running.missed {
                state.metrics.deadline_misses += 1;
            }
            let inputs_expired = completion
                .context
                .inputs
                .values()
                .any(|m| !m.stamp.valid_at(now, spec.timing.max_input_age_ns));
            let mut error = if self.stopping {
                Some("runtime stopping".into())
            } else if running.cancel.load(Ordering::Acquire)
                || completion.context.generation != state.generation
            {
                Some("invocation cancelled or superseded".into())
            } else if over_budget {
                Some("execution budget exceeded".into())
            } else if deadline_missed {
                Some("completion deadline exceeded".into())
            } else if inputs_expired {
                Some("input expired before output commit".into())
            } else {
                None
            };
            let mut output_ids = Vec::new();
            match completion.result {
                Err(e) => {
                    state.metrics.errors += 1;
                    error.get_or_insert(e.0);
                }
                Ok(publications) => {
                    // Validate every staged output before publishing any. Topic
                    // queue overflow can still reject delivery and is reported.
                    if error.is_none() {
                        for publication in &publications {
                            if !spec.outputs.iter().any(|p| p.topic == publication.topic()) {
                                error = Some(format!(
                                    "undeclared output topic {}",
                                    publication.topic()
                                ));
                                break;
                            }
                            if !publication
                                .stamp
                                .valid_at(now, spec.timing.max_input_age_ns)
                            {
                                error = Some("output timestamp expired or in future".into());
                                break;
                            }
                        }
                    }
                    if error.is_none() {
                        for publication in publications {
                            match self.bus.publish_erased(publication, &spec.name, now) {
                                Ok(id) => {
                                    state.metrics.published += 1;
                                    output_ids.push(id);
                                }
                                Err(e) => {
                                    error = Some(e.to_string());
                                    state.metrics.errors += 1;
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            if error.is_some() {
                state.metrics.discarded += 1;
                state.metrics.last_error = error.clone();
                if spec.timing.overrun == OverrunPolicy::Fault
                    && completion.context.generation == state.generation
                    && !self.stopping
                {
                    state.metrics.faulted = true;
                }
            } else {
                state
                    .completed_observations
                    .insert(completion.context.observation_id);
            }
            if self.records.len() == self.record_capacity {
                self.records.pop_front();
                self.dropped_records += 1;
            }
            self.records.push_back(InvocationRecord {
                component: spec.name.clone(),
                invocation_id: completion.context.invocation_id,
                observation_id: completion.context.observation_id,
                input_ids: completion.context.input_ids(),
                scheduled_ns: completion.context.scheduled_ns,
                started_ns: completion.started_ns,
                completed_ns: completion.completed_ns,
                output_ids,
                accepted: error.is_none(),
                error,
            });
        }
    }
    pub fn run_for(&mut self, duration: Duration) -> Result<(), NodeError> {
        let started = Instant::now();
        while started.elapsed() < duration && !self.stopping {
            self.step()?;
            thread::sleep(Duration::from_micros(200));
        }
        self.step()?;
        Ok(())
    }
    pub fn request_stop(&mut self) {
        self.stopping = true;
        for state in &mut self.states {
            if let Some(running) = &state.running {
                running.cancel.store(true, Ordering::Release);
            }
        }
    }
    /// Bounded join. Uncooperative callbacks are detached and identified in the
    /// report; they cannot publish staged output after the runtime is stopped.
    /// A separate actuator stop latch/gateway must be invoked before this call.
    pub fn shutdown(&mut self, timeout: Duration) -> ShutdownReport {
        if let Some(report) = self.shutdown_report.as_ref() {
            return report.clone();
        }
        self.request_stop();
        let start = Instant::now();
        let mut pending_stops = Vec::new();
        for (index, (spec, state)) in self.graph.nodes.iter().zip(&mut self.states).enumerate() {
            if let Some(stop) = state.stop.take() {
                pending_stops.push((
                    index,
                    spec.group.clone(),
                    Work::Stop(spec.name.clone(), stop),
                ));
            }
        }
        loop {
            self.collect_completions(self.clock.now_ns());
            let mut remaining = Vec::new();
            for (index, name, work) in pending_stops {
                if self.states[index].running.is_some() {
                    remaining.push((index, name, work));
                    continue;
                }
                if let Some(tx) = self.groups.get(&name).and_then(|g| g.tx.as_ref()) {
                    match tx.try_send(work) {
                        Ok(()) => {}
                        Err(
                            mpsc::TrySendError::Full(work) | mpsc::TrySendError::Disconnected(work),
                        ) => remaining.push((index, name, work)),
                    }
                } else {
                    remaining.push((index, name, work));
                }
            }
            pending_stops = remaining;
            if pending_stops.is_empty() {
                for group in self.groups.values_mut() {
                    group.tx.take();
                }
            }
            let done = self
                .groups
                .values()
                .all(|g| g.workers.iter().all(JoinHandle::is_finished));
            if done || start.elapsed() >= timeout {
                break;
            }
            thread::sleep(Duration::from_micros(200));
        }
        let unqueued_stop_hooks = pending_stops.len();
        for group in self.groups.values_mut() {
            group.tx.take();
        }
        let unfinished_components = self
            .graph
            .nodes
            .iter()
            .zip(&self.states)
            .filter(|(_, state)| state.running.is_some())
            .map(|(spec, _)| spec.name.clone())
            .collect();
        let mut unfinished_workers = 0;
        for group in self.groups.values_mut() {
            for worker in group.workers.drain(..) {
                if worker.is_finished() {
                    let _ = worker.join();
                } else {
                    unfinished_workers += 1;
                }
            }
        }
        let stop_hook_failures = self
            .stop_failures
            .lock()
            .map(|v| v.clone())
            .unwrap_or_else(|_| vec!["stop failure reporting poisoned".into()]);
        let report = ShutdownReport {
            completed: unfinished_workers == 0
                && unqueued_stop_hooks == 0
                && stop_hook_failures.is_empty(),
            unfinished_components,
            unfinished_workers,
            unqueued_stop_hooks,
            stop_hook_failures,
        };
        self.shutdown_report = Some(report.clone());
        report
    }
}
impl Drop for Runtime {
    fn drop(&mut self) {
        self.request_stop();
        for group in self.groups.values_mut() {
            group.tx.take();
        }
    }
}

fn snapshot(
    spec: &NodeSpec,
    state: &NodeState,
    now: u64,
) -> Result<Option<BTreeMap<String, ErasedEnvelope>>, NodeError> {
    let mut candidates = BTreeMap::new();
    for port in &spec.inputs {
        let queue = &state.queues[&port.name];
        let mut values = queue.pending()?;
        if !queue.critical
            && spec.input_selection != InputSelection::Ordered
            && let Some(cached) = state.cache.get(&port.name)
        {
            values.insert(0, cached.clone());
        }
        values.retain(|v| {
            v.stamp.valid_at(now, spec.timing.max_input_age_ns)
                && !state.rejected_observations.contains(v.stamp.observation_id)
        });
        if port.required && values.is_empty() {
            return Ok(None);
        }
        candidates.insert(port.name.clone(), values);
    }
    let selected_observation = if spec.input_selection == InputSelection::SameObservation {
        let mut common: Option<BTreeSet<u64>> = None;
        for port in spec.inputs.iter().filter(|p| p.required) {
            let ids: BTreeSet<u64> = candidates[&port.name]
                .iter()
                .map(|v| v.stamp.observation_id)
                .collect();
            common = Some(match common {
                Some(old) => old.intersection(&ids).copied().collect(),
                None => ids,
            });
        }
        match common.and_then(|ids| ids.last().copied()) {
            Some(id) => Some(id),
            None if spec.inputs.iter().any(|p| p.required) => return Ok(None),
            None => None,
        }
    } else {
        None
    };
    let mut result = BTreeMap::new();
    for port in &spec.inputs {
        let values = &candidates[&port.name];
        let selected = if let Some(id) = selected_observation {
            values.iter().rev().find(|v| v.stamp.observation_id == id)
        } else if state.queues[&port.name].critical
            || spec.input_selection == InputSelection::Ordered
        {
            values.first()
        } else {
            values.last()
        };
        if let Some(value) = selected {
            result.insert(port.name.clone(), value.clone());
        } else if port.required {
            return Ok(None);
        }
    }
    Ok(Some(result))
}

fn update_join_deadlines(
    spec: &NodeSpec,
    state: &mut NodeState,
    now: u64,
) -> Result<(), NodeError> {
    for port in &spec.inputs {
        for message in state.queues[&port.name].pending()? {
            if state.last_inputs.get(&port.name) == Some(&message.id.sequence)
                || state
                    .rejected_observations
                    .contains(message.stamp.observation_id)
            {
                continue;
            }
            state
                .join_seen
                .entry(message.stamp.observation_id)
                .and_modify(|first| *first = (*first).min(message.stamp.published_time_ns))
                .or_insert(message.stamp.published_time_ns);
        }
    }
    let expired: Vec<_> = state
        .join_seen
        .iter()
        .filter_map(|(&id, &first)| {
            (now >= first && now - first >= spec.timing.deadline_ns).then_some(id)
        })
        .collect();
    for id in expired {
        state.join_seen.remove(&id);
        state.rejected_observations.insert(id);
        state.metrics.join_deadline_misses += 1;
        state.metrics.deadline_misses += 1;
        state.metrics.discarded += 1;
        state.metrics.last_error = Some(format!("observation {id} missed input-join deadline"));
        if spec.timing.overrun == OverrunPolicy::Fault {
            state.metrics.faulted = true;
        }
    }
    // Bounded tracking even if publishers use nonmonotonic observation IDs or
    // one side of a join never arrives. Overflow becomes an explicit fault.
    if state.join_seen.len() > 256 {
        state.join_seen.clear();
        state.metrics.faulted = true;
        state.metrics.errors += 1;
        state.metrics.last_error = Some("input-join tracking capacity exceeded".into());
    }
    Ok(())
}
