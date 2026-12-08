use crate::{Bus, InputSelection};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PortSpec {
    pub name: String,
    pub topic: String,
    pub type_name: String,
    #[serde(default = "required")]
    pub required: bool,
}
fn required() -> bool {
    true
}
impl PortSpec {
    pub fn new<T: Send + Sync + 'static>(name: &str, topic: &str) -> Self {
        Self {
            name: name.into(),
            topic: topic.into(),
            type_name: std::any::type_name::<T>().into(),
            required: true,
        }
    }
    pub fn optional(mut self) -> Self {
        self.required = false;
        self
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Trigger {
    Periodic { period_ns: u64 },
    OnInput { port: String },
    OnInputs,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Dependency {
    pub component: String,
    /// Delayed edges do not wait for completion in the current observation.
    #[serde(default)]
    pub delayed: bool,
}
impl Dependency {
    pub fn current(component: &str) -> Self {
        Self {
            component: component.into(),
            delayed: false,
        }
    }
    pub fn delayed(component: &str) -> Self {
        Self {
            component: component.into(),
            delayed: true,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OverrunPolicy {
    /// Discard this invocation's output; later invocations remain eligible.
    Discard,
    /// Latch unhealthy and prevent additional work until explicit reset.
    Fault,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Timing {
    pub execution_budget_ns: u64,
    pub deadline_ns: u64,
    pub max_input_age_ns: u64,
    pub overrun: OverrunPolicy,
}
impl Default for Timing {
    fn default() -> Self {
        Self {
            execution_budget_ns: 10_000_000,
            deadline_ns: 20_000_000,
            max_input_age_ns: 100_000_000,
            overrun: OverrunPolicy::Discard,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NodeSpec {
    pub name: String,
    pub group: String,
    pub inputs: Vec<PortSpec>,
    pub outputs: Vec<PortSpec>,
    pub dependencies: Vec<Dependency>,
    pub trigger: Trigger,
    pub input_selection: InputSelection,
    pub timing: Timing,
}
impl NodeSpec {
    pub fn new(name: &str, group: &str, trigger: Trigger) -> Self {
        Self {
            name: name.into(),
            group: group.into(),
            inputs: Vec::new(),
            outputs: Vec::new(),
            dependencies: Vec::new(),
            trigger,
            input_selection: InputSelection::Latest,
            timing: Timing::default(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GroupSpec {
    pub name: String,
    pub workers: usize,
    pub queue_capacity: usize,
}
impl GroupSpec {
    pub fn new(name: &str, workers: usize, queue_capacity: usize) -> Self {
        Self {
            name: name.into(),
            workers,
            queue_capacity,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GraphSpec {
    pub name: String,
    pub groups: Vec<GroupSpec>,
    pub nodes: Vec<NodeSpec>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphError(pub String);
impl std::fmt::Display for GraphError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for GraphError {}

impl GraphSpec {
    /// Returns a stable topological ordering of current-step dependencies.
    pub fn validate(&self, bus: &Bus) -> Result<Vec<usize>, GraphError> {
        let fail = |s: String| GraphError(s);
        let mut groups = BTreeSet::new();
        for group in &self.groups {
            if group.name.is_empty()
                || !groups.insert(group.name.clone())
                || group.workers == 0
                || group.queue_capacity == 0
            {
                return Err(fail(format!(
                    "invalid or duplicate execution group: {}",
                    group.name
                )));
            }
        }
        let mut names = BTreeMap::new();
        for (i, node) in self.nodes.iter().enumerate() {
            if node.name.is_empty() || names.insert(node.name.as_str(), i).is_some() {
                return Err(fail(format!(
                    "invalid or duplicate component: {}",
                    node.name
                )));
            }
            if !groups.contains(&node.group) {
                return Err(fail(format!(
                    "unknown group {} for {}",
                    node.group, node.name
                )));
            }
            if node.timing.execution_budget_ns == 0
                || node.timing.deadline_ns == 0
                || node.timing.max_input_age_ns == 0
            {
                return Err(fail(format!("zero timing contract for {}", node.name)));
            }
            if matches!(node.trigger, Trigger::Periodic { period_ns: 0 }) {
                return Err(fail(format!("zero period for {}", node.name)));
            }
            if matches!(node.trigger, Trigger::OnInputs) && node.inputs.is_empty() {
                return Err(fail(format!(
                    "input trigger without inputs for {}",
                    node.name
                )));
            }
            if let Trigger::OnInput { port } = &node.trigger
                && !node.inputs.iter().any(|p| &p.name == port)
            {
                return Err(fail(format!(
                    "unknown trigger port {} for {}",
                    port, node.name
                )));
            }
            for ports in [&node.inputs, &node.outputs] {
                let mut port_names = BTreeSet::new();
                for port in ports {
                    if port.name.is_empty() || !port_names.insert(&port.name) {
                        return Err(fail(format!("duplicate/empty port in {}", node.name)));
                    }
                    let actual = bus
                        .topic_type(&port.topic)
                        .ok_or_else(|| fail(format!("unknown topic {}", port.topic)))?;
                    if actual != port.type_name {
                        return Err(fail(format!(
                            "type mismatch for {}.{}",
                            node.name, port.name
                        )));
                    }
                }
            }
        }
        let mut indegree = vec![0; self.nodes.len()];
        let mut outgoing = vec![Vec::new(); self.nodes.len()];
        for (i, node) in self.nodes.iter().enumerate() {
            let mut unique = BTreeSet::new();
            for dep in &node.dependencies {
                let Some(&parent) = names.get(dep.component.as_str()) else {
                    return Err(fail(format!("unknown dependency {}", dep.component)));
                };
                if !unique.insert((&dep.component, dep.delayed)) {
                    return Err(fail(format!("duplicate dependency for {}", node.name)));
                }
                if !dep.delayed {
                    indegree[i] += 1;
                    outgoing[parent].push(i);
                }
            }
        }
        let mut ready: BTreeSet<usize> = indegree
            .iter()
            .enumerate()
            .filter_map(|(i, &n)| (n == 0).then_some(i))
            .collect();
        let mut order = Vec::new();
        while let Some(i) = ready.pop_first() {
            order.push(i);
            for &j in &outgoing[i] {
                indegree[j] -= 1;
                if indegree[j] == 0 {
                    ready.insert(j);
                }
            }
        }
        if order.len() != self.nodes.len() {
            return Err(fail(
                "current-step dependency graph contains a cycle; mark feedback edges delayed"
                    .into(),
            ));
        }
        Ok(order)
    }
}
