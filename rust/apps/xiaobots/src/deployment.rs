//! Human-facing graph format; Rust port type names are inferred by registered factories.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
use xiaobots_runtime::{
    DeliveryPolicy, Dependency, GroupSpec, InputSelection, NodeSpec, Timing, Trigger,
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Live,
    Simulation,
    Replay,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MessageType {
    Image,
    Observation,
    Scene,
    State,
    Trajectory,
    Candidate,
    Selected,
    Operator,
    Authority,
    JetcarFeedback,
    JetcarControl,
    Json,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicConfig {
    pub name: String,
    pub message_type: MessageType,
    pub delivery: DeliveryPolicy,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComponentConfig {
    pub name: String,
    pub component: String,
    pub group: String,
    #[serde(default)]
    pub inputs: BTreeMap<String, String>,
    #[serde(default)]
    pub outputs: BTreeMap<String, String>,
    pub trigger: Trigger,
    #[serde(default)]
    pub dependencies: Vec<Dependency>,
    pub input_selection: InputSelection,
    pub timing: Timing,
    #[serde(default)]
    pub parameters: Value,
}
impl ComponentConfig {
    pub fn spec(&self) -> NodeSpec {
        NodeSpec {
            name: self.name.clone(),
            group: self.group.clone(),
            inputs: vec![],
            outputs: vec![],
            dependencies: self.dependencies.clone(),
            trigger: self.trigger.clone(),
            input_selection: self.input_selection,
            timing: self.timing.clone(),
        }
    }
    pub fn input(&self, port: &str) -> Result<&str> {
        self.inputs
            .get(port)
            .map(String::as_str)
            .ok_or_else(|| format!("{}.{}: required input is unbound", self.name, port).into())
    }
    pub fn output(&self, port: &str) -> Result<&str> {
        self.outputs
            .get(port)
            .map(String::as_str)
            .ok_or_else(|| format!("{}.{}: required output is unbound", self.name, port).into())
    }
    pub fn parameter<T: serde::de::DeserializeOwned>(&self, key: &str, default: T) -> Result<T> {
        match self.parameters.get(key) {
            Some(v) => Ok(serde_json::from_value(v.clone())?),
            None => Ok(default),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    pub schema_version: u32,
    pub name: String,
    pub robot: String,
    pub mode: ExecutionMode,
    #[serde(default)]
    pub actuation_enabled: bool,
    pub groups: Vec<GroupSpec>,
    pub topics: Vec<TopicConfig>,
    pub components: Vec<ComponentConfig>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}
impl Deployment {
    pub fn load(path: &Path) -> Result<Self> {
        let data = std::fs::read(path)?;
        let d: Self = serde_json::from_slice(&data)?;
        d.validate()?;
        Ok(d)
    }
    pub fn validate(&self) -> Result<()> {
        if self.schema_version != 1 || self.name.trim().is_empty() || self.robot.trim().is_empty() {
            return Err("deployment requires version 1, name and robot".into());
        }
        if self.actuation_enabled && self.mode != ExecutionMode::Live {
            return Err("actuation capability is forbidden in simulation/replay".into());
        }
        let mut topics = BTreeSet::new();
        for topic in &self.topics {
            if !topic.name.starts_with('/')
                || !topics.insert(topic.name.clone())
                || topic.delivery.capacity() == 0
            {
                return Err(format!("invalid/duplicate topic {}", topic.name).into());
            }
        }
        let mut names = BTreeSet::new();
        for component in &self.components {
            if !names.insert(component.name.clone()) {
                return Err(format!("duplicate component {}", component.name).into());
            }
            for topic in component.inputs.values().chain(component.outputs.values()) {
                if !topics.contains(topic) {
                    return Err(format!(
                        "{} references undeclared topic {}",
                        component.name, topic
                    )
                    .into());
                }
            }
            if self.mode != ExecutionMode::Live && component.component.starts_with("hardware.") {
                return Err("hardware components are forbidden in simulation/replay".into());
            }
        }
        Ok(())
    }
    pub fn topic(&self, name: &str) -> Result<&TopicConfig> {
        self.topics
            .iter()
            .find(|t| t.name == name)
            .ok_or_else(|| -> Error { format!("unknown topic {name}").into() })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn replay_cannot_acquire_hardware_or_actuation() {
        let mut d = Deployment {
            schema_version: 1,
            name: "test".into(),
            robot: "test".into(),
            mode: ExecutionMode::Replay,
            actuation_enabled: true,
            groups: vec![],
            topics: vec![],
            components: vec![],
            metadata: BTreeMap::new(),
        };
        assert!(d.validate().is_err());
        d.actuation_enabled = false;
        assert!(d.validate().is_ok());
        d.components.push(ComponentConfig {
            name: "port".into(),
            component: "hardware.jetcar".into(),
            group: "io".into(),
            inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
            trigger: Trigger::Periodic { period_ns: 1 },
            dependencies: vec![],
            input_selection: InputSelection::Latest,
            timing: Timing::default(),
            parameters: Value::Null,
        });
        assert!(d.validate().is_err());
    }
}
