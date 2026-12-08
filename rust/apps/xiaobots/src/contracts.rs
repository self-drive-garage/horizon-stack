//! Versioned ground contracts. A marine robot must supply its own action adapter.
use serde::{Deserialize, Serialize};
use xiaobots_data::ImagePayload;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Observation {
    pub id: u64,
    pub capture_ns: u64,
    pub images: Vec<ImagePayload>,
    pub input_ids: Vec<String>,
    pub instruction: Option<String>,
    pub contract: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Scene {
    pub observation_id: u64,
    pub normalized_bright_centroid: f64,
    pub confidence: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StateEstimate {
    pub speed_mps: f64,
    pub valid: bool,
    pub evidence: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Waypoint {
    pub time_from_origin_ns: u64,
    pub x_m: f64,
    pub y_m: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Trajectory {
    pub observation_id: u64,
    pub origin_ns: u64,
    pub valid_until_ns: u64,
    pub frame: String,
    pub points: Vec<Waypoint>,
    pub source: String,
    pub model_revision: Option<String>,
    pub shadow: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "contract", rename_all = "snake_case")]
pub enum GroundAction {
    SpeedSteering {
        speed_mps: f64,
        steering_rad: f64,
    },
    RawActuators {
        left_permille: i16,
        right_permille: i16,
        servo_us: u16,
    },
}
impl GroundAction {
    pub fn valid(&self) -> bool {
        match self {
            Self::SpeedSteering {
                speed_mps,
                steering_rad,
            } => speed_mps.is_finite() && steering_rad.is_finite(),
            Self::RawActuators {
                left_permille,
                right_permille,
                servo_us,
            } => {
                (-1000..=1000).contains(left_permille)
                    && (-1000..=1000).contains(right_permille)
                    && (*servo_us == 0 || (500..=2500).contains(servo_us))
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Candidate {
    #[serde(default)]
    pub model_revision: Option<String>,
    pub source: String,
    pub observation_id: u64,
    pub origin_ns: u64,
    pub valid_until_ns: u64,
    pub authority_generation: u64,
    pub sequence: u64,
    pub shadow: bool,
    pub action: GroundAction,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SelectedAction {
    pub candidate: Candidate,
    pub decision_ns: u64,
    pub stage: xiaobots_data::ActionStage,
    pub evidence_ns: u64,
    #[serde(default)]
    pub candidate_message_id: Option<xiaobots_runtime::MessageId>,
    #[serde(default)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct OperatorState {
    #[serde(default)]
    pub error: Option<String>,
    pub healthy: bool,
    pub fresh: bool,
    pub neutral: bool,
    pub deadman: bool,
    pub rising: bool,
    pub arm: bool,
    pub arm_sequence: u64,
    pub reset: bool,
    pub quit: bool,
    pub speed_mps: f64,
    pub steering_rad: f64,
    pub throttle: f64,
    pub steering: f64,
    /// Retained across latest-value replacement; a release/repress cannot vanish.
    pub release_generation: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Authority {
    pub generation: u64,
    pub selected_source: String,
    pub armed: bool,
    pub reason: String,
}

/// Final source/expiry checks are reusable independently of a physical adapter.
pub struct AuthorityGate {
    state: Authority,
    last_sequence: u64,
    last_release: u64,
    last_arm_attempt: u64,
}
impl AuthorityGate {
    pub fn new(source: impl Into<String>) -> Self {
        Self {
            state: Authority {
                generation: 1,
                selected_source: source.into(),
                armed: false,
                reason: "startup disarmed".into(),
            },
            last_sequence: 0,
            last_release: 0,
            last_arm_attempt: 0,
        }
    }
    pub fn state(&self) -> &Authority {
        &self.state
    }
    pub fn disarm(&mut self, reason: impl Into<String>) {
        self.state.armed = false;
        // Exhaustion fails closed: no later arm is permitted.
        self.state.generation = self.state.generation.saturating_add(1);
        self.state.reason = reason.into();
        self.last_sequence = 0;
    }
    pub fn select(&mut self, source: impl Into<String>) {
        self.disarm("source changed; explicit rearm required");
        self.state.selected_source = source.into();
    }
    pub fn supervise(&mut self, operator: &OperatorState) {
        if operator.release_generation != self.last_release {
            self.last_release = operator.release_generation;
            self.last_arm_attempt = operator.arm_sequence;
            self.disarm("deadman release generation changed");
            return;
        }
        let new_arm = operator.arm && operator.arm_sequence > self.last_arm_attempt;
        self.last_arm_attempt = self.last_arm_attempt.max(operator.arm_sequence);
        if self.state.armed
            && (!operator.healthy || !operator.fresh || !operator.deadman || operator.quit)
        {
            self.disarm("operator unavailable or released");
        } else if !self.state.armed
            && self.state.generation != u64::MAX
            && operator.healthy
            && operator.fresh
            && operator.neutral
            && operator.deadman
            && !operator.quit
            && new_arm
        {
            self.state.armed = true;
            self.state.reason = "explicit neutral arm".into();
        }
    }
    pub fn accept(&mut self, candidate: &Candidate, now_ns: u64) -> bool {
        let valid = self.state.armed
            && !candidate.shadow
            && candidate.source == self.state.selected_source
            && candidate.authority_generation == self.state.generation
            && candidate.sequence > self.last_sequence
            && candidate.origin_ns <= now_ns
            && now_ns < candidate.valid_until_ns
            && candidate.action.valid();
        if valid {
            self.last_sequence = candidate.sequence;
        }
        valid
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn operator() -> OperatorState {
        OperatorState {
            healthy: true,
            fresh: true,
            neutral: true,
            deadman: true,
            arm: true,
            arm_sequence: 1,
            ..Default::default()
        }
    }
    fn candidate(generation: u64) -> Candidate {
        Candidate {
            model_revision: None,
            source: "human".into(),
            observation_id: 1,
            origin_ns: 10,
            valid_until_ns: 100,
            authority_generation: generation,
            sequence: 1,
            shadow: false,
            action: GroundAction::SpeedSteering {
                speed_mps: 0.1,
                steering_rad: 0.0,
            },
        }
    }
    #[test]
    fn shadow_stale_replayed_and_previous_authority_are_rejected() {
        let mut g = AuthorityGate::new("human");
        g.supervise(&operator());
        let mut c = candidate(g.state().generation);
        c.shadow = true;
        assert!(!g.accept(&c, 20));
        c.shadow = false;
        assert!(!g.accept(&c, 100));
        assert!(g.accept(&c, 20));
        assert!(!g.accept(&c, 21));
        g.select("model");
        g.supervise(&operator());
        c.source = "model".into();
        c.sequence = 2;
        assert!(!g.accept(&c, 22));
    }
    #[test]
    fn release_then_repress_cannot_disappear_in_latest_mailbox() {
        let mut g = AuthorityGate::new("human");
        let mut o = operator();
        g.supervise(&o);
        let previous = g.state().generation;
        o.release_generation = 1;
        g.supervise(&o);
        assert!(!g.state().armed);
        assert!(g.state().generation > previous);
        assert!(!g.accept(&candidate(previous), 20));
        g.supervise(&o);
        assert!(!g.state().armed);
        o.arm_sequence = 2;
        g.supervise(&o);
        assert!(g.state().armed);
    }
}
