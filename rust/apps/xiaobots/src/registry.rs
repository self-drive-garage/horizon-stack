//! Compiled component catalog; deployment documents supply all graph wiring.
use crate::{Result, contracts::*, deployment::*};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use xiaobots_data::ImagePayload;
use xiaobots_runtime::*;

pub fn id_string(id: &MessageId) -> String {
    format!("{}:{}:{}", id.topic, id.source, id.sequence)
}

pub fn topic<T: Send + Sync + 'static>(
    bus: &Bus,
    deployment: &Deployment,
    name: &str,
) -> Result<Topic<T>> {
    Ok(bus.topic(name, deployment.topic(name)?.delivery.clone())?)
}
pub fn input<T: Send + Sync + 'static>(
    bus: &Bus,
    d: &Deployment,
    c: &ComponentConfig,
    spec: &mut NodeSpec,
    port: &str,
    optional: bool,
) -> Result<Topic<T>> {
    let name = c.input(port)?;
    let mut p = PortSpec::new::<T>(port, name);
    if optional {
        p = p.optional();
    }
    spec.inputs.push(p);
    topic(bus, d, name)
}
pub fn output<T: Send + Sync + 'static>(
    bus: &Bus,
    d: &Deployment,
    c: &ComponentConfig,
    spec: &mut NodeSpec,
    port: &str,
) -> Result<Topic<T>> {
    let name = c.output(port)?;
    spec.outputs.push(PortSpec::new::<T>(port, name));
    topic(bus, d, name)
}

pub fn create_bus(deployment: &Deployment) -> Result<Bus> {
    let bus = Bus::new();
    for t in &deployment.topics {
        macro_rules! register {
            ($ty:ty) => {{
                bus.topic::<$ty>(&t.name, t.delivery.clone())?;
            }};
        }
        match t.message_type {
            MessageType::Image => register!(ImagePayload),
            MessageType::Observation => register!(Observation),
            MessageType::Scene => register!(Scene),
            MessageType::State => register!(StateEstimate),
            MessageType::Trajectory => register!(Trajectory),
            MessageType::Candidate => register!(Candidate),
            MessageType::Selected => register!(SelectedAction),
            MessageType::Operator => register!(OperatorState),
            MessageType::Authority => register!(Authority),
            MessageType::Json => register!(Value),
            MessageType::JetcarFeedback => register!(crate::robot::FeedbackMessage),
            MessageType::JetcarControl => register!(crate::robot::ControlMessage),
        }
    }
    Ok(bus)
}

/// Building the graph never opens hardware. Hardware factories explicitly open
/// devices on their first invocation; inspect/validate only uses these metadata.
pub fn build(deployment: &Deployment, clock: Arc<dyn Clock>) -> Result<Runtime> {
    deployment.validate()?;
    let bus = create_bus(deployment)?;
    let replay = if deployment.mode == ExecutionMode::Replay {
        let path = deployment
            .metadata
            .get("replay_session")
            .ok_or("replay requires a source session")?;
        Some(Arc::new(crate::replay::ReplaySession::open(
            std::path::Path::new(path),
            clock.now_ns(),
        )?))
    } else {
        None
    };
    let mut builder = RuntimeBuilder::new(bus.clone(), clock).name(&deployment.name);
    for group in &deployment.groups {
        builder = builder.group(group.clone());
    }
    for c in &deployment.components {
        builder = if c.component == "source.replay" {
            crate::replay::register(
                builder,
                &bus,
                deployment,
                c,
                replay
                    .clone()
                    .ok_or("recorded source without replay session")?,
            )?
        } else {
            register(builder, &bus, deployment, c)?
        };
    }
    let runtime = builder.build()?;
    for node in &runtime.graph().nodes {
        let config = deployment
            .components
            .iter()
            .find(|c| c.name == node.name)
            .ok_or("registered component missing configuration")?;
        for (configured, registered) in [
            (&config.inputs, &node.inputs),
            (&config.outputs, &node.outputs),
        ] {
            if configured.len() != registered.len()
                || registered
                    .iter()
                    .any(|p| configured.get(&p.name) != Some(&p.topic))
            {
                return Err(format!(
                    "{} declares ports not accepted by its component contract",
                    node.name
                )
                .into());
            }
        }
    }
    Ok(runtime)
}

fn register(
    mut builder: RuntimeBuilder,
    bus: &Bus,
    d: &Deployment,
    c: &ComponentConfig,
) -> Result<RuntimeBuilder> {
    if c.component == "source.v4l2" {
        return crate::camera_node::register(builder, bus, d, c);
    }
    if matches!(
        c.component.as_str(),
        "source.dualsense"
            | "source.gamepad"
            | "source.jetcar_synthetic"
            | "teleop.jetcar_manual"
            | "control.ackermann"
            | "gateway.jetcar_manual"
            | "gateway.jetcar_calibrated"
            | "hardware.jetcar_probe"
    ) {
        return crate::robot::register(builder, bus, d, c);
    }
    let mut spec = c.spec();
    match c.component.as_str() {
        "source.synthetic_image" => {
            if d.mode == ExecutionMode::Live {
                return Err("synthetic camera cannot impersonate a live sensor".into());
            }
            let out = output::<ImagePayload>(bus, d, c, &mut spec, "image")?;
            let width: u32 = c.parameter("width", 64)?;
            let height: u32 = c.parameter("height", 32)?;
            if width == 0 || height == 0 || u64::from(width) * u64::from(height) > 4_000_000 {
                return Err("invalid synthetic image size".into());
            }
            let sensor: String = c.parameter("sensor_id", c.name.clone())?;
            let mut sequence = 0u64;
            builder = builder.register(spec, move |ctx| {
                sequence = sequence.checked_add(1).ok_or("image sequence exhausted")?;
                let mut pixels = vec![0u8; width as usize * height as usize];
                let x = (sequence % u64::from(width)) as usize;
                for y in 0..height as usize {
                    pixels[y * width as usize + x] = 255;
                }
                let mut image = ImagePayload::new(
                    format!("{sensor}-{sequence}"),
                    &sensor,
                    width,
                    height,
                    "mono8",
                    pixels,
                );
                image.frame = format!("{sensor}_optical");
                image.calibration_revision = "synthetic-only".into();
                image.preprocessing_revision = "identity-mono8-v1".into();
                let mut stamp = Stamp::new(ctx.scheduled_ns, sequence);
                stamp.expires_at_ns = ctx.scheduled_ns.saturating_add(500_000_000);
                Ok(vec![Publication::new(&out, image, stamp)])
            });
        }
        "observation.assemble" => {
            let fallback: Vec<String> = if c.inputs.len() == 1 {
                c.inputs.keys().cloned().collect()
            } else {
                vec![]
            };
            let ports: Vec<String> = c.parameter("sensor_order", fallback)?;
            if ports.is_empty() {
                return Err("observation requires at least one sensor input".into());
            }
            let unique: std::collections::BTreeSet<_> = ports.iter().collect();
            if unique.len() != ports.len()
                || unique.len() != c.inputs.len()
                || ports.iter().any(|p| !c.inputs.contains_key(p))
            {
                return Err("sensor_order must name every bound sensor port exactly once".into());
            }
            for port in &ports {
                input::<ImagePayload>(bus, d, c, &mut spec, port, false)?;
            }
            let out = output::<Observation>(bus, d, c, &mut spec, "observation")?;
            let contract: String = c.parameter("contract", "ordered-images-v1".into())?;
            let instruction: Option<String> = c.parameter("instruction", None)?;
            let max_skew: u64 = c.parameter("max_skew_ns", 50_000_000)?;
            builder = builder.register(spec, move |ctx| {
                let mut images = Vec::new();
                let mut oldest = u64::MAX;
                let mut newest = 0;
                for port in &ports {
                    let image = ctx.input::<ImagePayload>(port)?;
                    if image
                        .capture_metadata
                        .get("capture_clock_mapped")
                        .is_some_and(|v| v != "true")
                    {
                        return Err(
                            "observation cannot use an image with an unmapped capture clock".into(),
                        );
                    }
                    let time = ctx
                        .input_stamp(port)
                        .ok_or("image timestamp absent")?
                        .source_time_ns;
                    oldest = oldest.min(time);
                    newest = newest.max(time);
                    images.push((*image).clone());
                }
                if newest.saturating_sub(oldest) > max_skew {
                    return Err("sensor capture skew exceeds observation contract".into());
                }
                let obs = Observation {
                    id: ctx.observation_id,
                    capture_ns: oldest,
                    images,
                    input_ids: ctx.input_ids().iter().map(id_string).collect(),
                    instruction: instruction.clone(),
                    contract: contract.clone(),
                };
                Ok(vec![Publication::new(&out, obs, ctx.output_stamp())])
            });
        }
        "perception.brightness_centroid" => {
            input::<Observation>(bus, d, c, &mut spec, "observation", false)?;
            let out = output::<Scene>(bus, d, c, &mut spec, "scene")?;
            builder = builder.register(spec, move |ctx| {
                let obs = ctx.input::<Observation>("observation")?;
                let img = obs.images.first().ok_or("empty observation")?;
                if img.encoding != "mono8"
                    || img.width == 0
                    || img.height == 0
                    || img.bytes.len() != img.width as usize * img.height as usize
                {
                    return Err(
                        "centroid demonstration requires exact mono8 image dimensions".into(),
                    );
                }
                let mut weighted = 0f64;
                let mut weight = 0f64;
                for (i, &v) in img.bytes.iter().enumerate() {
                    weighted += (i % img.width as usize) as f64 * f64::from(v);
                    weight += f64::from(v);
                }
                let center = if weight > 0.0 {
                    weighted / weight / f64::from(img.width) * 2.0 - 1.0
                } else {
                    0.0
                };
                let scene = Scene {
                    observation_id: obs.id,
                    normalized_bright_centroid: center,
                    confidence: weight / (img.bytes.len() as f64 * 255.0),
                };
                Ok(vec![Publication::new(&out, scene, ctx.output_stamp())])
            });
        }
        "state.synthetic" => {
            if d.mode == ExecutionMode::Live {
                return Err("synthetic state cannot impersonate live feedback".into());
            }
            input::<Observation>(bus, d, c, &mut spec, "observation", false)?;
            let out = output::<StateEstimate>(bus, d, c, &mut spec, "state")?;
            let speed: f64 = c.parameter("speed_mps", 0.0)?;
            if !speed.is_finite() {
                return Err("state speed must be finite".into());
            }
            builder = builder.register(spec, move |ctx| {
                Ok(vec![Publication::new(
                    &out,
                    StateEstimate {
                        speed_mps: speed,
                        valid: true,
                        evidence: "synthetic fixture".into(),
                    },
                    ctx.output_stamp(),
                )])
            });
        }
        "planning.centroid_demo" => {
            if d.mode == ExecutionMode::Live {
                return Err(
                    "centroid planning is a demonstration, not a live driving policy".into(),
                );
            }
            input::<Scene>(bus, d, c, &mut spec, "scene", false)?;
            input::<StateEstimate>(bus, d, c, &mut spec, "state", false)?;
            let out = output::<Trajectory>(bus, d, c, &mut spec, "trajectory")?;
            let source = c.name.clone();
            let speed: f64 = c.parameter("speed_mps", 0.3)?;
            if !speed.is_finite() || !(0.0..=1.0).contains(&speed) {
                return Err("demo speed must be within [0,1]".into());
            }
            builder = builder.register(spec, move |ctx| {
                let scene = ctx.input::<Scene>("scene")?;
                let state = ctx.input::<StateEstimate>("state")?;
                if !state.valid {
                    return Err("planner requires valid state".into());
                }
                let origin = ctx.output_stamp().source_time_ns;
                let points = (1..=6)
                    .map(|i| {
                        let t = f64::from(i) * 0.1;
                        Waypoint {
                            time_from_origin_ns: i as u64 * 100_000_000,
                            x_m: speed * t,
                            y_m: scene.normalized_bright_centroid * 0.05 * t,
                        }
                    })
                    .collect();
                Ok(vec![Publication::new(
                    &out,
                    Trajectory {
                        observation_id: ctx.observation_id,
                        origin_ns: origin,
                        valid_until_ns: origin.saturating_add(300_000_000),
                        frame: "ego_x_forward_y_left".into(),
                        points,
                        source: source.clone(),
                        model_revision: None,
                        shadow: false,
                    },
                    ctx.output_stamp(),
                )])
            });
        }
        "policy.fixture" => {
            input::<Observation>(bus, d, c, &mut spec, "observation", false)?;
            let out = output::<Candidate>(bus, d, c, &mut spec, "candidate")?;
            let source = c.name.clone();
            let shadow: bool = c.parameter("shadow", true)?;
            if !shadow && d.mode == ExecutionMode::Live {
                return Err("test policy cannot hold live actuator authority".into());
            }
            if c.inputs.contains_key("authority") {
                input::<Authority>(bus, d, c, &mut spec, "authority", true)?;
            } else if !shadow {
                return Err("active policy requires authority feedback".into());
            }
            let delay: u64 = c.parameter("work_ms", 0)?;
            let mut sequence = 0u64;
            builder = builder.register(spec, move |ctx| {
                let obs = ctx.input::<Observation>("observation")?;
                let authority = ctx.optional_input::<Authority>("authority")?;
                if !shadow && authority.is_none() {
                    return Ok(vec![]);
                }
                if delay > 0 {
                    std::thread::sleep(Duration::from_millis(delay));
                }
                sequence = sequence.checked_add(1).ok_or("policy sequence exhausted")?;
                let c = Candidate {
                    model_revision: Some("deterministic-fixture-v1".into()),
                    source: source.clone(),
                    observation_id: obs.id,
                    origin_ns: obs.capture_ns,
                    valid_until_ns: obs.capture_ns.saturating_add(200_000_000),
                    authority_generation: authority.map_or(0, |a| a.generation),
                    sequence,
                    shadow,
                    action: GroundAction::SpeedSteering {
                        speed_mps: 0.0,
                        steering_rad: 0.0,
                    },
                };
                Ok(vec![Publication::new(&out, c, ctx.output_stamp())])
            });
        }
        "control.trajectory_follower" => {
            input::<Trajectory>(bus, d, c, &mut spec, "trajectory", false)?;
            input::<Authority>(bus, d, c, &mut spec, "authority", true)?;
            let out = output::<Candidate>(bus, d, c, &mut spec, "candidate")?;
            let source = c.name.clone();
            let mut sequence = 0u64;
            builder = builder.register(spec, move |ctx| {
                let t = ctx.input::<Trajectory>("trajectory")?;
                let Some(authority) = ctx.optional_input::<Authority>("authority")? else {
                    return Ok(vec![]);
                };
                if t.frame != "ego_x_forward_y_left" || t.valid_until_ns <= ctx.now_ns() {
                    return Err("trajectory frame or validity mismatch".into());
                }
                let p = t.points.first().ok_or("trajectory empty")?;
                if p.time_from_origin_ns == 0 || !p.x_m.is_finite() || !p.y_m.is_finite() {
                    return Err("invalid waypoint".into());
                }
                sequence = sequence
                    .checked_add(1)
                    .ok_or("controller sequence exhausted")?;
                let c = Candidate {
                    model_revision: t.model_revision.clone(),
                    source: source.clone(),
                    observation_id: t.observation_id,
                    origin_ns: t.origin_ns,
                    valid_until_ns: t.valid_until_ns,
                    authority_generation: authority.generation,
                    sequence,
                    shadow: t.shadow,
                    action: GroundAction::SpeedSteering {
                        speed_mps: (p.x_m / (p.time_from_origin_ns as f64 * 1e-9)).clamp(-1.0, 1.0),
                        steering_rad: p.y_m.atan2(p.x_m).clamp(-0.4, 0.4),
                    },
                };
                Ok(vec![Publication::new(&out, c, ctx.output_stamp())])
            });
        }
        "source.synthetic_operator" => {
            if d.mode == ExecutionMode::Live {
                return Err("synthetic operator cannot enable live hardware".into());
            }
            let out = output::<OperatorState>(bus, d, c, &mut spec, "operator")?;
            let mut tick = 0u64;
            builder = builder.register(spec, move |ctx| {
                tick += 1;
                let o = OperatorState {
                    healthy: true,
                    fresh: true,
                    neutral: tick < 8,
                    deadman: tick >= 3,
                    rising: tick == 3,
                    arm: tick >= 3,
                    arm_sequence: u64::from(tick >= 3),
                    speed_mps: if tick >= 8 { 0.2 } else { 0.0 },
                    ..Default::default()
                };
                Ok(vec![Publication::new(
                    &out,
                    o,
                    Stamp::new(ctx.scheduled_ns, tick),
                )])
            });
        }
        "gateway.virtual" => {
            if d.mode == ExecutionMode::Live {
                return Err("virtual gateway is for simulation/replay only".into());
            }
            input::<Candidate>(bus, d, c, &mut spec, "candidate", true)?;
            input::<OperatorState>(bus, d, c, &mut spec, "operator", true)?;
            let authority = output::<Authority>(bus, d, c, &mut spec, "authority")?;
            let selected = output::<SelectedAction>(bus, d, c, &mut spec, "selected")?;
            let source: String = c.parameter("source", "controller".into())?;
            let mut gate = AuthorityGate::new(source);
            builder = builder.register(spec, move |ctx| {
                let operator = ctx
                    .optional_input::<OperatorState>("operator")?
                    .unwrap_or_default();
                gate.supervise(&operator);
                let mut pubs = vec![Publication::new(
                    &authority,
                    gate.state().clone(),
                    Stamp::new(ctx.now_ns(), ctx.invocation_id),
                )];
                if let Some(c) = ctx.optional_input::<Candidate>("candidate")?
                    && gate.accept(&c, ctx.now_ns())
                {
                    let decision_ns = ctx.now_ns();
                    let mut stamp = Stamp::new(decision_ns, c.observation_id);
                    stamp.authority_generation = c.authority_generation;
                    stamp.expires_at_ns = c.valid_until_ns;
                    pubs.push(Publication::new(
                        &selected,
                        SelectedAction {
                            candidate: (*c).clone(),
                            decision_ns,
                            evidence_ns: decision_ns,
                            stage: xiaobots_data::ActionStage::Selected,
                            candidate_message_id: ctx.input_id("candidate").cloned(),
                            command_id: None,
                        },
                        stamp,
                    ));
                }
                Ok(pubs)
            });
        }
        other => return Err(format!("unregistered component factory {other}").into()),
    }
    // A declaration cannot smuggle extra unwired ports past factory validation.
    Ok(builder)
}
