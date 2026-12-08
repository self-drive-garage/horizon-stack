use super::*;
use crate::{
    control::OperatorSample,
    input::{AxisState, ButtonEdges, GamepadMapping, ReportFreshness, normalized_axis},
    manual::ManualInput,
};
use evdev::{
    AbsoluteAxisCode, BusType, EventType, KeyCode, MiscCode, SynchronizationCode,
    raw_stream::RawDevice,
};
use std::time::UNIX_EPOCH;
// The upstream evdev crate lacks EVIOCSCLOCKID. This is the sole local unsafe boundary.
#[allow(unsafe_code)]
mod clock_ioctl {
    use std::os::fd::{AsFd, AsRawFd};
    nix::ioctl_write_ptr!(ev_set_clock, b'E', 0xa0, std::os::raw::c_int);
    pub(super) fn monotonic(fd: &impl AsFd) -> Result<(), String> {
        let clock: std::os::raw::c_int = nix::libc::CLOCK_MONOTONIC;
        // SAFETY: fd is borrowed and live for this synchronous call. `clock` is an
        // initialized, aligned c_int of the exact Linux EVIOCSCLOCKID payload size.
        // This write-pointer ioctl copies that integer and does not retain its pointer.
        unsafe { ev_set_clock(fd.as_fd().as_raw_fd(), &clock) }
            .map(|_| ())
            .map_err(|e| format!("cannot select monotonic evdev clock: {e}"))
    }
}
fn open_device(path: &Path) -> Result<RawDevice, String> {
    let fd = open(
        path,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|e| e.to_string())?;
    RawDevice::from_fd(fd).map_err(|e| e.to_string())
}
fn read_axes(device: &RawDevice) -> Result<[AxisState; 64], String> {
    let mut result = [AxisState {
        value: 0,
        minimum: 0,
        maximum: 0,
    }; 64];
    for (code, a) in device.get_absinfo().map_err(|e| e.to_string())? {
        result[code.0 as usize] = AxisState {
            value: a.value(),
            minimum: a.minimum(),
            maximum: a.maximum(),
        };
    }
    Ok(result)
}
/// Existing configurable/calibrated input semantics. Kernel state alone does not prove
/// Bluetooth freshness; use DualSenseInput for the commissioned wireless manual route.
pub struct GamepadInput {
    device: RawDevice,
    mapping: GamepadMapping,
    speed_limit: f64,
    steering_limit: f64,
    edges: ButtonEdges,
}
impl GamepadInput {
    pub fn open(
        path: impl AsRef<Path>,
        mapping: GamepadMapping,
        speed_limit: f64,
        steering_limit: f64,
    ) -> Result<Self, String> {
        mapping.validate()?;
        if !speed_limit.is_finite()
            || !steering_limit.is_finite()
            || speed_limit <= 0.0
            || steering_limit <= 0.0
        {
            return Err("invalid gamepad command limits".into());
        }
        let device = open_device(path.as_ref())?;
        for key in [
            mapping.deadman_button,
            mapping.arm_button,
            mapping.reset_button,
        ] {
            if !device
                .supported_keys()
                .is_some_and(|keys| keys.contains(KeyCode(key as u16)))
            {
                return Err("configured gamepad button absent".into());
            }
        }
        for code in [mapping.speed_axis, mapping.steering_axis] {
            if !device
                .supported_absolute_axes()
                .is_some_and(|axes| axes.contains(AbsoluteAxisCode(code as u16)))
            {
                return Err("configured gamepad axis absent".into());
            }
        }
        Ok(Self {
            device,
            mapping,
            speed_limit,
            steering_limit,
            edges: ButtonEdges::default(),
        })
    }
    pub fn poll(&mut self, _now_ns: u64) -> Result<OperatorSample, String> {
        let keys = self.device.get_key_state().map_err(|e| e.to_string())?;
        let axes = read_axes(&self.device)?;
        let m = &self.mapping;
        let speed = normalized_axis(axes[m.speed_axis as usize], m.deadzone, m.invert_speed)?
            * self.speed_limit;
        let steering = normalized_axis(
            axes[m.steering_axis as usize],
            m.deadzone,
            m.invert_steering,
        )? * self.steering_limit;
        Ok(self.edges.sample(
            speed,
            steering,
            keys.contains(KeyCode(m.deadman_button as u16)),
            keys.contains(KeyCode(m.arm_button as u16)),
            keys.contains(KeyCode(m.reset_button as u16)),
        ))
    }
}
pub struct DualSenseInput {
    gamepad: RawDevice,
    sensors: RawDevice,
    current_r2: bool,
    release_generation: u64,
    freshness: ReportFreshness,
}
impl DualSenseInput {
    pub fn open(
        gamepad: impl AsRef<Path>,
        sensors: impl AsRef<Path>,
        controller: &str,
    ) -> Result<Self, String> {
        let controller = normalize_controller_mac(controller).ok_or("invalid controller MAC")?;
        if gamepad.as_ref() == sensors.as_ref() {
            return Err("gamepad and sensors must be distinct nodes".into());
        }
        let gamepad = Self::open_matching(gamepad.as_ref(), &controller)?;
        let sensors = Self::open_matching(sensors.as_ref(), &controller)?;
        if !gamepad
            .supported_keys()
            .is_some_and(|k| k.contains(KeyCode::BTN_TR2))
        {
            return Err("gamepad lacks R2".into());
        }
        if !sensors
            .misc_properties()
            .is_some_and(|m| m.contains(MiscCode::MSC_TIMESTAMP))
        {
            return Err("matching motion sensors lack MSC_TIMESTAMP".into());
        }
        for axis in [0, 1, 3, 4] {
            if !gamepad
                .supported_absolute_axes()
                .is_some_and(|a| a.contains(AbsoluteAxisCode(axis)))
            {
                return Err("gamepad lacks required stick axes".into());
            }
        }
        let current_r2 = gamepad
            .get_key_state()
            .map_err(|e| e.to_string())?
            .contains(KeyCode::BTN_TR2);
        let reader = Self {
            gamepad,
            sensors,
            current_r2,
            release_generation: 0,
            freshness: ReportFreshness::default(),
        };
        reader.axes()?;
        Ok(reader)
    }
    fn open_matching(path: &Path, controller: &str) -> Result<RawDevice, String> {
        let device = open_device(path)?;
        let id = device.input_id();
        if id.bus_type() != BusType::BUS_BLUETOOTH
            || id.vendor() != 0x054c
            || id.product() != 0x0ce6
            || device
                .unique_name()
                .and_then(normalize_controller_mac)
                .as_deref()
                != Some(controller)
        {
            return Err("expected Bluetooth DualSense node matching configured controller".into());
        }
        clock_ioctl::monotonic(&device)?;
        Ok(device)
    }
    fn axes(&self) -> Result<(bool, f64, f64), String> {
        let axes = read_axes(&self.gamepad)?;
        let mut values = [0.0; 4];
        for (i, code) in [0, 1, 3, 4].into_iter().enumerate() {
            values[i] = normalized_axis(axes[code], 0.12, false)?;
        }
        Ok((values.iter().all(|v| *v == 0.0), -values[1], values[2]))
    }
    /// Original changing report event time in OS CLOCK_MONOTONIC, not poll time.
    pub fn last_report_ns(&self) -> Option<u64> {
        self.freshness.last_report_ns()
    }
    /// Advances on every observed R2 release, even if repressed within one batch.
    pub fn release_generation(&self) -> u64 {
        self.release_generation
    }
    pub fn read(&mut self) -> Result<ManualInput, String> {
        let mut rising = false;
        Self::drain(
            &mut self.gamepad,
            false,
            &mut self.current_r2,
            &mut rising,
            &mut self.release_generation,
            &mut self.freshness,
        )?;
        Self::drain(
            &mut self.sensors,
            true,
            &mut self.current_r2,
            &mut rising,
            &mut self.release_generation,
            &mut self.freshness,
        )?;
        let r2 = self
            .gamepad
            .get_key_state()
            .map_err(|e| e.to_string())?
            .contains(KeyCode::BTN_TR2);
        let (neutral, throttle, steering) = self.axes()?;
        Ok(ManualInput {
            healthy: true,
            fresh: self.freshness.fresh(monotonic_ns()),
            neutral,
            r2,
            rising: rising && r2,
            throttle,
            steering,
        })
    }
    fn drain(
        device: &mut RawDevice,
        sensors: bool,
        current_r2: &mut bool,
        rising: &mut bool,
        release_generation: &mut u64,
        freshness: &mut ReportFreshness,
    ) -> Result<(), String> {
        let mut total = 0;
        for _ in 0..16 {
            if !ready(device)? {
                return Ok(());
            }
            let events = match device.fetch_events() {
                Ok(e) => e,
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                    ) =>
                {
                    return Ok(());
                }
                Err(e) => return Err(e.to_string()),
            };
            let mut count = 0;
            for event in events {
                count += 1;
                total += 1;
                if total > 1024 {
                    return Err("controller event drain limit exceeded".into());
                }
                if event.event_type() == EventType::SYNCHRONIZATION
                    && event.code() == SynchronizationCode::SYN_DROPPED.0
                {
                    return Err("controller events dropped".into());
                }
                // evdev wraps the numeric timeval in SystemTime even after EVIOCSCLOCKID.
                // It is now a MONOTONIC offset; UNIX_EPOCH here only extracts its bits.
                let at = event
                    .timestamp()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| "invalid event timestamp")?;
                let ns = u64::try_from(at.as_nanos()).map_err(|_| "event timestamp overflow")?;
                let observed = monotonic_ns();
                ReportFreshness::validate_event_time(ns, observed)?;
                if sensors
                    && event.event_type() == EventType::MISC
                    && event.code() == MiscCode::MSC_TIMESTAMP.0
                {
                    freshness.observe(event.value() as u32, ns, observed)?;
                } else if !sensors
                    && event.event_type() == EventType::KEY
                    && event.code() == KeyCode::BTN_TR2.0
                    && matches!(event.value(), 0 | 1)
                {
                    if event.value() == 0 && *current_r2 {
                        *release_generation = release_generation
                            .checked_add(1)
                            .ok_or("input release generation exhausted")?;
                    }
                    *rising |= event.value() == 1 && !*current_r2;
                    *current_r2 = event.value() != 0;
                }
            }
            if count == 0 {
                return Err("controller event read returned EOF".into());
            }
        }
        Err("controller event drain limit exceeded".into())
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn clock_ioctl_rejects_non_input_fd() {
        let file = std::fs::File::open("/dev/null").unwrap();
        let error = super::clock_ioctl::monotonic(&file).unwrap_err();
        assert!(error.contains("monotonic evdev clock"));
    }
}
