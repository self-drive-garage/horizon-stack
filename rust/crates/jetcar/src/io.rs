//! Safe operating-system adapters. Construction is the only device-opening operation.
//! Serial close clears exclusivity and never deliberately resets the MCU.
use crate::{link::ByteTransport, manual::normalize_controller_mac};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fd::OwnedFd,
    fs::{Mode, OFlags, open},
    io::Errno,
    termios::{self, ControlModes, OptionalActions, QueueSelector, SpecialCodeIndex},
};
use std::path::{Path, PathBuf};
pub struct SerialTransport {
    fd: OwnedFd,
}
impl SerialTransport {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let fd = open(
            path.as_ref(),
            OFlags::RDWR | OFlags::NOCTTY | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|e| format!("open serial: {e}"))?;
        termios::ioctl_tiocexcl(&fd).map_err(|e| format!("exclusive serial: {e}"))?;
        let transport = Self { fd }; // Drop releases exclusivity if any subsequent setup fails.
        let mut settings =
            termios::tcgetattr(&transport.fd).map_err(|e| format!("serial attributes: {e}"))?;
        settings.make_raw();
        settings.set_speed(115200).map_err(|e| e.to_string())?;
        settings
            .control_modes
            .insert(ControlModes::CLOCAL | ControlModes::CREAD);
        settings
            .control_modes
            .remove(ControlModes::CRTSCTS | ControlModes::HUPCL);
        settings.special_codes[SpecialCodeIndex::VMIN] = 0;
        settings.special_codes[SpecialCodeIndex::VTIME] = 0;
        termios::tcsetattr(&transport.fd, OptionalActions::Now, &settings)
            .map_err(|e| format!("configure serial: {e}"))?;
        termios::tcflush(&transport.fd, QueueSelector::IOFlush)
            .map_err(|e| format!("flush serial: {e}"))?;
        Ok(transport)
    }
}
impl Drop for SerialTransport {
    fn drop(&mut self) {
        let _ = termios::ioctl_tiocnxcl(&self.fd);
    }
}
fn io_count(result: Result<usize, Errno>) -> Result<usize, String> {
    match result {
        Ok(n) => Ok(n),
        Err(Errno::AGAIN | Errno::INTR) => Ok(0),
        Err(e) => Err(e.to_string()),
    }
}
fn ready(fd: &impl std::os::fd::AsFd) -> Result<bool, String> {
    let mut fds = [PollFd::new(fd, PollFlags::IN)];
    match poll(
        &mut fds,
        Some(&Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        }),
    ) {
        Ok(_) => {}
        Err(Errno::INTR) => return Ok(false),
        Err(e) => return Err(format!("poll: {e}")),
    }
    if fds[0]
        .revents()
        .intersects(PollFlags::HUP | PollFlags::ERR | PollFlags::NVAL)
    {
        return Err("device disconnected".into());
    }
    Ok(fds[0].revents().contains(PollFlags::IN))
}
impl ByteTransport for SerialTransport {
    fn read(&mut self, bytes: &mut [u8]) -> Result<usize, String> {
        if !ready(&self.fd)? {
            return Ok(0);
        }
        io_count(rustix::io::read(&self.fd, bytes))
    }
    fn write(&mut self, bytes: &[u8]) -> Result<usize, String> {
        io_count(rustix::io::write(&self.fd, bytes))
    }
}
/// Nanoseconds from the OS monotonic clock, also selected for Linux evdev timestamps.
pub fn monotonic_ns() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
    (t.tv_sec as u64)
        .saturating_mul(1_000_000_000)
        .saturating_add(t.tv_nsec as u64)
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControllerDevices {
    pub gamepad: PathBuf,
    pub sensors: PathBuf,
    pub controller: String,
}
fn has_bit(text: &str, bit: usize) -> Result<bool, String> {
    let words: Vec<_> = text.split_whitespace().rev().collect();
    let index = bit / 64;
    if index >= words.len() {
        return Ok(false);
    }
    let word =
        u64::from_str_radix(words[index], 16).map_err(|_| "invalid sysfs capability bitmap")?;
    Ok(word & (1u64 << (bit % 64)) != 0)
}
/// Read-only sysfs discovery; this never opens an evdev or serial device.
/// Sysfs bitmaps use 64-bit words on the supported x86-64/ARM64 Linux hosts.
pub fn discover_controller(
    sysfs_root: impl AsRef<Path>,
    device_root: impl AsRef<Path>,
    controller: &str,
) -> Result<ControllerDevices, String> {
    let controller = normalize_controller_mac(controller)
        .ok_or("controller configuration requires a complete Bluetooth MAC")?;
    let mut gamepads = Vec::new();
    let mut sensors = Vec::new();
    for entry in std::fs::read_dir(sysfs_root).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let Some(number) = name.strip_prefix("event") else {
            continue;
        };
        if number.is_empty() || !number.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let dev = entry.path().join("device");
        let inspect = (|| -> Result<(), String> {
            let read =
                |name: &str| std::fs::read_to_string(dev.join(name)).map_err(|e| e.to_string());
            if read("uniq")?.trim().to_ascii_lowercase() != controller {
                return Ok(());
            }
            let id = |name: &str| -> Result<u32, String> {
                u32::from_str_radix(read(name)?.trim(), 16)
                    .map_err(|_| "invalid device identifier".into())
            };
            if (id("id/bustype")?, id("id/vendor")?, id("id/product")?) != (5, 0x054c, 0x0ce6) {
                return Ok(());
            }
            let key = read("capabilities/key")?;
            let axes = read("capabilities/abs")?;
            if has_bit(&key, 313)?
                && [0, 1, 3, 4]
                    .into_iter()
                    .all(|bit| has_bit(&axes, bit).unwrap_or(false))
            {
                gamepads.push(device_root.as_ref().join(name.as_ref()));
            }
            if has_bit(&read("capabilities/msc")?, 5)? {
                sensors.push(device_root.as_ref().join(name.as_ref()));
            }
            Ok(())
        })();
        // A disconnected device can disappear during enumeration. Do not hide malformed
        // matching metadata: missing files are treated as incomplete and fail below.
        if let Err(error) = inspect
            && dev.exists()
        {
            return Err(format!("incomplete controller metadata: {error}"));
        }
    }
    if gamepads.len() != 1 || sensors.len() != 1 || gamepads[0] == sensors[0] {
        return Err(format!(
            "expected one matching gamepad and motion sensor node; found {} / {}",
            gamepads.len(),
            sensors.len()
        ));
    }
    Ok(ControllerDevices {
        gamepad: gamepads.remove(0),
        sensors: sensors.remove(0),
        controller,
    })
}
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
pub use linux::{DualSenseInput, GamepadInput};
