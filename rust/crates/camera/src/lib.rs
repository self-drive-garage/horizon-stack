//! Bounded camera-only V4L2 image capture. Raw Bayer data remains raw Bayer data.
//! The camera worker never owns an actuator or invokes external executables.
#![deny(unsafe_code)]

#[cfg(target_os = "linux")]
mod controls;
#[cfg(target_os = "linux")]
mod linux;

use serde::{Deserialize, Serialize};
use std::io::{self, ErrorKind};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::Duration;

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CameraProfile {
    #[default]
    PreserveCurrent,
    /// Ordered IMX519 controls verified for the B0388 composite on Jetson R39.
    #[serde(rename = "arducam_b0388_r39_1080p")]
    ArducamB0388R39_1080p,
}

#[derive(Clone, Debug)]
pub struct CameraConfig {
    pub device: PathBuf,
    pub profile: CameraProfile,
    pub driver_buffers: usize,
    pub queue_capacity: usize,
    pub max_frame_bytes: usize,
    pub poll_interval: Duration,
    pub frame_timeout: Duration,
    pub startup_timeout: Duration,
    pub stop_timeout: Duration,
}
impl CameraConfig {
    pub fn new(device: impl Into<PathBuf>) -> Self {
        Self {
            device: device.into(),
            profile: CameraProfile::PreserveCurrent,
            driver_buffers: 4,
            queue_capacity: 2,
            max_frame_bytes: 64 * 1024 * 1024,
            poll_interval: Duration::from_millis(50),
            frame_timeout: Duration::from_secs(3),
            startup_timeout: Duration::from_secs(5),
            stop_timeout: Duration::from_secs(2),
        }
    }
    fn validate(&self) -> io::Result<()> {
        if self.driver_buffers < 2
            || self.driver_buffers > 32
            || self.queue_capacity == 0
            || self.max_frame_bytes == 0
            || self.poll_interval.is_zero()
            || self.poll_interval > Duration::from_millis(100)
            || self.frame_timeout < self.poll_interval
            || self.startup_timeout.is_zero()
            || self.stop_timeout.is_zero()
            || !self.device.is_absolute()
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid camera bounds/path/timeouts",
            ));
        }
        self.max_frame_bytes
            .checked_mul(self.driver_buffers + self.queue_capacity + 1)
            .ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidInput, "camera retention bound overflows")
            })?;
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CameraFormat {
    pub width: u32,
    pub height: u32,
    /// Exact V4L2 FourCC characters, e.g. RG10, not an invented RGB encoding.
    pub fourcc: String,
    pub fourcc_code: u32,
    pub bytes_per_line: u32,
    pub size_image: u32,
    pub field: String,
    pub color_space: String,
    pub driver: String,
    pub card: String,
    pub bus: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DriverClock {
    Monotonic,
    Copied,
    Unknown,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TimestampSource {
    EndOfFrame,
    StartOfExposure,
    Unknown,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CapturedFrame {
    pub format: CameraFormat,
    pub driver_sequence: u32,
    pub driver_timestamp_seconds: i64,
    pub driver_timestamp_microseconds: i64,
    pub driver_clock: DriverClock,
    pub timestamp_source: TimestampSource,
    pub driver_flags: u32,
    pub host_receive_monotonic_ns: u64,
    pub host_receive_unix_ns: u64,
    pub bytes_used: usize,
    #[serde(skip)]
    pub bytes: Arc<[u8]>,
}
impl CapturedFrame {
    /// Convert the original driver timeval, without changing its domain or
    /// substituting host receipt time. Invalid/negative times remain unknown.
    pub fn driver_timestamp_ns(&self) -> Option<u64> {
        if self.driver_timestamp_seconds < 0
            || !(0..1_000_000).contains(&self.driver_timestamp_microseconds)
        {
            return None;
        }
        (self.driver_timestamp_seconds as u64)
            .checked_mul(1_000_000_000)?
            .checked_add(self.driver_timestamp_microseconds as u64 * 1000)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CameraStats {
    pub captured: u64,
    pub dropped_queue: u64,
    pub driver_sequence_gaps: u64,
    pub invalid_frames: u64,
    pub finished: bool,
    pub error: Option<String>,
}
#[derive(Default)]
pub(crate) struct State {
    stop: AtomicBool,
    finished: AtomicBool,
    captured: AtomicU64,
    dropped_queue: AtomicU64,
    driver_sequence_gaps: AtomicU64,
    invalid_frames: AtomicU64,
    error: Mutex<Option<String>>,
}
impl State {
    fn stats(&self) -> CameraStats {
        CameraStats {
            captured: self.captured.load(SeqCst),
            dropped_queue: self.dropped_queue.load(SeqCst),
            driver_sequence_gaps: self.driver_sequence_gaps.load(SeqCst),
            invalid_frames: self.invalid_frames.load(SeqCst),
            finished: self.finished.load(SeqCst),
            error: self.error.lock().unwrap_or_else(|p| p.into_inner()).clone(),
        }
    }
    #[cfg(target_os = "linux")]
    fn fail(&self, error: impl ToString) {
        *self.error.lock().unwrap_or_else(|p| p.into_inner()) = Some(error.to_string());
    }
}

pub struct CameraReader {
    format: CameraFormat,
    frames: mpsc::Receiver<CapturedFrame>,
    done: mpsc::Receiver<()>,
    state: Arc<State>,
    worker: Option<JoinHandle<()>>,
    stop_timeout: Duration,
}
impl CameraReader {
    pub fn start(config: CameraConfig) -> io::Result<Self> {
        config.validate()?;
        #[cfg(target_os = "linux")]
        {
            linux::start(config)
        }
        #[cfg(not(target_os = "linux"))]
        {
            Err(io::Error::new(
                ErrorKind::Unsupported,
                "V4L2 capture requires Linux",
            ))
        }
    }
    pub fn format(&self) -> &CameraFormat {
        &self.format
    }
    /// No device I/O and no wait for a frame. Errors are reported after any
    /// already accepted frames have been delivered.
    pub fn try_frame(&self) -> io::Result<Option<CapturedFrame>> {
        match self.frames.try_recv() {
            Ok(frame) => Ok(Some(frame)),
            Err(mpsc::TryRecvError::Empty | mpsc::TryRecvError::Disconnected) => {
                if self.state.finished.load(SeqCst)
                    && let Some(error) = self.stats().error
                {
                    return Err(io::Error::other(error));
                }
                Ok(None)
            }
        }
    }
    pub fn stats(&self) -> CameraStats {
        self.state.stats()
    }
    /// Caller wait is bounded. A pathological kernel ioctl cannot be killed
    /// safely by Rust; timeout explicitly reports a detached stopping worker.
    pub fn stop(mut self) -> io::Result<CameraStats> {
        self.stop_inner()
    }
    fn stop_inner(&mut self) -> io::Result<CameraStats> {
        self.state.stop.store(true, SeqCst);
        if let Some(worker) = self.worker.take() {
            match self.done.recv_timeout(self.stop_timeout) {
                Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                    worker
                        .join()
                        .map_err(|_| io::Error::other("camera worker panicked"))?;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    drop(worker);
                    return Err(io::Error::new(
                        ErrorKind::TimedOut,
                        "camera worker did not stop; kernel I/O may still be active",
                    ));
                }
            }
        }
        Ok(self.stats())
    }
}
impl Drop for CameraReader {
    fn drop(&mut self) {
        if self.worker.is_some() {
            let _ = self.stop_inner();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn format() -> CameraFormat {
        CameraFormat {
            width: 2,
            height: 1,
            fourcc: "RG10".into(),
            fourcc_code: 0,
            bytes_per_line: 4,
            size_image: 4,
            field: "None".into(),
            color_space: "Raw".into(),
            driver: "test".into(),
            card: "test".into(),
            bus: "test".into(),
        }
    }
    fn frame() -> CapturedFrame {
        CapturedFrame {
            format: format(),
            driver_sequence: 7,
            driver_timestamp_seconds: 12,
            driver_timestamp_microseconds: 34,
            driver_clock: DriverClock::Monotonic,
            timestamp_source: TimestampSource::EndOfFrame,
            driver_flags: 0x2000,
            host_receive_monotonic_ns: 13_000_000_000,
            host_receive_unix_ns: 99,
            bytes_used: 4,
            bytes: vec![0, 1, 2, 3].into(),
        }
    }
    #[test]
    fn timestamps_and_bayer_payload_remain_driver_evidence() {
        let mut f = frame();
        assert_eq!(f.driver_timestamp_ns(), Some(12_000_034_000));
        assert_eq!(f.format.fourcc, "RG10");
        assert_eq!(&*f.bytes, &[0, 1, 2, 3]);
        f.driver_timestamp_microseconds = -1;
        assert_eq!(f.driver_timestamp_ns(), None);
        f.driver_timestamp_microseconds = 1_000_000;
        assert_eq!(f.driver_timestamp_ns(), None);
    }
    #[test]
    fn invalid_limits_fail_before_opening_device() {
        let mut config = CameraConfig::new("/dev/not-a-device");
        config.queue_capacity = 0;
        assert_eq!(
            CameraReader::start(config).err().unwrap().kind(),
            ErrorKind::InvalidInput
        );
    }
    #[test]
    fn buffered_frame_is_delivered_before_worker_error() {
        let (tx, rx) = mpsc::sync_channel(1);
        tx.send(frame()).unwrap();
        drop(tx);
        let (_done_tx, done) = mpsc::channel();
        let state = Arc::new(State::default());
        state.finished.store(true, SeqCst);
        *state.error.lock().unwrap() = Some("device disconnected".into());
        let reader = CameraReader {
            format: format(),
            frames: rx,
            done,
            state,
            worker: None,
            stop_timeout: Duration::from_millis(10),
        };
        assert!(reader.try_frame().unwrap().is_some());
        assert!(reader.try_frame().is_err());
    }
    #[test]
    fn stop_has_a_caller_deadline_when_worker_does_not_respond() {
        let (_tx, frames) = mpsc::sync_channel(1);
        let (done_tx, done) = mpsc::channel();
        let (release_tx, release) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let _ = release.recv_timeout(Duration::from_secs(1));
            let _ = done_tx.send(());
        });
        let reader = CameraReader {
            format: format(),
            frames,
            done,
            state: Arc::new(State::default()),
            worker: Some(worker),
            stop_timeout: Duration::from_millis(10),
        };
        let start = std::time::Instant::now();
        assert_eq!(reader.stop().unwrap_err().kind(), ErrorKind::TimedOut);
        assert!(start.elapsed() < Duration::from_millis(500));
        release_tx.send(()).unwrap();
    }
    #[cfg(not(target_os = "linux"))]
    #[test]
    fn unsupported_host_is_explicit() {
        assert_eq!(
            CameraReader::start(CameraConfig::new("/dev/video0"))
                .err()
                .unwrap()
                .kind(),
            ErrorKind::Unsupported
        );
    }
}
