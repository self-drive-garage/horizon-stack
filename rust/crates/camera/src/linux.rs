use super::*;
use linux_video::{
    Device, Stream,
    types::{
        BufferType, CapabilityFlag, ContentType, CtrlType, Format, FourCc, In, Mmap, PixFormat,
    },
};
use nix::fcntl::{FcntlArg, OFlag, fcntl};
use nix::poll::{PollFd, PollFlags, poll};
use nix::sys::time::{TimeVal, TimeValLike};
use nix::time::{ClockId, clock_gettime};
use std::os::fd::AsRawFd;
use std::thread;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub(super) fn start(config: CameraConfig) -> io::Result<CameraReader> {
    let (tx, frames) = mpsc::sync_channel(config.queue_capacity);
    let (ready_tx, ready) = mpsc::sync_channel(1);
    let (done_tx, done) = mpsc::channel();
    let state = Arc::new(State::default());
    let worker_state = state.clone();
    let worker_config = config.clone();
    let worker = thread::Builder::new()
        .name("xiaobots-camera".into())
        .spawn(move || {
            if let Err(error) = run(&worker_config, &worker_state, tx, &ready_tx) {
                worker_state.fail(&error);
                let _ = ready_tx.try_send(Err(error.to_string()));
            }
            worker_state.finished.store(true, SeqCst);
            let _ = done_tx.send(());
        })?;
    let format = match ready.recv_timeout(config.startup_timeout) {
        Ok(Ok(format)) => format,
        Ok(Err(error)) => {
            state.stop.store(true, SeqCst);
            // The worker has finished initialization/cleanup before reporting
            // this error. Still keep the caller's stop bound for abnormal exits.
            if done.recv_timeout(config.stop_timeout).is_ok() {
                let _ = worker.join();
            }
            return Err(io::Error::other(error));
        }
        Err(error) => {
            state.stop.store(true, SeqCst);
            drop(worker);
            return Err(io::Error::new(
                ErrorKind::TimedOut,
                format!("camera initialization did not complete: {error}"),
            ));
        }
    };
    Ok(CameraReader {
        format,
        frames,
        done,
        state,
        worker: Some(worker),
        stop_timeout: config.stop_timeout,
    })
}

struct Source {
    device: Device,
    stream: Stream<In, Mmap>,
    format: CameraFormat,
}
impl Source {
    fn open(config: &CameraConfig) -> io::Result<Self> {
        let device = Device::open(&config.device)?;
        // Stream clones the descriptor, so the shared open-file description
        // retains O_NONBLOCK. DQBUF then returns EAGAIN instead of sleeping.
        let current = OFlag::from_bits_truncate(fcntl(device.as_raw_fd(), FcntlArg::F_GETFL)?);
        fcntl(
            device.as_raw_fd(),
            FcntlArg::F_SETFL(current | OFlag::O_NONBLOCK),
        )?;
        let capabilities = device.capabilities()?;
        let flags = if capabilities
            .capabilities()
            .contains(CapabilityFlag::DeviceCaps)
        {
            capabilities.device_capabilities()
        } else {
            capabilities.capabilities()
        };
        if !flags.contains(CapabilityFlag::VideoCapture)
            || !flags.contains(CapabilityFlag::Streaming)
        {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                "single-planar V4L2 streaming capture is required",
            ));
        }
        if config.profile == CameraProfile::ArducamB0388R39_1080p {
            if !capabilities.card().to_ascii_lowercase().contains("imx519") {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    "B0388 profile requires an IMX519 device",
                ));
            }
            configure_b0388(&device)?;
        }
        let raw = device.format(BufferType::VideoCapture)?;
        let pixel = raw.try_ref::<PixFormat>().ok_or_else(|| {
            io::Error::new(ErrorKind::Unsupported, "unsupported V4L2 format layout")
        })?;
        if pixel.width() == 0
            || pixel.height() == 0
            || pixel.size_image() == 0
            || pixel.size_image() as usize > config.max_frame_bytes
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "camera format exceeds configured frame bound",
            ));
        }
        let code = pixel.pixel_format() as u32;
        let format = CameraFormat {
            width: pixel.width(),
            height: pixel.height(),
            fourcc: String::from_utf8_lossy(&code.to_le_bytes()).into_owned(),
            fourcc_code: code,
            bytes_per_line: pixel.bytes_per_line(),
            size_image: pixel.size_image(),
            field: pixel.field().to_string(),
            color_space: pixel.color_space().to_string(),
            driver: capabilities.driver().into(),
            card: capabilities.card().into(),
            bus: capabilities.bus().into(),
        };
        let stream = device.stream::<In, Mmap>(ContentType::Video, config.driver_buffers)?;
        Ok(Self {
            device,
            stream,
            format,
        })
    }
    fn next(&self, max_frame_bytes: usize) -> io::Result<CapturedFrame> {
        let reference = self.stream.next()?;
        let buffer = reference.lock();
        let received = clock_gettime(ClockId::CLOCK_MONOTONIC)?.num_nanoseconds();
        let received = u64::try_from(received)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "negative host monotonic clock"))?;
        let unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_nanos();
        let unix = u64::try_from(unix)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "host unix clock out of range"))?;
        let flags = buffer.flags().bits();
        if flags & 0x40 != 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "V4L2 driver marked frame corrupt",
            ));
        }
        // Validate before invoking the dependency's safe slice accessor, whose
        // internal unsafe code trusts the driver's bytes_used value.
        if buffer.is_empty() || buffer.len() > buffer.capacity() || buffer.len() > max_frame_bytes {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid V4L2 buffer size",
            ));
        }
        let timestamp: TimeVal = buffer.timestamp();
        let frame = CapturedFrame {
            format: self.format.clone(),
            driver_sequence: buffer.sequence(),
            driver_timestamp_seconds: timestamp.tv_sec(),
            driver_timestamp_microseconds: timestamp.tv_usec(),
            driver_clock: match flags & 0xe000 {
                0x2000 => DriverClock::Monotonic,
                0x4000 => DriverClock::Copied,
                _ => DriverClock::Unknown,
            },
            timestamp_source: match flags & 0x70000 {
                0 => TimestampSource::EndOfFrame,
                0x10000 => TimestampSource::StartOfExposure,
                _ => TimestampSource::Unknown,
            },
            driver_flags: flags,
            host_receive_monotonic_ns: received,
            host_receive_unix_ns: unix,
            bytes_used: buffer.len(),
            bytes: Arc::from(buffer.as_ref()),
        };
        Ok(frame)
    }
    fn wait(&self, interval: Duration) -> io::Result<()> {
        let mut fds = [PollFd::new(
            self.device.as_raw_fd(),
            PollFlags::POLLIN | PollFlags::POLLPRI,
        )];
        let millis = i32::try_from(interval.as_millis()).unwrap_or(100).max(1);
        match poll(&mut fds, millis) {
            Ok(_) => {
                if fds[0]
                    .revents()
                    .unwrap_or(PollFlags::empty())
                    .intersects(PollFlags::POLLERR | PollFlags::POLLHUP | PollFlags::POLLNVAL)
                {
                    return Err(io::Error::other("V4L2 device poll failure/disconnect"));
                }
                Ok(())
            }
            Err(nix::errno::Errno::EINTR) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

/// This ordering is part of the verified sensor contract: mode controls,
/// then format, then rate/exposure/gain. It is not a generic sensor default.
fn configure_b0388(device: &Device) -> io::Result<()> {
    set_scalar(device, 0x009a2008, "sensor_mode", 2)?;
    set_scalar(device, 0x009a2064, "bypass_mode", 0)?;
    set_scalar(device, 0x009a2065, "override_enable", 1)?;
    let fourcc = FourCc::try_from("RG10")
        .map_err(|e| io::Error::new(ErrorKind::InvalidInput, e.to_string()))?;
    let mut pixel = PixFormat::from(fourcc);
    pixel.set_width(1920);
    pixel.set_height(1080);
    let mut format = Format::new(BufferType::VideoCapture, pixel)
        .ok_or_else(|| io::Error::other("invalid capture format type"))?;
    device.set_format(&mut format)?;
    let actual = format
        .try_ref::<PixFormat>()
        .ok_or_else(|| io::Error::other("driver returned incompatible format"))?;
    if actual.width() != 1920 || actual.height() != 1080 || actual.pixel_format() != fourcc {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "driver did not accept B0388 1080p RG10 profile",
        ));
    }
    set_scalar(device, 0x009a200b, "frame_rate", 60_000_000)?;
    set_scalar(device, 0x009a200a, "exposure", 10_000)?;
    set_scalar(device, 0x009a2009, "gain", 32)?;
    Ok(())
}
fn set_scalar(device: &Device, id: u32, name: &str, requested: i64) -> io::Result<()> {
    let control = device.control(id)?;
    let normalized = control.name().to_ascii_lowercase().replace(' ', "_");
    let aligned = control.step() == 0
        || (i128::from(requested) - i128::from(control.min())) % i128::from(control.step()) == 0;
    if normalized != name || requested < control.min() || requested > control.max() || !aligned {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "unsupported camera control {name}={requested}: name={:?}, range={}..={}",
                control.name(),
                control.min(),
                control.max()
            ),
        ));
    }
    let kind = match control.type_() {
        CtrlType::Integer64 => super::controls::ScalarKind::I64,
        CtrlType::IntegerMenu | CtrlType::Menu => super::controls::ScalarKind::U32,
        _ => {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                format!("unsupported scalar type for {name}"),
            ));
        }
    };
    let actual = super::controls::set_and_get(device.as_raw_fd(), id, kind, requested)?;
    if actual != requested {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("camera control {name} readback {actual}, requested {requested}"),
        ));
    }
    Ok(())
}

fn run(
    config: &CameraConfig,
    state: &State,
    frames: mpsc::SyncSender<CapturedFrame>,
    ready: &mpsc::SyncSender<std::result::Result<CameraFormat, String>>,
) -> io::Result<()> {
    let source = Source::open(config)?;
    if state.stop.load(SeqCst) {
        return Ok(());
    }
    // Prime QBUF/STREAMON before readiness; the nonblocking DQBUF may legitimately
    // return EAGAIN before the first image arrives.
    let first = match source.next(config.max_frame_bytes) {
        Ok(frame) => Some(frame),
        Err(error) if error.kind() == ErrorKind::WouldBlock => None,
        Err(error) => return Err(error),
    };
    ready
        .send(Ok(source.format.clone()))
        .map_err(|_| io::Error::other("camera startup receiver closed"))?;
    let mut last_frame = Instant::now();
    let mut previous_sequence = None;
    if let Some(frame) = first {
        deliver(frame, &frames, state, &mut previous_sequence)?;
    }
    while !state.stop.load(SeqCst) {
        match source.next(config.max_frame_bytes) {
            Ok(frame) => {
                last_frame = Instant::now();
                deliver(frame, &frames, state, &mut previous_sequence)?;
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                source.wait(config.poll_interval)?
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) if error.kind() == ErrorKind::InvalidData => {
                state.invalid_frames.fetch_add(1, SeqCst);
            }
            Err(error) => return Err(error),
        }
        if last_frame.elapsed() > config.frame_timeout {
            return Err(io::Error::new(
                ErrorKind::TimedOut,
                "V4L2 capture stopped producing valid frames",
            ));
        }
    }
    Ok(())
}
fn deliver(
    frame: CapturedFrame,
    frames: &mpsc::SyncSender<CapturedFrame>,
    state: &State,
    previous: &mut Option<u32>,
) -> io::Result<()> {
    if let Some(sequence) = *previous {
        let delta = frame.driver_sequence.wrapping_sub(sequence);
        if delta > 1 && delta < u32::MAX / 2 {
            state
                .driver_sequence_gaps
                .fetch_add(u64::from(delta - 1), SeqCst);
        }
    }
    *previous = Some(frame.driver_sequence);
    state.captured.fetch_add(1, SeqCst);
    match frames.try_send(frame) {
        Ok(()) => Ok(()),
        Err(mpsc::TrySendError::Full(_)) => {
            state.dropped_queue.fetch_add(1, SeqCst);
            Ok(())
        }
        Err(mpsc::TrySendError::Disconnected(_)) => Err(io::Error::new(
            ErrorKind::BrokenPipe,
            "camera consumer closed",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn no_device_is_an_error_not_a_synthetic_frame() {
        let result = CameraReader::start(CameraConfig::new("/dev/xiaobots-nonexistent-camera"));
        assert!(result.is_err());
    }
}
