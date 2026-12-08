//! Bounded camera-only diagnostic; it imports no robot/actuator crate.
use std::{
    io, thread,
    time::{Duration, Instant},
};
use xiaobots_camera::{CameraConfig, CameraProfile, CameraReader};
fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let mut config = CameraConfig::new(args.get(1).map(String::as_str).unwrap_or("/dev/video0"));
    if args.get(2).is_some_and(|v| v == "arducam_b0388_r39_1080p") {
        config.profile = CameraProfile::ArducamB0388R39_1080p;
    } else if args.len() > 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unknown camera profile",
        ));
    }
    let profile = config.profile;
    let reader = CameraReader::start(config)?;
    println!("format: {:?}", reader.format());
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut count = 0;
    while count < 12 && Instant::now() < deadline {
        if let Some(frame) = reader.try_frame()? {
            println!(
                "frame sequence={} bytes={} timestamp={:?} clock={:?}",
                frame.driver_sequence,
                frame.bytes.len(),
                frame.driver_timestamp_ns(),
                frame.driver_clock
            );
            if count == 0
                && let Some(prefix) = args.get(3)
            {
                use std::io::Write;
                let mut file = std::fs::File::create_new(format!("{prefix}.raw"))?;
                file.write_all(&frame.bytes)?;
                file.sync_all()?;
                let metadata = std::fs::File::create_new(format!("{prefix}.json"))?;
                serde_json::to_writer_pretty(
                    metadata,
                    &serde_json::json!({"profile":profile,"frame":frame}),
                )
                .map_err(io::Error::other)?;
            }
            count += 1;
        } else {
            thread::sleep(Duration::from_millis(5));
        }
    }
    println!("final: {:?}", reader.stop()?);
    if count != 12 {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "did not receive twelve real camera frames",
        ));
    }
    Ok(())
}
