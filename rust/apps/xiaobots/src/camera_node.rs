//! Sensor source adapter. Driver timestamps and Bayer layout remain explicit.
use crate::{
    Result,
    deployment::{ComponentConfig, Deployment, ExecutionMode},
    registry::output,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use xiaobots_camera::{
    CameraConfig, CameraProfile, CameraReader, CameraStats, CapturedFrame, DriverClock,
};
use xiaobots_data::ImagePayload;
use xiaobots_runtime::*;

#[derive(Default)]
struct SourceState {
    reader: Option<CameraReader>,
    failure: Option<String>,
}

fn status_value(
    stats: &CameraStats,
    sensor: &str,
    image_topic: &str,
    event: &str,
    error: Option<&str>,
) -> serde_json::Value {
    serde_json::json!({"schema":"xiaobots.camera-status.v1","sensor_id":sensor,"image_topic":image_topic,"event":event,
        "captured":stats.captured,"dropped_queue":stats.dropped_queue,"driver_sequence_gaps":stats.driver_sequence_gaps,
        "invalid_frames":stats.invalid_frames,"finished":stats.finished,
        "camera_dropped_total":stats.dropped_queue.saturating_add(stats.driver_sequence_gaps).saturating_add(stats.invalid_frames),
        "error":error.or(stats.error.as_deref())})
}

pub fn register(
    builder: RuntimeBuilder,
    bus: &Bus,
    d: &Deployment,
    c: &ComponentConfig,
) -> Result<RuntimeBuilder> {
    if d.mode != ExecutionMode::Live {
        return Err("V4L2 sensor is only allowed in live mode".into());
    }
    // Latest status makes final stop/error evidence available independently of
    // normal event consumers. Capture has its own lossy observer queue.
    if d.topic(c.output("status")?)?.delivery != DeliveryPolicy::Latest {
        return Err("V4L2 status output requires latest delivery".into());
    }
    let path: String = c.parameter("device", "/dev/video0".into())?;
    let sensor: String = c.parameter("sensor_id", c.name.clone())?;
    let calibration: String = c.parameter("calibration_revision", String::new())?;
    let mut config = CameraConfig::new(path);
    config.profile = c.parameter("profile", CameraProfile::PreserveCurrent)?;
    config.startup_timeout = Duration::from_millis(c.parameter("startup_timeout_ms", 5000u64)?);
    config.stop_timeout = Duration::from_millis(c.parameter("stop_timeout_ms", 500u64)?);
    let minimum_budget = config
        .startup_timeout
        .as_nanos()
        .saturating_add(100_000_000);
    if u128::from(c.timing.execution_budget_ns) < minimum_budget
        || c.timing.deadline_ns < c.timing.execution_budget_ns
    {
        return Err("V4L2 execution budget must cover startup_timeout_ms plus 100ms, with deadline at least that budget; use an isolated sensor group".into());
    }
    let mut spec = c.spec();
    let out = output::<ImagePayload>(bus, d, c, &mut spec, "image")?;
    let status = output::<serde_json::Value>(bus, d, c, &mut spec, "status")?;
    let image_topic = c.output("image")?.to_string();
    let shared = Arc::new(Mutex::new(SourceState::default()));
    let stop = shared.clone();
    let stop_status = status.clone();
    let stop_sensor = sensor.clone();
    let stop_topic = image_topic.clone();
    let lifecycle_source = format!("{}:lifecycle", c.name);
    let mut last_status: Option<serde_json::Value> = None;
    let mut last_status_ns = 0;
    Ok(builder.register_with_stop(
        spec,
        move |ctx| {
            let mut state = shared
                .lock()
                .map_err(|_| NodeError("camera state poisoned".into()))?;
            if state.reader.is_none() && state.failure.is_none() {
                match CameraReader::start(config.clone()) {
                    Ok(reader) => state.reader = Some(reader),
                    Err(error) => state.failure = Some(error.to_string()),
                }
            }
            let stats = state
                .reader
                .as_ref()
                .map(CameraReader::stats)
                .unwrap_or_default();
            let frame = match state
                .reader
                .as_ref()
                .map(CameraReader::try_frame)
                .transpose()
            {
                Ok(frame) => frame.flatten(),
                Err(error) => {
                    state.failure = Some(error.to_string());
                    None
                }
            };
            let now = ctx.now_ns();
            let mut pubs = Vec::new();
            let status_message = status_value(
                &stats,
                &sensor,
                &image_topic,
                "capture",
                state.failure.as_deref(),
            );
            if last_status.as_ref() != Some(&status_message)
                || now.saturating_sub(last_status_ns) >= 1_000_000_000
            {
                pubs.push(Publication::new(
                    &status,
                    status_message.clone(),
                    Stamp::new(now, ctx.invocation_id),
                ));
                last_status = Some(status_message);
                last_status_ns = now;
            }
            if let Some(frame) = frame {
                let (mut image, stamp) = image_record(
                    frame,
                    &sensor,
                    &calibration,
                    &stats,
                    now,
                    xiaobots_jetcar::io::monotonic_ns(),
                );
                apply_profile_metadata(&mut image, config.profile);
                pubs.push(Publication::new(&out, image, stamp));
            }
            Ok(pubs)
        },
        move || {
            let mut state = stop.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut stats = state
                .reader
                .as_ref()
                .map(CameraReader::stats)
                .unwrap_or_default();
            if let Some(reader) = state.reader.take() {
                match reader.stop() {
                    Ok(final_stats) => stats = final_stats,
                    Err(error) => state.failure = Some(error.to_string()),
                }
            }
            let value = status_value(
                &stats,
                &stop_sensor,
                &stop_topic,
                "lifecycle_stop",
                state.failure.as_deref(),
            );
            if let Err(error) = stop_status.publish(
                &lifecycle_source,
                Stamp::new(xiaobots_jetcar::io::monotonic_ns(), 0),
                value,
            ) {
                eprintln!("camera final status publication failed: {error}");
            }
        },
    ))
}

fn apply_profile_metadata(image: &mut ImagePayload, profile: CameraProfile) {
    if profile == CameraProfile::ArducamB0388R39_1080p {
        image.frame = "composite_uncalibrated".into();
        for (key, value) in [
            ("camera_profile", "arducam_b0388_r39_1080p"),
            ("composite_layout", "2x2"),
            ("physical_view_order", "unknown"),
            ("inter_camera_synchronization", "unverified"),
        ] {
            image.capture_metadata.insert(key.into(), value.into());
        }
    }
}

fn image_record(
    frame: CapturedFrame,
    sensor: &str,
    calibration: &str,
    stats: &CameraStats,
    runtime_now: u64,
    system_now: u64,
) -> (ImagePayload, Stamp) {
    let raw = frame.driver_timestamp_ns();
    let mapped = if frame.driver_clock == DriverClock::Monotonic {
        raw.and_then(|t| system_now.checked_sub(t))
            .and_then(|age| runtime_now.checked_sub(age))
    } else {
        None
    };
    let source = mapped.unwrap_or(runtime_now);
    // Arc cloning is constant time. Hashing and file/socket writes belong to
    // the recorder worker, not this scheduler callback.
    let mut image = ImagePayload::new(
        format!(
            "{sensor}-{}-{}",
            frame.driver_sequence, frame.host_receive_monotonic_ns
        ),
        sensor,
        frame.format.width,
        frame.format.height,
        &frame.format.fourcc,
        frame.bytes.clone(),
    );
    image.frame = format!("{sensor}_optical");
    image.row_stride_bytes = Some(frame.format.bytes_per_line);
    image.calibration_revision = calibration.into();
    image.preprocessing_revision = "raw-v4l2-identity-v1".into();
    image
        .capture_metadata
        .insert("driver_sequence".into(), frame.driver_sequence.to_string());
    image
        .capture_metadata
        .insert("driver_clock".into(), format!("{:?}", frame.driver_clock));
    image.capture_metadata.insert(
        "driver_timestamp_seconds".into(),
        frame.driver_timestamp_seconds.to_string(),
    );
    image.capture_metadata.insert(
        "driver_timestamp_microseconds".into(),
        frame.driver_timestamp_microseconds.to_string(),
    );
    image
        .capture_metadata
        .insert("driver_flags".into(), frame.driver_flags.to_string());
    image.capture_metadata.insert(
        "timestamp_source".into(),
        format!("{:?}", frame.timestamp_source),
    );
    image.capture_metadata.insert(
        "host_receive_monotonic_ns".into(),
        frame.host_receive_monotonic_ns.to_string(),
    );
    image.capture_metadata.insert(
        "host_receive_unix_ns".into(),
        frame.host_receive_unix_ns.to_string(),
    );
    image
        .capture_metadata
        .insert("capture_clock_mapped".into(), mapped.is_some().to_string());
    image.capture_metadata.insert(
        "source_clock_domain".into(),
        if mapped.is_some() {
            "host_monotonic"
        } else {
            "unmapped_v4l2_clock"
        }
        .into(),
    );
    image
        .capture_metadata
        .insert("source_clock_ns".into(), raw.unwrap_or(0).to_string());
    image.capture_metadata.insert("mapping_method".into(),"same-host CLOCK_MONOTONIC offset sampled at publication; no inter-device synchronization claimed".into());
    image.capture_metadata.insert(
        "camera_dropped_total".into(),
        stats
            .dropped_queue
            .saturating_add(stats.driver_sequence_gaps)
            .saturating_add(stats.invalid_frames)
            .to_string(),
    );
    let mut stamp = Stamp::new(source, u64::from(frame.driver_sequence));
    stamp.expires_at_ns = source.saturating_add(1_000_000_000);
    (image, stamp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use xiaobots_camera::{CameraFormat, TimestampSource};
    #[test]
    fn image_conversion_keeps_bayer_bytes_and_unmapped_clock_evidence() {
        let bytes: Arc<[u8]> = vec![1, 2, 3, 4].into();
        let frame = CapturedFrame {
            format: CameraFormat {
                width: 2,
                height: 1,
                fourcc: "RG10".into(),
                fourcc_code: 0,
                bytes_per_line: 4,
                size_image: 4,
                field: "None".into(),
                color_space: "Raw".into(),
                driver: "fixture".into(),
                card: "fixture".into(),
                bus: "fixture".into(),
            },
            driver_sequence: 4,
            driver_timestamp_seconds: 2,
            driver_timestamp_microseconds: 3,
            driver_clock: DriverClock::Monotonic,
            timestamp_source: TimestampSource::StartOfExposure,
            driver_flags: 0,
            host_receive_monotonic_ns: 100,
            host_receive_unix_ns: 200,
            bytes_used: 4,
            bytes: bytes.clone(),
        };
        let (mut image, stamp) = image_record(
            frame,
            "front",
            "",
            &CameraStats {
                dropped_queue: 2,
                ..Default::default()
            },
            100,
            100,
        );
        assert!(Arc::ptr_eq(&image.bytes, &bytes));
        assert!(image.sha256.is_empty());
        assert_eq!(image.encoding, "RG10");
        assert_eq!(image.row_stride_bytes, Some(4));
        assert_eq!(
            image.capture_metadata["source_clock_domain"],
            "unmapped_v4l2_clock"
        );
        assert_eq!(image.capture_metadata["source_clock_ns"], "2000003000");
        assert_eq!(stamp.source_time_ns, 100);
        assert_eq!(image.capture_metadata["camera_dropped_total"], "2");
        apply_profile_metadata(&mut image, CameraProfile::ArducamB0388R39_1080p);
        assert_eq!(image.frame, "composite_uncalibrated");
        assert_eq!(image.capture_metadata["physical_view_order"], "unknown");
        assert!(image.calibration_revision.is_empty());
    }
}
