use xiaobots_jetcar::{input::*, io::discover_controller};
#[cfg(target_os = "linux")]
use xiaobots_jetcar::{io::SerialTransport, link::ByteTransport};
#[test]
fn axis_bounds_deadzone_inversion_and_held_startup_edges() {
    let a = AxisState {
        value: 128,
        minimum: 0,
        maximum: 255,
    };
    assert_eq!(normalized_axis(a, 0.12, false).unwrap(), 0.0);
    assert_eq!(
        normalized_axis(AxisState { value: 255, ..a }, 0.12, true).unwrap(),
        -1.0
    );
    assert!(normalized_axis(AxisState { maximum: 0, ..a }, 0.12, false).is_err());
    let mut edge = ButtonEdges::default();
    assert!(!edge.sample(0.0, 0.0, true, true, true).arm);
    edge.sample(0.0, 0.0, true, false, false);
    let sample = edge.sample(0.0, 0.0, true, true, true);
    assert!(sample.arm && sample.reset);
    assert!(!edge.sample(0.0, 0.0, true, true, true).arm);
}
#[test]
fn report_freshness_uses_changing_device_stamp_and_original_event_time() {
    let mut f = ReportFreshness::default();
    f.observe(1, 1_000_000_000, 1_010_000_000).unwrap();
    assert!(!f.fresh(1_010_000_000));
    f.observe(2, 1_020_000_000, 1_030_000_000).unwrap();
    assert!(f.fresh(1_030_000_000));
    f.observe(2, 1_090_000_000, 1_090_000_000).unwrap();
    assert!(!f.fresh(1_120_000_000));
    assert_eq!(f.last_report_ns(), Some(1_020_000_000));
    assert!(f.observe(3, 1_120_000_001, 1_120_000_000).is_err());
    assert!(f.observe(3, 1_000_000_000, 1_120_000_000).is_err());
    f.observe(u32::MAX, 1_121_000_000, 1_121_000_000).unwrap();
    f.observe(0, 1_122_000_000, 1_122_000_000).unwrap();
    assert!(f.fresh(1_122_000_000));
}
fn device(root: &std::path::Path, event: &str, mac: &str, gamepad: bool, sensor: bool) {
    let p = root.join(event).join("device");
    std::fs::create_dir_all(p.join("id")).unwrap();
    std::fs::create_dir_all(p.join("capabilities")).unwrap();
    for (name, text) in [
        ("uniq", mac.to_owned()),
        ("id/bustype", "0005".into()),
        ("id/vendor", "054c".into()),
        ("id/product", "0ce6".into()),
        (
            "capabilities/key",
            if gamepad {
                "200000000000000 0 0 0 0"
            } else {
                "0"
            }
            .into(),
        ),
        ("capabilities/abs", if gamepad { "1b" } else { "0" }.into()),
        ("capabilities/msc", if sensor { "20" } else { "0" }.into()),
    ] {
        std::fs::write(p.join(name), text).unwrap();
    }
}
#[test]
fn discovery_matches_identity_and_refuses_ambiguous_nodes_without_opening_hardware() {
    let dir = tempfile::tempdir().unwrap();
    let mac = "AA:BB:CC:DD:EE:FF";
    device(dir.path(), "event5", mac, true, false);
    device(dir.path(), "event6", mac, false, true);
    let d = discover_controller(dir.path(), "/fake/dev/input", mac).unwrap();
    assert_eq!(
        d.gamepad,
        std::path::PathBuf::from("/fake/dev/input/event5")
    );
    assert_eq!(
        d.sensors,
        std::path::PathBuf::from("/fake/dev/input/event6")
    );
    assert_eq!(d.controller, "aa:bb:cc:dd:ee:ff");
    device(dir.path(), "event7", "00:11:22:33:44:55", true, false);
    assert!(discover_controller(dir.path(), "/fake/dev/input", mac).is_ok());
    device(dir.path(), "event8", mac, true, false);
    assert!(discover_controller(dir.path(), "/fake/dev/input", mac).is_err());
    assert!(discover_controller(dir.path(), "/fake/dev/input", "bad").is_err());
}
#[cfg(target_os = "linux")]
fn pty() -> (rustix::fd::OwnedFd, std::path::PathBuf) {
    use rustix::pty::*;
    use std::os::unix::ffi::OsStrExt;
    let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY | OpenptFlags::CLOEXEC).unwrap();
    rustix::fs::fcntl_setfl(&master, rustix::fs::OFlags::NONBLOCK).unwrap();
    grantpt(&master).unwrap();
    unlockpt(&master).unwrap();
    let name = ptsname(&master, Vec::new()).unwrap();
    let path = std::ffi::OsStr::from_bytes(name.to_bytes()).into();
    (master, path)
}
#[test]
#[cfg(target_os = "linux")]
fn serial_pty_raw_bytes_hangup_and_exclusive_release() {
    use rustix::{
        fs::{Mode, OFlags, open},
        termios::{self, ControlModes, OptionalActions},
    };
    let (master, path) = pty();
    let observer = open(
        &path,
        OFlags::RDWR | OFlags::NOCTTY | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .unwrap();
    let mut settings = termios::tcgetattr(&observer).unwrap();
    settings.control_modes.insert(ControlModes::HUPCL);
    termios::tcsetattr(&observer, OptionalActions::Now, &settings).unwrap();
    let mut transport = SerialTransport::open(&path).unwrap();
    assert!(
        !termios::tcgetattr(&observer)
            .unwrap()
            .control_modes
            .contains(ControlModes::HUPCL)
    );
    let payload = [0, 10, 13, 17, 19, 127, 128, 255];
    rustix::io::write(&master, &payload).unwrap();
    let mut received = [0; 8];
    let mut count = 0;
    for _ in 0..100 {
        count += transport.read(&mut received[count..]).unwrap();
        if count == 8 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert_eq!(received, payload);
    assert_eq!(transport.write(&payload).unwrap(), 8);
    let mut count = 0;
    for _ in 0..100 {
        match rustix::io::read(&master, &mut received[count..]) {
            Ok(n) => count += n,
            Err(rustix::io::Errno::AGAIN) => {}
            Err(e) => panic!("{e}"),
        }
        if count == 8 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert_eq!(received, payload);
    drop(transport);
    assert!(SerialTransport::open(&path).is_ok());
    let mut transport = SerialTransport::open(&path).unwrap();
    drop(master);
    assert!(transport.read(&mut received).is_err());
}
