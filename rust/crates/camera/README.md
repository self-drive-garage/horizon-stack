# Linux V4L2 capture

`CameraReader` owns a dedicated V4L2 streaming worker. The default
`CameraProfile::PreserveCurrent` uses the device's current single-planar format.
The explicit `ArducamB0388R39_1080p` profile configures an IMX519 device using the
verified B0388 sequence: sensor mode 2/bypass 0/override 1, then 1920x1080 RG10 format,
then frame-rate 60000000/exposure 10000/gain 32. It verifies control readback and
accepted format before streaming. These are sensor controls; the measured CamArray
composite output is about 30 fps. Configuration persists after stream shutdown.
Other devices must use their own validated configuration; no profile is inferred.

`try_frame` performs no device I/O and never waits for a frame. A bounded queue
drops new frames when full and reports that count. The caller owns accepted
immutable buffers and must release them or account for retention in its own
bounded queues. No camera path has actuator capability.

Frames retain exact FourCC, dimensions, stride, bytes used, driver sequence,
original timeval, timestamp flags/source and host receipt clocks. For example,
`RG10` remains Bayer RG10; no RGB, JPEG or calibrated observation is manufactured.
Unknown/copied driver timestamps remain unknown/copied. Mapping them into a
control clock requires separate measured evidence. Binary buffers can be moved
into `xiaobots-data::ImagePayload`; preserve stride and timestamp evidence in
record metadata or an adjacent per-frame source record.

The worker uses `O_NONBLOCK` and bounded `poll` intervals. A missing-frame timeout
fails the stream; startup and stop bound the caller's wait. Rust cannot forcibly
terminate a thread blocked inside a faulty kernel ioctl. A stop timeout explicitly
reports that the worker remains active while requested to stop. The actuator
shutdown path must never wait on camera success.

Defaults retain four driver buffers and at most two queued frames, each bounded
by 64 MiB. For a 4656×3496 RG10 configuration, each frame is about 32 MiB;
recorder bounds must be configured accordingly. This crate does not prove the
sustained disk/camera throughput of a capture profile.

The dependency is `linux-video = 0.1.1` with default features disabled. Its
`linux-video-core` dependency uses Rust ioctl/mmap wrappers through `nix` and libc,
without bindgen, C++ shims or external camera executables. Its internal unsafe
Linux ABI implementation remains a dependency trust boundary; this crate denies
unsafe except the narrowly scoped scalar-control syscall module. The dependency's
0.1.1 extended-control layout is incorrect on 64-bit Linux: `align(4)` does not
pack the union. `controls.rs` supplies the 20-byte kernel ABI with byte storage,
initialized requests and compile-time size/offset assertions; it never creates
unaligned Rust references. Query type/range/step and readback are validated.
On other operating systems startup returns `Unsupported`.

The application profile records the B0388 output as an uncalibrated 2x2 composite,
with physical view order unknown and inter-camera synchronization unverified.
It does not name the composite a calibrated front camera or create crops.

A camera-only probe is available via
`cargo run -p xiaobots-camera --example probe --release -- /dev/video0 arducam_b0388_r39_1080p`.
It requires 12 real frames and reports sequences/timestamps/drop counters. An
optional third argument is a new output-file prefix for the first raw frame and
JSON metadata; existing files are never overwritten. This example links no robot
or actuator package.


On the verified Jetson profile run, the driver marked timestamps monotonic but
its first timestamp was 27.087424270 seconds ahead of host monotonic receipt.
Read-only clock samples showed host MONOTONIC_RAW differed by approximately
0.363 seconds, and BOOTTIME matched MONOTONIC; neither established the driver's
clock mapping. The application preserves the raw timestamp and marks this
source clock unmapped. It does not infer a capture-time offset from arrival
latency. SFT excludes these real-camera observations until clock mapping and
calibration are separately established.
