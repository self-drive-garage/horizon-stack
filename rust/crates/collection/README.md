# Collection, replay and supervised action export

`xiaobots-data` owns recording and offline data preparation, independently of a
robot/controller. `RecorderProducer::try_record` moves owned metadata and shared
immutable image buffers into a bounded queue. Serialization, hashing, storage and
WebSocket publication run on the recorder worker. Overflow and oversize rejection
are counted; accepted records drain on `Recorder::finish`, even if producers still
exist. Finalization errors are returned and saved in an unsuccessful report.

`Recorder::start` creates a new directory and never appends to or overwrites a
session. A completed session contains `manifest.json`, uncompressed
`session.mcap`, and `report.json`. The report includes hashes of the MCAP and
manifest. Image bytes are separate binary MCAP messages; JSON records retain
payload identity/hash, sensor/frame, dimensions/encoding, exposure, capture time,
sequence, calibration and preprocessing revision. No base64 pixel representation
is used. A private Foxglove context streams the record topics via its SDK WebSocket
protocol when configured; network access is off by default. The MCAP writer has
explicit write/flush errors; live visualization remains a best-effort subscriber
and is not proof of durable recording or client delivery.

`Recorder::start_live(manifest, config)` requires a WebSocket binding and creates
no files. Its returned report counts processed records and has empty file hashes.
Both modes advertise `/xiaobots/binary_payloads` with encoding
`xiaobots.binary.v1`: a little-endian u32 payload-ID byte length, that UTF-8 ID,
then the unchanged raw bytes. This is the same framing used in MCAP. JSON image
records supply dimensions, source encoding, stride and hash; a custom consumer
must interpret raw Bayer data. This channel does not claim standard RGB rendering.
The recorder bounds both message count and the sum of conservative queued
record-size estimates (`max_queued_bytes`, default64 MiB). The active worker record
is additional, bounded by `max_record_bytes`; serialization buffers are also
outside the queue quota. Reservations are released on dequeue or failure, and
`peak_queued_bytes` reports their high-water mark. The SDK WebSocket backlog is
independently capped at four messages (or a smaller queue capacity) per client;
it is separate from the recorder byte quota and does not grow with queue capacity.

All clocks remain explicit. MCAP `publish_time` stores source time and `log_time`
stores receipt time, without pretending either is Unix time. The JSON envelope
records their domains, publication time, cycle identity and the exact consumed
message IDs. Action-stage envelopes retain the original decision candidate ID;
the separate invocation trace preserves later callback input snapshots. Original
candidate time, decision time and later transmission/acknowledgement evidence time
remain distinct. Source times can arrive out of order. The recording order is retained
by `Session::replay`; it exposes records only and owns no actuator capability.

`Session::open` verifies finalization, hashes, image references and message counts.
It reads an immutable snapshot into memory, so offline RAM use scales with session
size. It currently reads this crate's uncompressed format only. Record/queue size
and maximum topic count bound online retention; disk capacity and serialization
throughput must still be measured for each capture profile.

`export_sft` writes a new `examples.jsonl`, deduplicated binary `payloads/`, and a
versioned export manifest. Each example preserves session and ancestor identities,
manifest/MCAP hashes, graph/config/software/calibration/preprocessing revisions,
authority segment, input lineage, source timestamps and chosen label stage.
Contract sensor order is retained. Inputs must be captured, published **and
received** by decision time in a common clock domain; unsupported clock mappings
are excluded, never guessed. Required stream sequence/time gaps, missing images,
camera skew, stale windows, provenance mismatch and authority transitions exclude
examples with a named reason. Repeated authority heartbeats do not create new
segments; generation, source or armed-state changes do. A global recorder drop conservatively excludes all
examples from the session because an exact unaffected interval is not established.

Selected, transmitted and acknowledged command demands remain separate from
measured feedback. Shadow/candidate predictions cannot become demonstration labels.
Missing measured actions produce no measured examples. The first exporter is for
explicit low-level action fields with exact units/frame; it does not derive future
trajectories or instruction labels from joystick data. Synthetic tests verify the
pipeline mechanism, not physical label accuracy or trained-model quality.

Selected Foxglove features are `websocket` only, with default features disabled;
MCAP default features are also disabled. Native compression, C++ WebRTC, TLS and
GPU SDK paths are excluded. Normal Rust standard-library OS interfaces remain.

Run `cargo test -p xiaobots-data` from the Rust workspace. Tests include independent
MCAP inspection, a real TCP/WebSocket Foxglove subscription, binary-image plus
command export, queue pressure, late-arriving images, authority changes, missing
measurements, corruption and startup/finalization failures.
