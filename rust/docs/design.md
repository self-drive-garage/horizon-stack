# Runtime and data contracts

## Scheduling and messages

A deployment names compiled factories, typed topic bindings, groups, triggers,
input selection and timing. Validation rejects unknown factories, wrong types,
unconsumed port declarations, duplicate identities, invalid bounds and current
execution dependency cycles. Registration and inspection do not open devices.

Components own mutable state and run at most one invocation concurrently.
Groups have bounded queues and dedicated workers; independent groups can run in
parallel. Triggers are periodic, one input, or a set of inputs. Matching joins
require the same observation ID and expire incomplete joins. Delayed feedback
carries prior state between activations without introducing a synchronous wait
cycle. Periodic consumers may reuse a still-valid sample without refreshing its
origin timestamp.

Messages retain topic/source/sequence, observation identity, source time,
publication time, expiry and authority generation. Large immutable payloads use
`Arc`; message fan-out does not copy each image. Latest-value, bounded history and
critical ordered delivery are explicit policies. Critical overflow rejects the
publication and latches loss. Recorder observers have separate lossy queues and
cannot backpressure control subscribers. Retained release generations prevent a
deadman release/repress from disappearing in a latest-value mailbox.

Execution budget measures elapsed invocation time. Completion deadline also
includes queueing. Input age is checked against original source time. Late or
cancelled staged outputs are discarded, with per-node health and invocation
records. A cancellation token is cooperative; no arbitrary thread preemption is
claimed. Hardware gateways recheck cancellation and command expiry before I/O.
External side effects cannot be undone by discarding a later publication.

Shutdown stops admission, cancels invocations and dispatches independent bounded
stop hooks. A hook waits for its own in-flight invocation; it does not wait for
unrelated inference. Pending callbacks beyond shutdown's deadline are reported.
Record capture drains after runtime shutdown, then MCAP and manifest finalize.

## Command authority

Only the physical gateway owns the serial transport. Other nodes publish typed
candidates. Source identity, monotonic sequence, authority generation, original
observation age, command expiry, deadman and hardware state are checked before
output. Release, stale input, fault and handover revoke previous authority;
explicit fresh neutral arming is required. Shadow candidates are never selected.

The JetCar host has two intentionally different graphs: raw manual commissioning
and verified-geometry encoder/PID control. Strict live calibration cannot be
replaced by test constants. Simulation uses the same protocol/controller with an
in-memory endpoint. Live actuation is disabled in shipped deployment files.
Serial probe components send only HELLO/POLL and cannot acquire actuator
capability. Replay replaces sources and physical gateways and removes actuation.

## Recording and training data

Capture runs on a background worker. Scheduler-thread work only submits bounded
invocation batches. Recorder observers retain immutable messages and bounded
pending records until exact publication IDs can be joined to invocation input
IDs. Unknown lineage, queue overflow, oversized records, camera loss and recorder
failure are explicit evidence, never a fabricated empty input list.

Sessions contain a manifest, uncompressed MCAP and a finalized report with hashes,
counts and losses. Images are binary MCAP payloads paired with metadata, not
base64 JSON. Manifests identify graph/config/software/model/calibration and
preprocessing revisions, clocks and expected streams. The software revision is a
compile-time SHA-256 of workspace Rust sources, Cargo manifests and Cargo.lock;
the separately hashed deployment captures graph and configuration identity. Replayed runs retain parent
session identity. Native controller feedback, requested controls, serial
transactions, selected/acknowledged actions and measured encoders remain distinct.
An acknowledgement proves a device accepted a command, not physical torque.

An explicit export contract chooses sensor order/history, allowed age/skew,
action stage, fields/units/frame and allowed demonstrator sources. Export validates
session hashes and payload identities, rejects incomplete data, checks authority
boundaries and requires that observation data existed at decision time. Shadow
predictions never become demonstrated action labels. Each example includes raw
payload references, exact consumed input metadata, source and parent sessions,
contract/build revisions and exclusion/filter provenance.

The initial transport is typed in-process pub/sub. Distributed communication,
arbitrary shared-library plugins, hard real-time scheduling, streaming replay of
unbounded datasets, trained-model execution and model-specific SFT training are
outside this implementation.
