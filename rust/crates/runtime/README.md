# XiaoBots component runtime

This crate owns robot-independent typed messaging, graph validation, scheduling,
clocks and lifecycle supervision. It does not know about a gamepad, vehicle
controller, actuator protocol, inference engine or recording format.

## Registering a graph

Create typed topics with `Bus::topic`, declare execution groups and register each
component's `NodeSpec` with a state-owning `FnMut` callback. A component receives
an immutable `InvocationContext` snapshot and returns `Vec<Publication>`.
`RuntimeBuilder::build` validates topic types, port and component identities,
trigger names, timing, groups and the current-step dependency DAG.

`PortSpec::new::<T>` declares a typed input/output. Inputs are required unless
marked optional. Output topics must be declared; a callback cannot return an
undeclared topic. Registered factories can select different component subsets
for different deployment graphs without an inheritance hierarchy.

`Runtime::step` admits ready work without waiting for callbacks. Each execution
group has a bounded queue and a configured worker count. At most one invocation
of a stateful component can be queued or running. Different groups remain
independent when one callback blocks. The caller owns scheduling iteration
frequency; `run_for` supplies a basic polling runner.

## Messages and input policies

Messages hold immutable shared payloads (`Arc<T>`), a topic/source/sequence ID,
and `Stamp` provenance. Stamp times are in one declared runtime-monotonic domain.
Original hardware timestamps, calibration and clock mapping uncertainty belong
in payload contracts and recording metadata.

- `Latest` retains one value, replaces pending state and counts supersession.
  A new subscriber receives that retained state.
- `Bounded` preserves order up to its fixed capacity. Overflow either rejects
  publication or drops the new subscriber sample with a counter.
- `Critical` is bounded and ordered. Overflow rejects publication before fanout
  to any subscriber and latches an observable fault. New subscribers never
  replay historical events. Publisher errors must be handled.

`Topic::subscribe_observer(capacity)` creates a separately bounded, lossy recording
queue. Observer overflow cannot reject control publication, including on Critical
topics. Record its `QueueStats::dropped` counter deltas: sequence gaps alone cannot
account for losses before the first observed message or at the end of a run.

Scheduler `Latest` selection reuses still-valid state at periodic rates without
refreshing source timestamps. `Ordered` consumes the oldest unread input.
Critical inputs are always consumed in order, even if the component uses Latest
selection for its ordinary state inputs. A critical subscriber overflow faults
its component until explicit reset.

`SameObservation` joins only matching observation IDs. It retains bounded pending
input history and rejects observations that exceed the join deadline measured
from first input publication. This avoids silently combining results from
different scenes. Select appropriate topic history capacities for parallel
branches; a one-slot topic can intentionally supersede an unmatched observation.

A `Dependency::current` waits for successful parent completion for the matching
observation. `Dependency::delayed` is an explicit cross-activation feedback edge
and does not create a circular wait in the execution DAG.

## Timing and output commit

Each component declares an execution budget, a completion deadline, maximum
input age and `Discard` or `Fault` overrun handling. The runtime records queue
wait, execution time, deadline misses, join misses and publication outcomes.
`InvocationRecord` includes the exact input and output message identities.
The trace buffer is bounded; `dropped_records` reports truncation.

Callbacks must use `ctx.cancelled()` cooperatively during long work. Execution
budget overruns can be observed while a callback is still running. Results are
staged until the scheduler verifies generation, execution budget, completion
and commit deadline, and input/output freshness. A reset invalidates in-flight
results without concurrently re-entering the component's mutable state.

These are soft timing guarantees on a normal OS. A timeout does not preempt
arbitrary Rust code, a blocked call or GPU work. Independent execution groups
provide scheduling isolation, not process or memory isolation. Hard isolation
requires a separate process or backend-specific support.

Output commit gates apply only to returned publications. A captured publisher
used directly by a callback bypasses that gate; a hardware write cannot be undone
by discarding the callback's eventual result. Device gateways therefore require
an independent stop/authority latch and must check cancellation, freshness and
authority immediately before side effects.

## Shutdown

Invalidate actuator authority and perform the deployment's bounded stop protocol
before shutting down its runtime. `request_stop` prevents new admission and
cancels in-flight publications. `shutdown(timeout)` continues collecting worker
results and runs each registered stop hook only after that component's processing
has returned. Hooks are admitted through the bounded execution groups.

Shutdown never waits indefinitely for an uncooperative component: it reports
unfinished components/workers and unqueued stop hooks, and detaches those worker
threads. Detached work cannot commit staged messages through the stopped
scheduler. It may still execute arbitrary callback side effects; process exit
and the independent device watchdog are separate boundaries.

Panicking stop hooks are reported by component name in `stop_hook_failures` and
make shutdown unsuccessful. Repeated shutdown calls return the original report;
they cannot erase an earlier timeout or stop failure.

## Verification

The integration tests use both an injected clock and real worker concurrency.
They cover parallel branches and matching joins, source-time preservation,
critical release/press ordering, bounded loss behavior, runtime type rejection,
DAG cycles versus delayed feedback, in-flight cancellation, budget/deadline and
missing-input failure, isolated slow inference, and bounded shutdown ordering.
