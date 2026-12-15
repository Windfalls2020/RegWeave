# Reactive signals

The core DLL exposes standard .NET `IObservable<SignalSample<T>>`; it has no
System.Reactive, UI, protocol, or vendor dependency. `InputSignal<T>`,
`SubscriptionSignal<T>` and cached `Map` projections support observation.
An application can optionally reference System.Reactive for LINQ operators.
The test host verifies interoperability with System.Reactive 6.1.0.

## Choose delivery semantics

```csharp
// Compose/bind once. Start the owning device/session separately.
using var subscription = speed.Observe().Subscribe(observer);
// Dispose subscription when its consuming page/component closes.
```

`Observe()` provides an initial snapshot and subsequent latest states. Each observer
has at most one pending sample plus its current callback. Intermediate publications
can coalesce. This is suitable for displays and current-state diagnostics, not pulse
counting, durable events, alarms, or machine sequencing.

`ObserveUpdates(capacity)` captures ordered SDK publications with a queue capacity
from 1 to 65536. The initial snapshot also occupies queue space. Overflow clears
pending data, detaches that observer, and delivers `OnError(InvalidOperationException)`
after an in-flight callback returns. It never silently claims lossless delivery.
Neither mode can recover physical changes missed by the transport's scan/subscription.
The limit is 256 concurrent observers per source signal.

Both modes share existing acquisition. Subscribe never starts, stops or duplicates
hardware I/O. Unsubscribe removes observation work; acquisition remains owned by the
device/session. External providers implement the public `IObservableSignal<T>`
capability to participate in the same Observe and ObserveUpdates extension methods.
Its Observe(null) contract provides latest-state delivery, while Observe(capacity)
provides bounded ordered delivery and explicit overflow errors. The provider owns
callback serialization, reference-payload ownership and freshness at delivery.
SubscriptionSignal<T> provides these behaviors for asynchronous and callback feeds.

## Quality, lifetime and threading

- Notifications contain quality, source, timestamps, age and publication versions.
  Always check qualification before using a value for control. Do not filter out bad
  quality and then indefinitely reuse the last good value.
- Freshness expiry produces a Stale notification without consumer polling. A shared
  monotonic deadline scheduler uses one lazy timer per TimeProvider. No expiry timer
  remains when there are no observed fresh signals.
- Each observer is serialized on ThreadPool workers outside acquisition locks.
  Callbacks must be short/nonblocking; a permanently blocked callback cannot be
  forcibly canceled and can consume a worker. Dispose does not join a callback
  already in flight. A throwing observer is detached, with a diagnostic counter.
- Normal stop, disconnect and restart are quality transitions, not completion.
  Final owner disposal completes observations. A terminal native acquisition fault
  ends its observations with OnError. Retry does not restart the hardware owner.
- SDK byte-array publications are copied per observer delivery. Custom reference
  payloads and projection results must be immutable or exclusively read-only.
- The standard `RegWeave.Observation` Meter exposes process-wide cumulative
  `regweave.observation.callback_failures` and `regweave.observation.overflows`.
  Acquisition only increments counters. Collector callbacks run when collecting
  observable instruments, not inline on acquisition. These diagnostics retain no
  endpoint references and do not define per-device alarm policies.

## Standard Rx composition (optional host dependency)

```csharp
using System.Reactive.Linq;

var display = speed.Observe()
    .DistinctUntilChanged(sample => (sample.Value, sample.HasValue, sample.Quality));
// Supply an IObserver or Subscribe callbacks and retain/dispose the subscription.
```

Use bounded Buffer(count) only where ordering and source sampling support the use
case. Rx `ObserveOn` and arbitrary downstream operators may introduce their own
unbounded queues; core queue bounds do not bound downstream operators. For a UI,
keep one latest sample and render it on the existing UI cadence, or use an explicitly
bounded UI bridge. Combining signals does not establish a coherent multi-node or
multi-register hardware snapshot; compare versions/source metadata as appropriate.

## Writes remain explicit

Create a write once through the existing write API and retain its receipt. Rx may
observe the existing `receipt.Completion` task with `ToObservable()`. Never wrap a
motion command or write in `Defer`, `Repeat` or automatic `Retry`: resubscription can
otherwise repeat a physical action. Receipt cancellation and uncertain delivery
retain their existing semantics. No implicit write operator is supplied.

## Qualification

Self-tests cover native and register observation, freshness, lifecycle, slow and
throwing observers, overflow, Rx composition and scale measurements. These are
software contracts, not proof of 24/7 hardware qualification. Deployment still needs
long-duration soak tests and real controller/UI validation at the intended scan rate.
