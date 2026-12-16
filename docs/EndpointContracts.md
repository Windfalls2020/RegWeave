# Endpoint and process-data contracts

RegWeave owns typed process data, acquisition lifetimes and output delivery.
Applications own protocol adapters, process interlocks, user authorization and
business transactions. Ordinary modules receive ICachedSignal/IOutputSignal.

## One lifetime surface, two data models

ControllerDevice and NodeSession implement IControllerEndpoint:

```csharp
IControllerEndpoint endpoint = device; // also accepts a NodeSession<TNode>
await endpoint.StartAsync();          // admission; no native connection wait
await endpoint.WaitForReadyAsync().WaitAsync(TimeSpan.FromSeconds(5));
// Use independently qualified signals before making control decisions.
await endpoint.StopAsync();
```

Readiness establishes endpoint access, not initial input acquisition or process
readiness. No timer is added by WaitForReadyAsync. Range endpoints retry connection
according to their policy; native-session opening failures surface through the
readiness task. Canceling a wait retains actual opening/cleanup ownership.
Native operations require successful readiness before submission. A native session
is single-use after Stop/disposal; a stopped range endpoint can restart only after
its retained worker/cleanup has finished. State reports this distinction.

A range transport can declare that a successful open or probe checks only a
local resource. `device.Runtime.Health.IsPeerVerified` records whether the
current connection has completed a verifying operation. `LastSuccess` is
historical and may refer to the previous connection. A local-only success
allows the first exchange and preserves the failure streak and retry backoff
until a qualifying probe or complete read/write succeeds. Control decisions
still require the corresponding qualified samples.

To diagnose a cyclic worker, sample the cumulative counters outside the scan
thread and compare deltas over the same time window. `ScanCount` includes
`EmptyScanPassCount`. `ProviderReadCount` and `ProviderWriteCount` count attempted
adapter calls, including direct calls and excluding I/O internal to open or
probe. `TimedWakeCount`, `WorkSignalWakeCount`, and `ImmediatePassCount` distinguish
the causes of worker activity. `DirectTimeoutBeforeDispatchCount` and
`DirectTimeoutAfterDispatchCount` mark the boundary at worker execution and
account for caller deadlines. Use operation receipts for specific delivery
outcomes. The same counters are available through the endpoint meter.

## Explicit runtime policies on controller examples

The [four adapter examples](../samples) accept the same optional options parameter:

```csharp
await using var meter = ModbusControllerDevice.CreateTcp("Meter", new(host),
    simulation: true, options: new ControllerRuntimeOptions
    {
        CommandQueueCapacity = 32,
        MaxOutstandingCommands = 64,
        ShutdownTimeout = TimeSpan.FromSeconds(3),
        MetricsEndpointName = "line1.meter"
    });
```

The values are workload choices, not universal recommendations. Driver deadlines
remain adapter-owned. A caller deadline never interrupts DTKConnect/native I/O.
OutputDeliveryPolicy.Command supplies explicit commit, exclusive ownership,
non-idempotent semantics and require-restage recovery without five positional
arguments. Staging remains distinct from transport completion and peer ACK.

## Failure scope and quality

IoResult.FailureScope defaults to Endpoint. An adapter may assert Address only
when the error is isolated and the underlying connection/framing is still usable:

```csharp
return IoResult.ProtocolError(nativeCode, "Peer rejected this range") with
{
    FailureScope = IoFailureScope.Address
};
```

Reads mark the failed range. Address failures do not reset a healthy transport,
revoke unrelated areas or invalidate unrelated output owners. Each logical area
is a decision-generation domain: any read failure fences captured decisions that
depend on that area, including after its next successful publication. Values in
unaffected ranges remain independently qualified. Use distinct areas for slaves /
fault domains, as the multi-slave Modbus example already does.

Endpoint-scoped faults invalidate all observation/decision epochs even when no
automatic recovery threshold is configured. Readiness is revoked before a slow
Close. A successful later read cannot revive a pre-fault command.

The Modbus example isolates explicit slave exception responses. Socket failures,
transport timeouts and unknown framing errors remain endpoint-scoped. The other
native examples retain conservative endpoint errors until their driver semantics
justify narrower scope. Failure scope never proves that an attempted write had no
effect; uncertain delivery still requires reconciliation/restaging.

SignalQuality.Uncertain preserves a provider's uncertain value without promoting
it to Good. Normal qualified reads and task guards reject it. Source timestamps,
server timestamps and native status codes remain separate from monotonic local
age. An unchanged value is not evidence that its producer has stopped or is alive.

## Owned frame capture

Default byte-array reads remain detached. A cyclic task can allocate its frame
buffer once and capture a complete group without per-cycle array allocation:

```csharp
var frame = device.Input(device.Define<byte[]>("ProcessFrame", imageArea,
    frameOffset, layout: new RegisterLayout(8, frameSize)));
var inputs = new TaskInputImage();
var captured = inputs.Bind(frame, new byte[frameSize]);

// At the beginning of each application task cycle:
inputs.Capture();
if (inputs.IsQualified(maximumAge, maximumAgeSpread)
    && captured.Sample.IsSinglePublication)
{
    var values = codec.Decode(captured.Sample.Value.Span);
    // Use related fields from this one capture throughout the task.
}
```

InputSignal<byte[]>.ReadSnapshot(Memory<byte>) offers the same copy path.
Returned memory aliases the caller's destination; it is valid until that memory
is reused. Do not retain it as immutable history or share a buffer across tasks.
Map(codec) also uses a pooled borrowed buffer; codecs must return detached
values and never retain borrowed storage. Caller-owned capture does not add I/O.

One local publication is not controller-side atomicity. Cross-controller decisions
retain age/spread and generation guards; source-clock synchronization requires its
own actual protocol contract. Observe consumes the same cache on its own schedule.

A declared frame split by a provider's native transfer limit is buffered and
published locally only after every request succeeds. Failure invalidates the whole
frame. Its age starts before the first request. MaxDirectReadBytes and
MaxDirectReadRequests bound these coherent cyclic acquisitions as well as direct
reads; oversized declarations fail during composition. Unrelated frames are not
automatically atomic with one another.

## Opt-in diagnostics

MetricsEndpointName enables a per-runtime .NET Meter named
RegWeave.ControllerRuntime. Use a stable bounded configured name, not request IDs.
Instruments expose queue pressure/rejections/timeouts, isolated failures, typed
uncertain writes, scan passes/misses and lifetime timing maxima. The scan-duration
bucket counter has ten fixed cumulative bounds in seconds (100 us through 100 ms,
then infinity). These permit bounded distribution estimates, not exact percentiles.

Acquisition increments counters/buckets only. MeterListener/exporter callbacks run
when the collector calls RecordObservableInstruments; no listener is called inline
by acquisition. Exported collections are approximate concurrent diagnostics and
must not sequence control. Meter callbacks are released after actual disposal.
Metrics are disabled by default; no exporter or logging dependency is mandatory.

## Reusable adaptation verification

Use tests/RegWeave.SelfTest as a software contract harness. FoundationContracts
provides minimal injected range/native providers for these independent invariants:

| Invariant | Provider fixture to supply |
| --- | --- |
| Admission/readiness separation | Block Open, cancel a readiness waiter, then allow real completion |
| Isolated data fault | Return Address error for one area while another keeps acquiring |
| Conservative failure | Return unknown protocol/connection error; all old decisions stay fenced after recovery |
| Write ownership | Delay completion beyond caller timeout; preserve final result and forbid command replay |
| Partial transfer | Return fewer units than requested; never publish a complete Good value |
| Frame ownership | Reuse caller memory; default detached reads and provider cache stay unchanged |
| Resource bounds | Saturate queues/observers and verify bounded rejection/overflow |
| Cleanup | Block native cleanup; no premature disposal or duplicate owner |

ControllerAdapterContracts and existing injected PMAC/MELSEC, loopback Modbus and
temporary-map tests cover the host-owned examples. Customize the fixture's peer
responses; do not replace protocol adapters with a business-dependent wrapper.
Software contracts complement physical interoperability, failure and sustained-load
qualification. No physical write region is inferred by this harness.

## Optional output readback and component composition

An output owns local intent and delivery. It is not an observed input.
`ControllerDevice.Output(definition, policy)` does not enroll a read and its
`OutputSignal<T>.Observed` is null, including for a ReadWrite definition.
The advanced `ControllerRuntime.BindOutput(..., observationFreshness)` overload
can expose a cache view, but still does not enroll cyclic acquisition.

Compose the observation explicitly before Start when readback is required:

```csharp
var command = device.Output(coilDefinition, OutputDeliveryPolicy.HeldState);
var readback = device.Input(coilDefinition); // Reuses an existing matching input.
// Inject command and readback into the component's separate output/input roles.
```

Aliases reuse the same input and scan. Do not bind from UI getters or CanExecute
callbacks after sealing. A write-only definition cannot be converted into a
readable definition merely to populate a UI. Such a component needs real feedback
or must present its state as unknown; local desired state and successful writes do
not establish physical completion.

For explicitly optional handles use `output.Observed?.GetValueOrNull()`. A required
null signal passed to GetValueOrNull/TryGetValue/ReadSnapshot remains an argument
error. This distinction keeps configuration defects visible while allowing
partially populated equipment status views to return unknown without throwing.
Configured but unavailable sensors must not fall back to healthy coil/intent data.
