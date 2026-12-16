# Runnable Quickstart

From the repository root:

```sh
dotnet run --project samples/Quickstart -c Release
```

Both runs inside the example use in-process values and need no controller. See [Run against the published package](../README.md#run-against-the-published-package) to use the same code with the rc.36 DLL.

1. **Compose once.** Define typed process data and bind inputs and outputs before starting the endpoint. Startup admits the worker. `WaitForReadyAsync` waits for endpoint access. The first input has its own qualification.
2. **Read on your cycle.** `TryGetValue` reports whether a single signal has usable readback. `TaskInputImage` captures already-acquired data once per application cycle and checks age, quality, and acquisition generation. The captured image is local and provides no controller-wide atomicity.
3. **Observe from a UI.** `Observe()` shares the input's acquisition and publishes the latest state asynchronously. Marshal callbacks to the UI thread and dispose subscriptions when the view closes. Use `ObserveUpdates(capacity)` when SDK publication order matters and handle overflow explicitly. [Reactive signals](../../docs/ReactiveSignals.md).
4. **Stage and commit an output.** `CaptureFor` and `StageDecision` associate a decision with its input generations and age budget. `CommitStagedAsync` submits that revision. The receipt reports transport outcomes. Direct readback confirms the stored value in this demo. Equipment acknowledgements and physical completion require application-level signals. If delivery is partial or uncertain, reconcile with the device before submitting another command. [Endpoint contracts](../../docs/EndpointContracts.md).
5. **Handle loss of qualification.** The example stops the endpoint and verifies that the captured input becomes unusable for control. Treat stale or unavailable values as unknown, including when a previous value is retained for diagnostics.
6. **Use the same quality model for native nodes.** The second half uses `NodeSession<string>` with a simulated `INodeTransport<string>` and two independent results. It keeps a usable value for `Demo.Temperature` while `Demo.Unavailable` has no usable value. [Data types and payloads](../../docs/PayloadsAndProtocols.md).
