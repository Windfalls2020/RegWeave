# Power PMAC user-memory adapter

Run from the repository root with `dotnet run --project samples/Adapters/PowerPmac -c Release`. The demo observes a simulated Float32 at a user-memory element index.

```csharp
using RegWeave.Core;
using RegWeave.Examples.PowerPmac;
using RegWeave.Runtime;

await using var device = PowerPmacControllerDevice.Create("Motion", new(ipAddress));
var position = device.Input(new RegisterDefinition<float>("Axis.Position",
    PowerPmacBindings.FData(positionIndex), RegisterAccess.ReadOnly));
await device.StartAsync();

// On each application cycle; inspect availability instead of inventing zero feedback.
float? current = position.GetValueOrNull();
```

The IP and element index come from configuration. Startup is nonblocking worker
admission, not proof that connection or the first acquisition has completed.
Set `simulation: true` to use an in-memory image without loading the vendor DLL.
Configuration validation is identical in physical and simulated modes.

The driver source and native library search policy are in [Driver](Driver).
For physical I/O, install the matching x64 PowerPmac64.dll and vendor components.

Sys.Cdata uses byte indices; Idata/Udata/Fdata indices multiply by four; Ddata
indices multiply by eight. The named binding helpers preserve these semantics and
bit overlays. Avoid duplicating these conversions in application modules.

`PowerPmacTransport` owns native connection and byte transfers. Each controller's
runtime worker and instance lock serialize its operations; only DLL registration
and release use a shared gate. A slow DTKConnect must not hold that gate.
Send/receive timeouts do not establish a DTKConnect deadline. Caller timeout
retains native ownership until actual completion. The example sends no ASCII or
motion commands; writable addresses require their own application authorization.
