# MELSEC Data Link adapter

Run from the repository root with `dotnet run --project samples/Adapters/Melsec -c Release`. The demo uses an in-memory image to deliver a typed block before a request, then verifies the fields by direct readback.

Use `MelsecControllerDevice` for typed cached signals. Application code normally
needs only the endpoint, logical area and native address:

```csharp
using RegWeave.Core;
using RegWeave.Examples.Melsec;
using RegWeave.Runtime;

await using var device = MelsecControllerDevice.Create("Field", new(channel));
var ready = device.Input(device.Define<bool>("Ready", MelsecAreas.X, inputBit,
    RegisterAccess.ReadOnly));
await device.StartAsync();

// On each application cycle: no native I/O, string parsing or new binding.
bool? current = ready.GetValueOrNull();
```

`channel` and `inputBit` come from the machine configuration. Successful startup
admits the worker; the first read may still be unavailable. Compose all signals
before Start. Outputs use the same typed definitions and an explicit delivery
policy; a transport receipt is not confirmation of physical actuation.

The driver source is in [Driver](Driver). Install the matching MELSEC Data Link
library and board driver for physical I/O.

`MelsecConfiguration.cs` declares native device codes, routing and geometry;
`MelsecAddressMap.cs` contains area IDs and low-level schema/block bindings.
`MelsecDataLinkTransport` implements the native calls, transfer-count checks and
bit preservation. Its single native owner thread is required by the vendor
library; this is driver-specific, not a pattern required for every controller.

Board LED data is optional (`boardLedWordCount: 6` for Ver.2, `2` for IE Controller).
It describes board/link status; readable local memory does not prove that a
remote station or CIM peer is updating. Multi-writer RMW requires a cooperative
ownership contract. Do not remove these checks to shorten the example.
