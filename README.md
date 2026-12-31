# RegWeave

RegWeave lets a .NET scan loop and a display share one acquisition. Read typed signals, check their quality, and trace which write reached the transport. Adapters map registers or native nodes to the same application model.

> **Before using rc.36 with equipment**
> Validate every configured write policy. Allow only `WritePolicy.Stage` or `WritePolicy.WriteThrough`. An undefined value can trigger a direct transfer. Give each command one producer from staging through commit. Parameterless `CommitAsync()` can send a newer staged value if another producer replaces yours. Transport success alone does not confirm machine completion.

The runtime library targets net8.0. Use a serviced .NET 10 host for the current release candidate. The core has no runtime NuGet dependencies.

## Quickstart

Run the [Quickstart project](samples/Quickstart) from the repository root without hardware. Check `dotnet --version` there first. Use SDK 10.0.404 or a later patch in the 10.0.4xx band as specified in [global.json](global.json).

```sh
dotnet run --project samples/Quickstart -c Release
```

Expect a 23.5 °C scan value, a 24.0 °C readback, and `Disconnected` after stop. The native node batch shows `Good` and `InvalidData` side by side. Both transports run in process.

The short example below shows the first qualified read. To use the shipped DLL, [run the samples against the published package](samples/README.md#run-against-the-published-package).

```csharp
using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Transports;

var area = new RegisterAreaId("Process.Words");
var areas = new RegisterAreaCatalog();
areas.Register(RegisterAreaDescriptor.Words(area, 16));
await using var device = new ControllerDevice("Demo", areas, new InMemoryRegisterTransport(areas));
var temperature = device.Define<ushort>("TemperatureTenths", area, 0, RegisterAccess.ReadOnly);
var input = device.Input(temperature);

using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
await device.StartAsync(deadline.Token);
await device.WaitForReadyAsync(deadline.Token);
device.SetSimulatedValue(temperature, (ushort)235);
ushort raw;
while (!input.TryGetValue(out raw) || raw != 235)
    await Task.Delay(20, deadline.Token);
Console.WriteLine($"{raw / 10.0:F1} °C");
await device.StopAsync(deadline.Token);
```

In cyclic control, call `TryGetValue` from the application's scan and handle unavailable samples explicitly. The short wait above gives the demo time to acquire its first value. In a UI, subscribe to `Observe()` and marshal updates to the UI thread. [Reactive signals](docs/ReactiveSignals.md).

## Adapt a controller

Use `IRegisterTransport` and `ControllerDevice` for an addressable cyclic process image. Use `INodeTransport<TNode>` and `NodeSession<TNode>` for individually addressed typed nodes. Treat transport results, controller acknowledgement, and machine completion as separate states. Recovery and retry policy must preserve the actual outcome of each command.

See the runnable adapter projects for [MELSEC / CC-Link](samples/Adapters/Melsec), [Power PMAC](samples/Adapters/PowerPmac), [Modbus TCP and RTU](samples/Adapters/Modbus), and [shared memory](samples/Adapters/SharedMemory). Each runs in simulation by default.

- [Endpoint contracts](docs/EndpointContracts.md)
- [Data types and payloads](docs/PayloadsAndProtocols.md)
- [Reactive signals](docs/ReactiveSignals.md)

## Build and test

Run the core suite with the .NET 10 SDK.

    dotnet run --project tests/RegWeave.SelfTest -c Release

Create a local package.

    dotnet pack src/RegWeave -c Release -o artifacts

The current prerelease is [2.0.0-rc.36](https://github.com/Windfalls2020/RegWeave/releases/tag/v2.0.0-rc.36). The core software and simulation results apply to the tested Windows x64 builds. Validate access, recovery, write outcomes, and cleanup with the specific device, adapter, and workload before deploying a new integration.

## License

RegWeave is available under the [BSD 2-Clause License](LICENSE). Commercial use is permitted. Retain the copyright notice, license conditions, and disclaimer when redistributing source or binaries. Cite [Windfalls2020/RegWeave](https://github.com/Windfalls2020/RegWeave) when crediting the project.
