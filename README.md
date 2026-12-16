# RegWeave

RegWeave provides typed reads and writes for industrial controllers. Applications work with qualified cached data, cyclic acquisition, guarded outputs, and optional observation. Adapter authors implement the transport and map the device's addresses, registers, or nodes to application signals.

The runtime library targets net8.0. Use a serviced .NET 10 host for the current release candidate. The core has no runtime NuGet dependencies.

## Quickstart

Run the [Quickstart project](samples/Quickstart) from the repository root with the .NET 10 SDK.

```sh
dotnet run --project samples/Quickstart -c Release
```

It exercises qualified cached reads, a cyclic task's input capture, reactive observation, guarded writes and direct readback. It also demonstrates per-node quality in a native node batch. Both transports run in process.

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
