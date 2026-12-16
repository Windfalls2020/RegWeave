# Modbus TCP and RTU adapter

Run from the repository root with `dotnet run --project samples/Adapters/Modbus -c Release`. The demo reads a simulated Float32 spanning two input registers. The driver source includes TCP and RTU paths.

```csharp
using RegWeave.Core;
using RegWeave.Examples.Modbus;
using RegWeave.Runtime;

await using var device = ModbusControllerDevice.CreateTcp("Meter", new(host));
var voltage = device.Input(device.Define<float>("Voltage",
    ModbusAreas.InputRegister, voltageWord, RegisterAccess.ReadOnly));
await device.StartAsync();

// Float32 spans two native 16-bit registers; acquisition is shared with observers.
float? current = voltage.GetValueOrNull();
```

Addresses are zero-based PDU offsets from device configuration, not the displayed
30001/40001 reference numbers. The default is high-word-first, big-endian scalar
representation; declare another layout where the device manual requires it.
Startup admits the worker; unavailable first data is normal.

The [sample project](Modbus.csproj) restores NModbus and NModbus.Serial 3.0.83.
`CreateRtu` accepts serial
framing in a `ModbusRtuEndpoint`. Multiple slaves on one bus use distinct logical
areas with their configured UnitId; they share one serialized transport owner.

Endpoint and probe configuration is validated before either real or simulated
composition. `ModbusTransport` contains protocol routing and physical calls.
`ModbusDeadlineStreamResource` bounds an entire network/serial exchange, including
fragmented input, rather than restarting the deadline for every received byte.
This deadline handling is essential driver behaviour, not an application layer.
Do not add per-signal masters, timers, retries or background polling tasks.

The TCP adapter validates the response envelope and request identity before
processing success, exception, or acknowledgement replies. A matched exception
such as an illegal address, device busy, or an unavailable gateway route carries
the original exception code and affects the addressed unit or range. A broken
stream or invalid response correlation affects the shared endpoint and triggers
normal recovery. A busy exception is received after dispatch, so command
receipts preserve uncertainty and the adapter sends the command only once.
The periodic probe checks its configured route. Qualification of other units
comes from their own reads.
For the exception definitions, see the [Modbus application protocol specification](https://www.modbus.org/docs/Modbus_Application_Protocol_V1_1b3.pdf).

The RTU adapter waits for the framing interval before the next exchange. Set MinimumInterFrameDelayMs on ModbusRtuEndpoint when a device or serial adapter needs a longer quiet interval. The wait runs on the serial bus worker before the exchange deadline begins. A silent or partial reply invalidates the shared stream, and diagnostics record how many response bytes the driver received. A new exchange requires reopening the stream. A late RTU reply that begins after a new indistinguishable request can still appear valid on the wire. Qualify device reply bounds before treating a shared-bus timeout as isolated to one unit. [Modbus serial-line guide, section 2.5.1](https://www.modbus.org/file/secure/modbusoverserial.pdf#page=13)
