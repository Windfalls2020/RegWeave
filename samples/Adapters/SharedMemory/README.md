# Shared-memory process-image adapter

Run from the repository root with `dotnet run --project samples/Adapters/SharedMemory -c Release`. The demo observes a typed integer in an in-memory image before using an OS map in a physical integration.

```csharp
using RegWeave.Core;
using RegWeave.Examples.SharedMemory;
using RegWeave.Runtime;

await using var device = SharedMemoryDevice.Create("Vision", mapName, capacityBytes);
var count = device.Input(device.Define<int>("Inspection.Count",
    SharedMemoryAreas.Bytes, countByteOffset, RegisterAccess.ReadOnly));
await device.StartAsync();

int? current = count.GetValueOrNull();
```

Offsets and capacity are bytes and come from the producer's protocol definition.
The default is a consumer opening an existing map. A missing map remains offline;
it is not silently replaced with an empty image. Only an explicit producer/test
role should set `createIfMissing: true`. Simulation uses an independent in-memory
provider and never opens or creates the named OS map.

The named-map implementation targets Windows and uses the .NET memory-mapped file APIs.

`MemoryMappedTransport` implements byte transfers, access bounds and optional
cooperative synchronization. An open mapping establishes local access. With
`MemoryMappedHeartbeat` configured, the adapter waits for a counter change after
opening and checks its age on every transfer, including writes. The producer owns
the eight counter bytes. Choose `StaleAfter` for the producer's maximum expected
heartbeat interval and the consumer's sampling cadence. The counter establishes
observed progress. It carries no timestamp for the process data. Use the existing
application watchdog for other heartbeat formats. A named mutex gives
cross-process exclusion when the peer participates. It protects individual
transfers, and coherent producer frames require their own protocol.

```csharp
// Use the byte offset and timeout agreed with the producer.
await using var device = SharedMemoryDevice.Create("Vision", mapName, capacityBytes,
    heartbeat: new(heartbeatByteOffset, producerTimeout));
```
