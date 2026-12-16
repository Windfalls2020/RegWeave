using RegWeave.Core;
using RegWeave.Examples.SharedMemory;

var device = SharedMemoryDevice.Create("Shared-memory example", "RegWeave.Example", 4096, simulation: true);
var count = device.Define<int>("Count", SharedMemoryAreas.Bytes, 0, RegisterAccess.ReadOnly);
await Exercise<int>.RunAsync(device, count, 42);
