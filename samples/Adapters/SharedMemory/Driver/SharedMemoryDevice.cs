#nullable enable
using System;
using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Runtime;
using RegWeave.Transports;

namespace RegWeave.Examples.SharedMemory;

/// <summary>Composes a byte-addressed peer process image with typed cached inputs and owned outputs.</summary>
[CLSCompliant(false)]
public sealed class SharedMemoryDevice : ControllerDevice
{
    private SharedMemoryDevice(string name, RegisterAreaCatalog catalog, IRegisterTransport transport, TimeSpan? scanInterval, ControllerRuntimeOptions? options)
        : base(name, catalog, transport, scanInterval, options) { }

    /// <summary>Creates a peer memory-image endpoint with optional heartbeat, synchronization and simulation.</summary>
    public static SharedMemoryDevice Create(
        string name,
        string mapName,
        long capacityBytes,
        TimeSpan? scanInterval = null,
        MemoryMappedHeartbeat? heartbeat = null,
        bool createIfMissing = false,
        bool simulation = false,
        string? synchronizationMutexName = null,
        TimeSpan? synchronizationTimeout = null,
        ControllerRuntimeOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(mapName);
        if (capacityBytes <= 0) throw new ArgumentOutOfRangeException(nameof(capacityBytes));
        if (synchronizationMutexName is not null && string.IsNullOrWhiteSpace(synchronizationMutexName))
            throw new ArgumentException("A configured peer mutex must have a nonempty name.", nameof(synchronizationMutexName));
        if (synchronizationTimeout is { } timeout && (timeout <= TimeSpan.Zero || timeout.TotalMilliseconds > int.MaxValue))
            throw new ArgumentOutOfRangeException(nameof(synchronizationTimeout));
        heartbeat?.Validate(capacityBytes);
        var catalog = new RegisterAreaCatalog();
        catalog.Register(RegisterAreaDescriptor.Bytes(SharedMemoryAreas.Bytes, capacityBytes) with
        {
            Description = "Byte-addressed shared memory."
        });

        IRegisterTransport transport = simulation ? new InMemoryRegisterTransport(catalog) : new MemoryMappedTransport(
            mapName,
            capacityBytes,
            new[] { new MemoryMappedAreaConfig(catalog[SharedMemoryAreas.Bytes], 0) },
            heartbeat,
            createIfMissing,
            synchronizationMutexName,
            synchronizationTimeout);

        return new SharedMemoryDevice(name, catalog, transport, scanInterval, options);
    }
}
