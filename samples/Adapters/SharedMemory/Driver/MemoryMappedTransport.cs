#nullable enable
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Buffers;
using System.IO.MemoryMappedFiles;
using RegWeave.Core;

namespace RegWeave.Examples.SharedMemory;

/// <summary>Transfers byte ranges through a named memory mapping with optional peer heartbeat and synchronization.</summary>
[CLSCompliant(false)]
public sealed class MemoryMappedTransport : IRegisterTransport
{
    private readonly string _mapName;
    private readonly long _capacityBytes;
    private readonly IReadOnlyDictionary<RegisterAreaId, MemoryMappedAreaConfig> _areas;
    private readonly bool _createIfMissing;
    private readonly MemoryMappedHeartbeat? _heartbeat;
    private MemoryMappedFile? _file;
    private MemoryMappedViewAccessor? _view;
    private ulong _lastHeartbeat;
    private long _lastHeartbeatChange;
    private bool _hasProducerProgress;
    private readonly TimeProvider _clock;
    private readonly string? _synchronizationMutexName;
    private readonly TimeSpan _synchronizationTimeout;
    private Mutex? _peerMutex;

    /// <summary>Configures a mapped process image, optional peer heartbeat and cooperative byte ownership.</summary>
    public MemoryMappedTransport(
        string mapName,
        long capacityBytes,
        IEnumerable<MemoryMappedAreaConfig> areas,
        MemoryMappedHeartbeat? heartbeat = null,
        bool createIfMissing = false,
        string? synchronizationMutexName = null,
        TimeSpan? synchronizationTimeout = null,
        TimeProvider? timeProvider = null)
    {
        _mapName = string.IsNullOrWhiteSpace(mapName) ? throw new ArgumentException(nameof(mapName)) : mapName;
        _capacityBytes = capacityBytes > 0 ? capacityBytes : throw new ArgumentOutOfRangeException(nameof(capacityBytes));
        _areas = areas?.ToDictionary(static x => x.Descriptor.Id)
            ?? throw new ArgumentNullException(nameof(areas));
        _clock = timeProvider ?? TimeProvider.System;
        if (_clock.TimestampFrequency <= 0) throw new ArgumentException("A monotonic time provider is required.", nameof(timeProvider));
        _synchronizationMutexName = synchronizationMutexName;
        if (synchronizationMutexName is not null && string.IsNullOrWhiteSpace(synchronizationMutexName))
            throw new ArgumentException("Mutex name must be nonempty when specified.", nameof(synchronizationMutexName));
        _synchronizationTimeout = synchronizationTimeout ?? TimeSpan.FromMilliseconds(100);
        if (_synchronizationTimeout <= TimeSpan.Zero || _synchronizationTimeout.TotalMilliseconds > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(synchronizationTimeout));
        foreach (var area in _areas.Values)
        {
            area.Descriptor.Validate();
            long bytes = area.Descriptor.Addressing == RegisterAddressingMode.Bit
                ? checked((area.Descriptor.Capacity + 7) / 8) : checked(area.Descriptor.Capacity * area.Descriptor.UnitBytes);
            if (area.BaseOffset < 0 || checked(area.BaseOffset + bytes) > capacityBytes)
                throw new ArgumentOutOfRangeException(nameof(areas), "Shared-memory area exceeds the mapping.");
        }
        _createIfMissing = createIfMissing;
        _heartbeat = heartbeat;
        _heartbeat?.Validate(_capacityBytes);
    }

    /// <summary>Provider-supported transfer features and physical request limits.</summary>
    public RegisterTransportCapabilities Capabilities { get; } = new(
        SupportsUnitRead: true,
        SupportsUnitWrite: true,
        SupportsBitRead: true,
        SupportsBitWrite: true,
        RequiresSingleThreadNativeAccess: false,
        RecommendedMaxReadUnits: 4096,
        RecommendedMaxWriteUnits: 4096,
        AutomaticRecoveryAfterFailures: 3);

    /// <summary>Opens the provider connection from its owning worker.</summary>
    public IoResult Open()
    {
        try
        {
            var cleanup = Close();
            if (!cleanup.IsSuccess) return cleanup;
            _file = _createIfMissing
                ? MemoryMappedFile.CreateOrOpen(_mapName, _capacityBytes, MemoryMappedFileAccess.ReadWrite)
                : MemoryMappedFile.OpenExisting(_mapName, MemoryMappedFileRights.ReadWrite);
            _view = _file.CreateViewAccessor(0, _capacityBytes, MemoryMappedFileAccess.ReadWrite);
            if (_synchronizationMutexName is not null) _peerMutex = new Mutex(false, _synchronizationMutexName);
            _lastHeartbeat = 0;
            _lastHeartbeatChange = _clock.GetTimestamp();
            if (_heartbeat is not null)
            {
                var gate = EnterPeerGate(out bool acquired, qualifyProducer: false);
                try
                {
                    if (gate.IsSuccess) _lastHeartbeat = ReadHeartbeat();
                }
                finally { if (acquired) _peerMutex!.ReleaseMutex(); }
                if (!gate.IsSuccess) { Close(); return gate; }
                _lastHeartbeatChange = _clock.GetTimestamp();
                _hasProducerProgress = false;
            }
            return IoResult.Ok();
        }
        catch (FileNotFoundException ex)
        {
            Close();
            return new IoResult(IoStatus.Offline, 0, 0, ErrorClass.TransportUnavailable, ex.Message);
        }
        catch (UnauthorizedAccessException ex)
        {
            Close();
            return new IoResult(IoStatus.AccessDenied, 0, 0, ErrorClass.InvalidConfiguration, ex.Message);
        }
        catch (Exception ex)
        {
            Close();
            return IoResult.Failed(ex.Message);
        }
    }

    /// <summary>Closes the provider connection; cleanup failure must remain observable.</summary>
    public IoResult Close()
    {
        var errors = new List<Exception>();
        try { _view?.Dispose(); _view = null; } catch (Exception error) { errors.Add(error); }
        try { _file?.Dispose(); _file = null; } catch (Exception error) { errors.Add(error); }
        try { _peerMutex?.Dispose(); _peerMutex = null; } catch (Exception error) { errors.Add(error); }
        return errors.Count == 0 ? IoResult.Ok() : IoResult.Failed("Memory mapping cleanup failed; unreleased references are retained.");
    }
    /// <summary>Attempts provider recovery without automatically replaying non-idempotent commands.</summary>
    public IoResult Recover() => Open();

    /// <summary>Tests provider connection health without asserting application control intent.</summary>
    public IoResult Probe()
    {
        if (_heartbeat is null) return _view is null ? IoResult.Offline("Memory-mapped region is not open.") : IoResult.Ok();
        var gate = EnterPeerGate(out bool acquired);
        try { return gate; }
        finally { if (acquired) _peerMutex!.ReleaseMutex(); }
    }

    private IoResult QualifyProducer(MemoryMappedHeartbeat heartbeat)
    {
        try
        {
            ulong current = ReadHeartbeat();
            if (current != _lastHeartbeat)
            {
                if (heartbeat.RequireMonotonicIncrease && current < _lastHeartbeat)
                    return IoResult.Failed("Shared-memory heartbeat moved backwards.");
                _lastHeartbeat = current;
                _lastHeartbeatChange = _clock.GetTimestamp();
                _hasProducerProgress = true;
                return IoResult.Ok(1);
            }

            if (_clock.GetElapsedTime(_lastHeartbeatChange) >= heartbeat.StaleAfter)
                return IoResult.Offline("Shared-memory peer heartbeat is stale.");
            if (!_hasProducerProgress)
                return IoResult.Offline("Waiting for the producer heartbeat to advance.") with { FailureScope = IoFailureScope.Address };
            return IoResult.Ok(1);
        }
        catch (Exception ex)
        {
            return IoResult.Failed(ex.Message);
        }
    }

    /// <summary>A single transport transfer. Cooperative peers must use the same optional mutex.</summary>
    public IoResult Read(RegisterRange range, Span<byte> destination)
    {
        var gate = EnterPeerGate(out bool acquired);
        try { return gate.IsSuccess ? ReadCore(range, destination) : gate; }
        finally { if (acquired) _peerMutex!.ReleaseMutex(); }
    }

    private IoResult ReadCore(RegisterRange range, Span<byte> destination)
    {
        if (_view is null) return IoResult.Offline();
        if (!_areas.TryGetValue(range.Area, out var config)) return IoResult.Invalid("Unknown shared-memory area.");
        if (config.Descriptor.Access == RegisterAccess.WriteOnly)
            return new IoResult(IoStatus.AccessDenied, Message: "Shared-memory area access is restricted.");
        if (config.Descriptor.Addressing != RegisterAddressingMode.Unit || range.UnitCount <= 0)
            return IoResult.Invalid("Area requires a positive unit range.");
        int bytes = checked(range.UnitCount * config.Descriptor.UnitBytes);
        if (destination.Length < bytes) return IoResult.Invalid("Destination too small.");
        if (range.StartUnit < 0 || checked(range.StartUnit + range.UnitCount) > config.Descriptor.Capacity)
            return IoResult.Invalid("Shared-memory range is outside the configured area.");
        long offset = checked(config.BaseOffset + range.StartUnit * config.Descriptor.UnitBytes);
        if (offset < 0 || checked(offset + bytes) > _capacityBytes) return IoResult.Invalid("Shared-memory range exceeds the mapping.");

        byte[] temp = ArrayPool<byte>.Shared.Rent(bytes);
        try
        {
            int actual = _view.ReadArray(offset, temp, 0, bytes);
            if (actual != bytes) return IoResult.ProtocolError(message: $"Shared memory returned {actual} of {bytes} requested bytes.");
            temp.AsSpan(0, bytes).CopyTo(destination);
            return IoResult.Ok(range.UnitCount);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(temp);
        }
    }

    /// <summary>A single transport transfer. Cooperative peers must use the same optional mutex.</summary>
    public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source)
    {
        var gate = EnterPeerGate(out bool acquired);
        try { return gate.IsSuccess ? WriteCore(range, source) : gate; }
        finally { if (acquired) _peerMutex!.ReleaseMutex(); }
    }

    private IoResult WriteCore(RegisterRange range, ReadOnlySpan<byte> source)
    {
        if (_view is null) return IoResult.Offline();
        if (!_areas.TryGetValue(range.Area, out var config)) return IoResult.Invalid("Unknown shared-memory area.");
        if (config.Descriptor.Access == RegisterAccess.ReadOnly)
            return new IoResult(IoStatus.AccessDenied, Message: "Shared-memory area access is restricted.");
        if (config.Descriptor.Addressing != RegisterAddressingMode.Unit || range.UnitCount <= 0)
            return IoResult.Invalid("Area requires a positive unit range.");
        int bytes = checked(range.UnitCount * config.Descriptor.UnitBytes);
        if (source.Length < bytes) return IoResult.Invalid("Source too small.");
        if (range.StartUnit < 0 || checked(range.StartUnit + range.UnitCount) > config.Descriptor.Capacity)
            return IoResult.Invalid("Shared-memory range is outside the configured area.");
        long offset = checked(config.BaseOffset + range.StartUnit * config.Descriptor.UnitBytes);
        if (offset < 0 || checked(offset + bytes) > _capacityBytes) return IoResult.Invalid("Shared-memory range exceeds the mapping.");
        if (OverlapsHeartbeat(offset, bytes))
            return new(IoStatus.AccessDenied, Message: "The heartbeat bytes are owned by the producer.");

        byte[] temp = ArrayPool<byte>.Shared.Rent(bytes);
        try
        {
            source[..bytes].CopyTo(temp);
            _view.WriteArray(offset, temp, 0, bytes);
            return IoResult.Ok(range.UnitCount);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(temp);
        }
    }

    /// <summary>A single transport transfer. Cooperative peers must use the same optional mutex.</summary>
    public IoResult ReadBits(RegisterBitRange range, Span<byte> packedDestination)
    {
        var gate = EnterPeerGate(out bool acquired);
        try { return gate.IsSuccess ? ReadBitsCore(range, packedDestination) : gate; }
        finally { if (acquired) _peerMutex!.ReleaseMutex(); }
    }

    private IoResult ReadBitsCore(RegisterBitRange range, Span<byte> packedDestination)
    {
        if (_view is null) return IoResult.Offline();
        if (!_areas.TryGetValue(range.Area, out var config)) return IoResult.Invalid("Unknown shared-memory bit area.");
        if (config.Descriptor.Access == RegisterAccess.WriteOnly)
            return new IoResult(IoStatus.AccessDenied, Message: "Shared-memory area access is restricted.");
        if (config.Descriptor.Addressing != RegisterAddressingMode.Bit) return IoResult.Invalid("Area is not bit addressed.");
        if (range.StartBit < 0 || range.BitCount <= 0 || checked(range.StartBit + range.BitCount) > config.Descriptor.Capacity)
            return IoResult.Invalid("Shared-memory bit range is outside the configured area.");
        int bytes = checked((int)((range.BitCount + 7L) / 8));
        if (packedDestination.Length < bytes) return IoResult.Invalid("Destination too small.");
        long baseByte = checked(config.BaseOffset + range.StartBit / 8);
        int shift = checked((int)(range.StartBit & 7));
        int sourceBytes = (int)((range.BitCount + (long)shift + 7) / 8);
        if (baseByte < 0 || checked(baseByte + sourceBytes) > _capacityBytes) return IoResult.Invalid("Shared-memory bit range exceeds the mapping.");

        byte[] temp = ArrayPool<byte>.Shared.Rent(sourceBytes);
        try
        {
            int actual = _view.ReadArray(baseByte, temp, 0, sourceBytes);
            if (actual != sourceBytes) return IoResult.ProtocolError(message: $"Shared memory returned {actual} of {sourceBytes} requested bytes.");
            packedDestination[..bytes].Clear();
            for (int i = 0; i < range.BitCount; i++)
            {
                int sourceBit = i + shift;
                if (((temp[sourceBit / 8] >> (sourceBit % 8)) & 1) != 0)
                    packedDestination[i / 8] |= (byte)(1 << (i % 8));
            }
            return IoResult.Ok(range.BitCount);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(temp);
        }
    }

    /// <summary>A single transport transfer. Cooperative peers must use the same optional mutex.</summary>
    public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> packedSource)
    {
        var gate = EnterPeerGate(out bool acquired);
        try { return gate.IsSuccess ? WriteBitsCore(range, packedSource) : gate; }
        finally { if (acquired) _peerMutex!.ReleaseMutex(); }
    }

    private IoResult WriteBitsCore(RegisterBitRange range, ReadOnlySpan<byte> packedSource)
    {
        if (_view is null) return IoResult.Offline();
        if (!_areas.TryGetValue(range.Area, out var config)) return IoResult.Invalid("Unknown shared-memory bit area.");
        if (config.Descriptor.Access == RegisterAccess.ReadOnly)
            return new IoResult(IoStatus.AccessDenied, Message: "Shared-memory area access is restricted.");
        if (config.Descriptor.Addressing != RegisterAddressingMode.Bit) return IoResult.Invalid("Area is not bit addressed.");
        if (range.StartBit < 0 || range.BitCount <= 0 || checked(range.StartBit + range.BitCount) > config.Descriptor.Capacity)
            return IoResult.Invalid("Shared-memory bit range is outside the configured area.");
        int bytes = checked((int)((range.BitCount + 7L) / 8));
        if (packedSource.Length < bytes) return IoResult.Invalid("Source too small.");
        long byteOffset = checked(config.BaseOffset + range.StartBit / 8);
        int shift = checked((int)(range.StartBit & 7));
        int targetBytes = (int)((range.BitCount + (long)shift + 7) / 8);
        if (byteOffset < 0 || checked(byteOffset + targetBytes) > _capacityBytes) return IoResult.Invalid("Shared-memory bit range exceeds the mapping.");
        if (OverlapsHeartbeat(byteOffset, targetBytes))
            return new(IoStatus.AccessDenied, Message: "The heartbeat bytes are owned by the producer.");

        byte[] temp = ArrayPool<byte>.Shared.Rent(targetBytes);
        try
        {
            int actual = _view.ReadArray(byteOffset, temp, 0, targetBytes);
            if (actual != targetBytes) return IoResult.ProtocolError(message: $"Shared memory returned {actual} of {targetBytes} bytes needed for the bit write.");
            for (int i = 0; i < range.BitCount; i++)
            {
                bool value = ((packedSource[i / 8] >> (i % 8)) & 1) != 0;
                int targetBit = i + shift;
                int index = targetBit / 8;
                byte mask = (byte)(1 << (targetBit % 8));
                if (value) temp[index] |= mask;
                else temp[index] &= (byte)~mask;
            }
            _view.WriteArray(byteOffset, temp, 0, targetBytes);
            return IoResult.Ok(range.BitCount);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(temp);
        }
    }

    private bool OverlapsHeartbeat(long offset, int bytes)
        => _heartbeat is { } heartbeat && offset < heartbeat.CounterOffset + sizeof(ulong)
            && heartbeat.CounterOffset < offset + bytes;

    private IoResult EnterPeerGate(out bool acquired, bool qualifyProducer = true)
    {
        acquired = false;
        if (_view is null) return IoResult.Offline("Memory-mapped region is not open.");
        try
        {
            if (_peerMutex is not null)
            {
                acquired = _peerMutex.WaitOne(_synchronizationTimeout);
                if (!acquired) return IoResult.Timeout("Shared-memory peer mutex wait expired; no transfer was attempted.");
            }
            return qualifyProducer && _heartbeat is { } heartbeat ? QualifyProducer(heartbeat) : IoResult.Ok();
        }
        catch (AbandonedMutexException)
        {
            acquired = true; // Release ownership, but do not trust a frame left by the failed writer.
            return IoResult.ProtocolError(message: "Shared-memory peer abandoned its mutex; validate the peer frame before use.");
        }
    }

    /// <summary>Releases owned resources; native ownership cannot be revoked by a timeout.</summary>
    public void Dispose()
    {
        var result = Close();
        if (!result.IsSuccess) throw new InvalidOperationException(result.Message);
    }

    private ulong ReadHeartbeat()
    {
        if (_view is null || _heartbeat is null) throw new InvalidOperationException("Shared-memory view is not open.");
        long raw = _view.ReadInt64(_heartbeat.CounterOffset);
        return unchecked((ulong)raw);
    }
}
