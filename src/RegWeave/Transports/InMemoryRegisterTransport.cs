using RegWeave.Codecs;
using RegWeave.Core;
using RegWeave.Runtime;

namespace RegWeave.Transports;

/// <summary>Isolated in-process register image. No DLL, socket, serial port or named mapping is opened.</summary>
public sealed class InMemoryRegisterTransport : IRegisterTransport
{
    private readonly RegisterAreaCatalog _catalog;
    private readonly Dictionary<RegisterAreaId, byte[]> _values = new();
    private readonly object _gate = new();
    private bool _open, _disposed;
    /// <summary>In Memory Register Transport operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public InMemoryRegisterTransport(RegisterAreaCatalog catalog)
    {
        _catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
        _catalog.Freeze();
        foreach (var area in catalog.Areas)
            _values.Add(area.Id, new byte[checked((int)(area.Addressing == RegisterAddressingMode.Bit
                ? (area.Capacity + 7) / 8 : area.Capacity * area.UnitBytes))]);
    }
    /// <summary>Provider-supported transfer features and physical request limits.</summary>
    public RegisterTransportCapabilities Capabilities { get; } = new(true, true, true, true);
    /// <summary>Opens the provider connection from its owning worker.</summary>
    public IoResult Open() { lock (_gate) { ObjectDisposedException.ThrowIf(_disposed, this); _open = true; return IoResult.Ok(); } }
    /// <summary>Closes the provider connection; cleanup failure must remain observable.</summary>
    public IoResult Close() { lock (_gate) { _open = false; return IoResult.Ok(); } }
    /// <summary>Tests provider connection health without asserting application control intent.</summary>
    public IoResult Probe() { lock (_gate) return _open && !_disposed ? IoResult.Ok() : IoResult.Offline(); }
    /// <summary>Attempts provider recovery without automatically replaying non-idempotent commands.</summary>
    public IoResult Recover() => Open();
    /// <summary>Reads the declared physical units; complete transfer counts must be checked by the runtime.</summary>
    public IoResult Read(RegisterRange range, Span<byte> destination)
    {
        lock (_gate)
        {
            if (!_open || _disposed) return IoResult.Offline();
            if (!TryRange(range.Area, range.StartUnit, range.UnitCount, false, out var area)) return IoResult.Invalid();
            int bytes = checked(range.UnitCount * area.UnitBytes);
            if (destination.Length < bytes) return IoResult.Invalid("Destination is too small.");
            _values[range.Area].AsSpan(checked((int)range.StartUnit * area.UnitBytes), bytes).CopyTo(destination);
            return IoResult.Ok(range.UnitCount);
        }
    }
    /// <summary>Writes the declared physical units; success is transport completion, not controller acknowledgement.</summary>
    public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source)
    {
        lock (_gate)
        {
            if (!_open || _disposed) return IoResult.Offline();
            if (!TryRange(range.Area, range.StartUnit, range.UnitCount, false, out var area)) return IoResult.Invalid();
            if (area.Access == RegisterAccess.ReadOnly) return new(IoStatus.AccessDenied);
            int bytes = checked(range.UnitCount * area.UnitBytes);
            if (source.Length < bytes) return IoResult.Invalid("Source is too small.");
            source[..bytes].CopyTo(_values[range.Area].AsSpan(checked((int)range.StartUnit * area.UnitBytes), bytes));
            return IoResult.Ok(range.UnitCount);
        }
    }
    /// <summary>Reads a native bit range into packed bytes.</summary>
    public IoResult ReadBits(RegisterBitRange range, Span<byte> destination)
    {
        lock (_gate)
        {
            if (!_open || _disposed) return IoResult.Offline();
            if (!TryRange(range.Area, range.StartBit, range.BitCount, true, out _)
                || destination.Length < (range.BitCount / 8 + (range.BitCount % 8 == 0 ? 0 : 1))) return IoResult.Invalid();
            destination[..((range.BitCount / 8 + (range.BitCount % 8 == 0 ? 0 : 1)))].Clear();
            var data = _values[range.Area];
            for (int i = 0; i < range.BitCount; i++)
                if ((data[(int)(range.StartBit + i) / 8] & (1 << (int)((range.StartBit + i) % 8))) != 0)
                    destination[i / 8] |= (byte)(1 << (i % 8));
            return IoResult.Ok(range.BitCount);
        }
    }
    /// <summary>Writes a packed native bit range according to provider atomicity and ownership limits.</summary>
    public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> source)
    {
        lock (_gate)
        {
            if (!_open || _disposed) return IoResult.Offline();
            if (!TryRange(range.Area, range.StartBit, range.BitCount, true, out var area)
                || source.Length < (range.BitCount / 8 + (range.BitCount % 8 == 0 ? 0 : 1))) return IoResult.Invalid();
            if (area.Access == RegisterAccess.ReadOnly) return new(IoStatus.AccessDenied);
            var data = _values[range.Area];
            for (int i = 0; i < range.BitCount; i++)
            {
                int index = (int)(range.StartBit + i), mask = 1 << (index % 8);
                data[index / 8] = (byte)((data[index / 8] & ~mask) | ((source[i / 8] >> (i % 8) & 1) * mask));
            }
            return IoResult.Ok(range.BitCount);
        }
    }
    private bool TryRange(RegisterAreaId id, long start, int count, bool bits, out RegisterAreaDescriptor area)
        => _catalog.TryGet(id, out area!) && (area.Addressing == RegisterAddressingMode.Bit) == bits
            && start >= 0 && count > 0 && count <= area.Capacity && start <= area.Capacity - count;

    // Runtime-only publication keeps the pre-start image distinct from a physical observation.
    internal void Initialize(RegisterShadowStore store)
    {
        lock (_gate)
            foreach (var area in _catalog.Areas)
                Publish(store, area);
    }
    private void Publish(RegisterShadowStore store, RegisterAreaDescriptor area)
    {
        if (area.Addressing == RegisterAddressingMode.Bit)
            store.PublishBits(area.Id, 0, checked((int)area.Capacity), _values[area.Id]);
        else store.PublishUnits(area.Id, 0, _values[area.Id]);
    }
    internal void SetValue<T>(RegisterDefinition<T> definition, T value, RegisterShadowStore store)
        => SetValueObject(definition, value!, store);
    internal void SetValueObject(IRegisterDefinition definition, object value, RegisterShadowStore store)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            ArgumentNullException.ThrowIfNull(definition);
            ArgumentNullException.ThrowIfNull(value);
            definition.ValidateAgainst(_catalog);
            var binding = definition.Binding;
            var area = _catalog[binding.Address.Area];
            var image = _values[area.Id];
            if (area.Addressing == RegisterAddressingMode.Bit)
            {
                int index = checked((int)binding.Address.UnitIndex), mask = 1 << (index % 8);
                image[index / 8] = (byte)((image[index / 8] & ~mask) | ((bool)(object)value! ? mask : 0));
                Span<byte> bit = stackalloc byte[1];
                bit[0] = (bool)(object)value! ? (byte)1 : (byte)0;
                store.PublishBits(area.Id, index, 1, bit);
            }
            else
            {
                int count = binding.GetPhysicalByteCount(area);
                var encoded = new byte[count];
                var mask = new byte[count];
                if (binding.IsBitBinding)
                    RegisterCodec.SetBitValue(binding, encoded.AsSpan(binding.ValueByteOffset), (bool)(object)value!);
                else RegisterCodec.EncodeObject(binding, value, encoded.AsSpan(binding.ValueByteOffset));
                RegisterCodec.CreatePhysicalValueMask(binding, mask);
                var target = image.AsSpan(checked((int)binding.Address.UnitIndex * area.UnitBytes), count);
                for (int i = 0; i < count; i++) target[i] = (byte)((target[i] & ~mask[i]) | (encoded[i] & mask[i]));
                store.PublishUnits(area.Id, binding.Address.UnitIndex, target);
            }
        }
    }
    /// <summary>Releases owned resources; native ownership cannot be revoked by a timeout.</summary>
    public void Dispose() { lock (_gate) { _open = false; _disposed = true; } }
}
