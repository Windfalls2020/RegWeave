using System.Buffers;
using RegWeave.Codecs;
using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>
/// Compact shadow state for one physical register catalog. Dense unit areas use flat byte arrays;
/// native bit areas use packed bits. Observed device state and desired application state are kept
/// separately so failed writes survive for later retry without corrupting the observed state.
/// </summary>
[System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Advanced)]
public sealed class RegisterShadowStore
{
    private const int PageUnitCount = 256;
    private readonly Dictionary<RegisterAreaId, AreaStore> _areas;
    private readonly TimeProvider _clock;
    private readonly Func<bool>? _isEligible;
    private long _observationEpoch;
    internal long ObservationEpoch => Interlocked.Read(ref _observationEpoch);
    internal void InvalidateObservationEpoch()
    {
        Interlocked.Increment(ref _observationEpoch);
        foreach (var area in _areas.Values) area.InvalidateGeneration();
        NotifyObservers();
    }
    internal ISignalGeneration Acquisition(RegisterAreaId area) => Get(area);
    internal object ObservationGate(RegisterAreaId area) => Get(area).ObservationGate;
    internal void AddObserver(RegisterBinding binding, Action<bool> callback) => Get(binding.Address.Area).AddObserver(binding.Address.UnitIndex, binding.PhysicalUnitCount, callback);
    internal void RemoveObserver(RegisterAreaId area, Action<bool> callback) => Get(area).RemoveObserver(callback);
    internal void NotifyObservers(bool complete = false)
    { foreach (var area in _areas.Values) area.NotifyObservers(complete); }

    internal bool TryReadObservedSnapshot(RegisterBinding binding, Span<byte> raw, out ObservationMetadata metadata)
        => Get(binding.Address.Area).TryReadObservedSnapshot(binding.Address.UnitIndex,
            binding.PhysicalUnitCount, raw, out metadata);
    internal void MarkObservedError(RegisterRange range) => Get(range.Area).MarkObservedError(range.StartUnit, range.UnitCount);
    internal void MarkObservedError(RegisterBitRange range) => Get(range.Area).MarkObservedError(range.StartBit, range.BitCount);
    internal void PublishWrittenUnits(RegisterAreaId area, long start, ReadOnlySpan<byte> source, bool retainMatchingReadBack)
        => Get(area).PublishUnits(start, source, SignalObservationSource.WriteEcho, retainMatchingReadBack: retainMatchingReadBack);
    internal void PublishWrittenBits(RegisterAreaId area, long start, int count, ReadOnlySpan<byte> source, bool retainMatchingReadBack)
        => Get(area).PublishBits(start, count, source, SignalObservationSource.WriteEcho, retainMatchingReadBack: retainMatchingReadBack);
    internal void PublishReadImage(RegisterAreaId area, long start, int count, ReadOnlySpan<byte> data,
        bool bits, long observedTick, DateTimeOffset observedAt)
    {
        if (bits) Get(area).PublishBits(start, count, data, SignalObservationSource.ReadBack, observedTick, observedAt);
        else Get(area).PublishUnits(start, data, SignalObservationSource.ReadBack, observedTick, observedAt);
    }

    /// <summary>Register Shadow Store operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public RegisterShadowStore(RegisterAreaCatalog catalog) : this(catalog, TimeProvider.System) { }

    /// <summary>Register Shadow Store operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public RegisterShadowStore(RegisterAreaCatalog catalog, TimeProvider? timeProvider) : this(catalog, timeProvider, null) { }

    internal RegisterShadowStore(RegisterAreaCatalog catalog, TimeProvider? timeProvider, Func<bool>? isEligible)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        _isEligible = isEligible;
        _clock = timeProvider ?? TimeProvider.System;
        _areas = catalog.Areas.ToDictionary(static x => x.Id, x => new AreaStore(x, this));
    }

    /// <summary>Get Descriptor operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public RegisterAreaDescriptor GetDescriptor(RegisterAreaId area) => Get(area).Descriptor;

    /// <summary>Attempts Read Units without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryReadUnits(RegisterAreaId area, long startUnit, int unitCount, Span<byte> destination)
        => Get(area).TryReadUnits(startUnit, unitCount, destination);

    /// <summary>Attempts Read Effective Units without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryReadEffectiveUnits(RegisterAreaId area, long startUnit, int unitCount, Span<byte> destination)
        => Get(area).TryReadEffectiveUnits(startUnit, unitCount, destination);

    /// <summary>Publish Units operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void PublishUnits(RegisterAreaId area, long startUnit, ReadOnlySpan<byte> source)
        => Get(area).PublishUnits(startUnit, source);

    /// <summary>Stage Units operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void StageUnits(RegisterAreaId area, long startUnit, ReadOnlySpan<byte> source)
        => Get(area).StageUnits(startUnit, source);

    /// <summary>Stage Binding operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void StageBinding(RegisterBinding binding, ReadOnlySpan<byte> logicalValue)
        => Get(binding.Address.Area).StageBinding(binding, logicalValue);

    /// <summary>Reads or copies copy desired units within the declared range and owning publication domain.</summary>
    public bool CopyDesiredUnits(RegisterAreaId area, long startUnit, int unitCount, Span<byte> destination)
        => Get(area).CopyDesiredUnits(startUnit, unitCount, destination);

    /// <summary>Has Dirty Units operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public bool HasDirtyUnits(RegisterAreaId area, long startUnit, int unitCount)
        => Get(area).HasDirtyUnits(startUnit, unitCount);

    /// <summary>Clear Dirty Units operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void ClearDirtyUnits(RegisterAreaId area, long startUnit, int unitCount)
        => Get(area).ClearDirtyUnits(startUnit, unitCount);

    /// <summary>Clear Dirty Units If Unchanged operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public bool ClearDirtyUnitsIfUnchanged(RegisterAreaId area, long startUnit, int unitCount, ReadOnlySpan<byte> successfulWrite)
        => Get(area).ClearDirtyUnitsIfUnchanged(startUnit, unitCount, successfulWrite);

    /// <summary>Attempts Get Word Bit without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryGetWordBit(RegisterAddress address, int bitIndex, out bool value)
        => Get(address.Area).TryGetWordBit(address.UnitIndex, bitIndex, out value);

    /// <summary>Attempts Get Effective Word Bit without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryGetEffectiveWordBit(RegisterAddress address, int bitIndex, out bool value)
        => Get(address.Area).TryGetEffectiveWordBit(address.UnitIndex, bitIndex, out value);

    /// <summary>Attempts Get Bound Bit without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryGetBoundBit(RegisterBinding binding, out bool value)
        => Get(binding.Address.Area).TryGetBoundBit(binding, out value);

    /// <summary>Attempts Get Effective Bound Bit without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryGetEffectiveBoundBit(RegisterBinding binding, out bool value)
        => Get(binding.Address.Area).TryGetEffectiveBoundBit(binding, out value);

    /// <summary>Attempts Get Desired Bound Bit without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryGetDesiredBoundBit(RegisterBinding binding, out bool value)
        => Get(binding.Address.Area).TryGetDesiredBoundBit(binding, out value);

    /// <summary>Stage Bound Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void StageBoundBit(RegisterBinding binding, bool value)
        => Get(binding.Address.Area).StageBoundBit(binding, value);

    /// <summary>Stage Word Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void StageWordBit(RegisterAddress address, int bitIndex, bool value)
        => Get(address.Area).StageWordBit(address.UnitIndex, bitIndex, value);

    /// <summary>Publish Bits operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void PublishBits(RegisterAreaId area, long startBit, int bitCount, ReadOnlySpan<byte> packed)
        => Get(area).PublishBits(startBit, bitCount, packed);

    /// <summary>Attempts Read Bits without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryReadBits(RegisterAreaId area, long startBit, int bitCount, Span<byte> destination)
        => Get(area).TryReadBits(startBit, bitCount, destination);

    /// <summary>Attempts Read Effective Bits without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryReadEffectiveBits(RegisterAreaId area, long startBit, int bitCount, Span<byte> destination)
        => Get(area).TryReadEffectiveBits(startBit, bitCount, destination);

    /// <summary>Stage Bits operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void StageBits(RegisterAreaId area, long startBit, int bitCount, ReadOnlySpan<byte> packed)
        => Get(area).StageBits(startBit, bitCount, packed);

    /// <summary>Reads or copies copy desired bits within the declared range and owning publication domain.</summary>
    public bool CopyDesiredBits(RegisterAreaId area, long startBit, int bitCount, Span<byte> destination)
        => Get(area).CopyDesiredBits(startBit, bitCount, destination);

    /// <summary>Has Dirty Bits operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public bool HasDirtyBits(RegisterAreaId area, long startBit, int bitCount)
        => Get(area).HasDirtyBits(startBit, bitCount);

    /// <summary>Clear Dirty Bits operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void ClearDirtyBits(RegisterAreaId area, long startBit, int bitCount)
        => Get(area).ClearDirtyBits(startBit, bitCount);

    /// <summary>Clear Dirty Bits If Unchanged operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public bool ClearDirtyBitsIfUnchanged(RegisterAreaId area, long startBit, int bitCount, ReadOnlySpan<byte> successfulWrite)
        => Get(area).ClearDirtyBitsIfUnchanged(startBit, bitCount, successfulWrite);

    internal PendingRegisterWrite CapturePendingWrite(RegisterAreaId area, long start, int count)
        => Get(area).CapturePendingWrite(start, count);

    internal void CompletePendingWrite(PendingRegisterWrite snapshot, int offset, int count,
        ReadOnlySpan<byte> successfulWrite)
        => Get(snapshot.Area).CompletePendingWrite(snapshot, offset, count, successfulWrite);

    private AreaStore Get(RegisterAreaId area)
        => _areas.TryGetValue(area, out var store)
            ? store
            : throw new KeyNotFoundException($"Register area '{area}' is not registered.");

    private sealed class AreaStore : ISignalGeneration
    {
        private long _generation;
        private long _generationEpoch;
        long ISignalGeneration.Generation => Interlocked.Read(ref _generation);
        bool ISignalGeneration.IsCurrent(long generation) => Interlocked.Read(ref _generation) == generation
            && Interlocked.Read(ref _generationEpoch) == _owner.ObservationEpoch
            && (_owner._isEligible?.Invoke() ?? true);
        internal void InvalidateGeneration()
        {
            Interlocked.Increment(ref _generation);
            Interlocked.Exchange(ref _generationEpoch, _owner.ObservationEpoch);
        }
        private readonly object _desiredGate = new();
        private readonly object _publishGate = new();
        internal object ObservationGate => _publishGate;
        private (long Start, long End, long MaxEnd, Action<bool> Callback)[] _observers = [];
        private readonly Dictionary<Action<bool>, (long Start, long End)> _registrations = new();
        private bool _observersDirty;
        internal void AddObserver(long start, int count, Action<bool> callback)
        {
            lock (_publishGate)
            {
                _registrations.Add(callback, (start, start + count));
                _observersDirty = true;
            }
        }
        internal void RemoveObserver(Action<bool> callback)
        {
            lock (_publishGate)
            {
                if (!_registrations.Remove(callback)) return;
                _observersDirty = true;
                if (_registrations.Count == 0) { _observers = []; _observersDirty = false; }
            }
        }
        private (long Start, long End, long MaxEnd, Action<bool> Callback)[] ObservationSnapshot()
        {
            if (!_observersDirty) return _observers;
            _observers = _registrations.Select(entry => (entry.Value.Start, entry.Value.End, 0L, entry.Key))
                .OrderBy(entry => entry.Start).ToArray();
            long maximum = 0;
            for (int i = 0; i < _observers.Length; i++)
            { maximum = Math.Max(maximum, _observers[i].End); _observers[i].MaxEnd = maximum; }
            _observersDirty = false;
            return _observers;
        }
        internal void NotifyObservers(bool complete)
        { lock (_publishGate) { foreach (var entry in ObservationSnapshot()) entry.Callback(complete); } }
        private void NotifyRange(long start, int count)
        {
            var observers = ObservationSnapshot();
            int low = 0, high = observers.Length;
            while (low < high) { int mid = low + (high - low) / 2; if (observers[mid].MaxEnd <= start) low = mid + 1; else high = mid; }
            long end = start + count;
            for (int i = low; i < observers.Length && observers[i].Start < end; i++)
                if (observers[i].End > start) observers[i].Callback(false);
        }
        private readonly RegisterShadowStore _owner;
        private readonly ObservationHistory _history;
        private readonly byte[] _observed;
        private readonly byte[] _desired;
        private readonly long[] _pageVersions;
        // DATA-01: page versions protect consistency, not coverage. One bit per native unit/bit.
        private readonly long[] _observedValid;
        private readonly ulong[] _dirty;
        // Sparse pending metadata avoids an eight-byte revision array for every address.
        private readonly Dictionary<long, PendingUnit> _pending = new();
        private long _desiredRevision;
        private readonly record struct PendingUnit(ulong Mask, long Revision);
        private readonly int _pageSizeBytes;

        public AreaStore(RegisterAreaDescriptor descriptor, RegisterShadowStore owner)
        {
            descriptor.Validate();
            Descriptor = descriptor;
            _owner = owner;
            _history = new ObservationHistory(owner._clock);

            if (descriptor.Addressing == RegisterAddressingMode.Bit)
            {
                int byteCount = checked((int)((descriptor.Capacity + 7L) / 8L));
                _observed = new byte[byteCount];
                _desired = new byte[byteCount];
                _pageSizeBytes = Math.Max(PageUnitCount / 8, 32);
                _dirty = new ulong[Math.Max(1, checked((int)((descriptor.Capacity + 63L) / 64L)))];
            }
            else
            {
                int byteCount = checked((int)(descriptor.Capacity * descriptor.UnitBytes));
                _observed = new byte[byteCount];
                _desired = new byte[byteCount];
                _pageSizeBytes = Math.Max(PageUnitCount * descriptor.UnitBytes, 64);
                _dirty = new ulong[Math.Max(1, checked((int)((descriptor.Capacity + 63L) / 64L)))];
            }

            _pageVersions = new long[Math.Max(1, (_observed.Length + _pageSizeBytes - 1) / _pageSizeBytes)];
            _observedValid = new long[checked((int)((descriptor.Capacity + 63L) / 64L))];
        }

        public RegisterAreaDescriptor Descriptor { get; }

        internal bool TryReadObservedSnapshot(long start, int count, Span<byte> raw, out ObservationMetadata metadata)
        {
            lock (_publishGate)
            {
                bool hasValue = Descriptor.Addressing == RegisterAddressingMode.Bit
                    ? TryReadBits(start, count, raw) : TryReadUnits(start, count, raw);
                metadata = _history.Read(start, count, _owner.ObservationEpoch);
                return hasValue && metadata.Complete;
            }
        }

        internal void MarkObservedError(long start, int count)
        {
            if (Descriptor.Addressing == RegisterAddressingMode.Bit) ValidateBitRange(start, count);
            else ValidateUnitRange(start, count);
            lock (_publishGate) { _history.Fail(start, count); InvalidateGeneration(); NotifyRange(start, count); }
        }

        public bool TryReadUnits(long startUnit, int unitCount, Span<byte> destination)
        {
            if (Descriptor.Addressing != RegisterAddressingMode.Unit)
                throw new InvalidOperationException("The area is bit addressed.");
            ValidateUnitRange(startUnit, unitCount);
            int bytes = checked(unitCount * Descriptor.UnitBytes);
            if (destination.Length < bytes) throw new ArgumentException("Destination too small.", nameof(destination));
            return TryReadObservedBytes(checked((int)(startUnit * Descriptor.UnitBytes)), bytes, destination[..bytes]);
        }

        public bool TryReadEffectiveUnits(long startUnit, int unitCount, Span<byte> destination)
        {
            if (Descriptor.Addressing != RegisterAddressingMode.Unit)
                throw new InvalidOperationException("The area is bit addressed.");
            ValidateUnitRange(startUnit, unitCount);
            int bytes = checked(unitCount * Descriptor.UnitBytes);
            if (destination.Length < bytes) throw new ArgumentException("Destination too small.", nameof(destination));

            lock (_desiredGate)
            {
                if (AreAllDirtyUnsafe(startUnit, unitCount))
                {
                    CopyDesiredUnitsUnsafe(startUnit, unitCount, destination[..bytes]);
                    return true;
                }
                if (!TryReadObservedBytesWithVersions(checked((int)(startUnit * Descriptor.UnitBytes)),
                        bytes, destination[..bytes], startUnit, unitCount, includeDesired: true))
                    return false;
                for (int i = 0; i < unitCount; i++)
                {
                    long unit = checked(startUnit + i);
                    if (!IsDirtyUnsafe(unit)) continue;
                    int offset = checked(i * Descriptor.UnitBytes);
                    ulong mask = _pending[unit].Mask;
                    for (int b = 0; b < Descriptor.UnitBytes; b++)
                    {
                        byte byteMask = (byte)(mask >> (b * 8));
                        destination[offset + b] = (byte)((destination[offset + b] & ~byteMask) |
                            (_desired[checked((int)(unit * Descriptor.UnitBytes)) + b] & byteMask));
                    }
                }
            }
            return true;
        }

        public void PublishUnits(long startUnit, ReadOnlySpan<byte> source, SignalObservationSource observationSource = SignalObservationSource.ReadBack,
            long? observedTick = null, DateTimeOffset? observedAt = null, bool retainMatchingReadBack = false)
        {
            if (Descriptor.Addressing != RegisterAddressingMode.Unit)
                throw new InvalidOperationException("The area is bit addressed.");
            if (source.Length == 0 || source.Length % Descriptor.UnitBytes != 0)
                throw new ArgumentException("Source length must be a positive multiple of the native unit size.", nameof(source));

            int unitCount = checked(source.Length / Descriptor.UnitBytes);
            ValidateUnitRange(startUnit, unitCount);
            // Serialize observed publication and desired-baseline maintenance together.
            // Otherwise two publishers can update the baseline in reverse order.
            lock (_publishGate)
            {
                int offset = checked((int)(startUnit * Descriptor.UnitBytes));
                // A matching held refresh adds no observation. Keep the existing source, version and age.
                if (retainMatchingReadBack && source.SequenceEqual(_observed.AsSpan(offset, source.Length))
                    && HasCoherentReadBack(startUnit, unitCount))
                    return;
                PublishObservedBytes(offset, source);
                _history.Publish(startUnit, unitCount, _owner.ObservationEpoch, observationSource, observedTick, observedAt);
                lock (_desiredGate)
                {
                    // Device state becomes the desired baseline only where no staged write exists.
                    for (int i = 0; i < unitCount; i++)
                    {
                        long unit = checked(startUnit + i);
                        ulong mask = _pending.TryGetValue(unit, out var pending) ? pending.Mask : 0;
                        for (int b = 0; b < Descriptor.UnitBytes; b++)
                        {
                            int target = checked((int)(unit * Descriptor.UnitBytes)) + b;
                            byte byteMask = (byte)(mask >> (b * 8));
                            _desired[target] = (byte)((_desired[target] & byteMask) |
                                (source[i * Descriptor.UnitBytes + b] & ~byteMask));
                        }
                    }
                }
                NotifyRange(startUnit, unitCount);
            }
        }

        public void StageUnits(long startUnit, ReadOnlySpan<byte> source)
        {
            ValidateWriteAccess();
            if (Descriptor.Addressing != RegisterAddressingMode.Unit)
                throw new InvalidOperationException("The area is bit addressed.");
            if (source.Length == 0 || source.Length % Descriptor.UnitBytes != 0)
                throw new ArgumentException("Source length must be a positive multiple of the native unit size.", nameof(source));

            int unitCount = checked(source.Length / Descriptor.UnitBytes);
            ValidateUnitRange(startUnit, unitCount);
            int offset = checked((int)(startUnit * Descriptor.UnitBytes));
            lock (_desiredGate)
            {
                source.CopyTo(_desired.AsSpan(offset, source.Length));
                MarkDirtyUnsafe(startUnit, unitCount, true);
            }
        }

        public void StageBinding(RegisterBinding binding, ReadOnlySpan<byte> logicalValue)
        {
            binding.ValidateAgainst(Descriptor, forWrite: true);
            if (Descriptor.Addressing != RegisterAddressingMode.Unit)
                throw new InvalidOperationException("Binding staging requires a unit-addressed area.");
            if (logicalValue.Length != binding.LogicalByteCount)
                throw new ArgumentException("Logical value length does not match binding.", nameof(logicalValue));

            int physicalUnits = binding.GetPhysicalUnitCount(Descriptor);
            ValidateUnitRange(binding.Address.UnitIndex, physicalUnits);
            int physicalBytes = checked(physicalUnits * Descriptor.UnitBytes);
            ValidateBindingSlice(binding, physicalBytes);

            int valueOffset = checked((int)(binding.Address.UnitIndex * Descriptor.UnitBytes) + binding.ValueByteOffset);
            if (Descriptor.Access == RegisterAccess.WriteOnly &&
                (valueOffset % Descriptor.UnitBytes != 0 || logicalValue.Length % Descriptor.UnitBytes != 0))
                throw new NotSupportedException("Partial write-only units require an atomic mask-write provider.");
            lock (_desiredGate)
            {
                logicalValue.CopyTo(_desired.AsSpan(valueOffset, logicalValue.Length));
                MarkPendingByteRangeUnsafe(valueOffset, logicalValue.Length);
            }
        }

        public bool CopyDesiredUnits(long startUnit, int unitCount, Span<byte> destination)
        {
            ValidateUnitRange(startUnit, unitCount);
            int bytes = checked(unitCount * Descriptor.UnitBytes);
            if (destination.Length < bytes) throw new ArgumentException("Destination too small.", nameof(destination));
            lock (_desiredGate)
            {
                CopyDesiredUnitsUnsafe(startUnit, unitCount, destination[..bytes]);
            }
            return true;
        }

        private void CopyDesiredUnitsUnsafe(long startUnit, int unitCount, Span<byte> destination)
        {
            int bytes = checked(unitCount * Descriptor.UnitBytes);
            _desired.AsSpan(checked((int)(startUnit * Descriptor.UnitBytes)), bytes).CopyTo(destination[..bytes]);
        }

        public bool HasDirtyUnits(long startUnit, int unitCount)
        {
            ValidateUnitRange(startUnit, unitCount);
            lock (_desiredGate)
            {
                return HasDirtyUnsafe(startUnit, unitCount);
            }
        }

        public void ClearDirtyUnits(long startUnit, int unitCount)
        {
            ValidateUnitRange(startUnit, unitCount);
            lock (_desiredGate) MarkDirtyUnsafe(startUnit, unitCount, false);
        }

        public bool ClearDirtyUnitsIfUnchanged(long startUnit, int unitCount, ReadOnlySpan<byte> successfulWrite)
        {
            ValidateUnitRange(startUnit, unitCount);
            int bytes = checked(unitCount * Descriptor.UnitBytes);
            if (successfulWrite.Length < bytes) throw new ArgumentException("Successful write buffer is too small.", nameof(successfulWrite));
            int offset = checked((int)(startUnit * Descriptor.UnitBytes));
            lock (_desiredGate)
            {
                if (!_desired.AsSpan(offset, bytes).SequenceEqual(successfulWrite[..bytes])) return false;
                MarkDirtyUnsafe(startUnit, unitCount, false);
                return true;
            }
        }

        public bool TryGetWordBit(long unitIndex, int bitIndex, out bool value)
        {
            ValidateUnitRange(unitIndex, 1);
            if (Descriptor.NativeUnitBits is < 8 or > 64) throw new NotSupportedException();
            if (bitIndex < 0 || bitIndex >= Descriptor.NativeUnitBits) throw new ArgumentOutOfRangeException(nameof(bitIndex));

            int bytes = Descriptor.UnitBytes;
            Span<byte> raw = stackalloc byte[8];
            if (!TryReadObservedBytes(checked((int)(unitIndex * bytes)), bytes, raw[..bytes]))
            {
                value = false;
                return false;
            }
            value = ExtractBit(raw[..bytes], bitIndex, Descriptor.ByteOrder, Descriptor.BitOrder);
            return true;
        }

        public bool TryGetEffectiveWordBit(long unitIndex, int bitIndex, out bool value)
        {
            ValidateUnitRange(unitIndex, 1);
            if (Descriptor.NativeUnitBits is < 8 or > 64) throw new NotSupportedException();
            if (bitIndex < 0 || bitIndex >= Descriptor.NativeUnitBits) throw new ArgumentOutOfRangeException(nameof(bitIndex));

            int bytes = Descriptor.UnitBytes;
            Span<byte> raw = stackalloc byte[8];
            Span<byte> requested = stackalloc byte[8];
            requested.Clear();
            SetBit(requested[..bytes], bitIndex, true, Descriptor.ByteOrder, Descriptor.BitOrder);
            lock (_desiredGate)
            {
                if (_pending.TryGetValue(unitIndex, out var pending))
                {
                    bool staged = true;
                    for (int b = 0; b < bytes; b++)
                        if (((byte)(pending.Mask >> (b * 8)) & requested[b]) != requested[b]) staged = false;
                    if (staged)
                    {
                        CopyDesiredUnitsUnsafe(unitIndex, 1, raw[..bytes]);
                        value = ExtractBit(raw[..bytes], bitIndex, Descriptor.ByteOrder, Descriptor.BitOrder);
                        return true;
                    }
                }
            }
            if (!TryReadEffectiveUnits(unitIndex, 1, raw[..bytes]))
            {
                value = false;
                return false;
            }
            value = ExtractBit(raw[..bytes], bitIndex, Descriptor.ByteOrder, Descriptor.BitOrder);
            return true;
        }

        public bool TryGetBoundBit(RegisterBinding binding, out bool value)
        {
            return TryGetBoundBit(binding, effective: false, desiredOnly: false, out value);
        }

        public bool TryGetEffectiveBoundBit(RegisterBinding binding, out bool value)
        {
            return TryGetBoundBit(binding, effective: true, desiredOnly: false, out value);
        }

        public bool TryGetDesiredBoundBit(RegisterBinding binding, out bool value)
        {
            return TryGetBoundBit(binding, effective: false, desiredOnly: true, out value);
        }

        private bool TryGetBoundBit(RegisterBinding binding, bool effective, bool desiredOnly, out bool value)
        {
            if (Descriptor.Addressing == RegisterAddressingMode.Bit)
            {
                int bitCount = Math.Max(1, binding.PhysicalUnitCount);
                int bytes = (bitCount + 7) / 8;
                Span<byte> packed = stackalloc byte[1];
                byte[]? rented = null;
                Span<byte> source = bytes <= 1 ? packed : (rented = ArrayPool<byte>.Shared.Rent(bytes));
                try
                {
                    bool bitStable;
                    if (desiredOnly)
                    {
                        lock (_desiredGate)
                        {
                            bitStable = IsRangeKnownUnsafe(binding.Address.UnitIndex, bitCount, includeDesired: true);
                            if (bitStable) CopyDesiredBits(binding.Address.UnitIndex, bitCount, source[..bytes]);
                        }
                    }
                    else if (effective)
                    {
                        bitStable = TryReadEffectiveBits(binding.Address.UnitIndex, bitCount, source[..bytes]);
                    }
                    else
                    {
                        bitStable = TryReadBits(binding.Address.UnitIndex, bitCount, source[..bytes]);
                    }
                    if (!bitStable)
                    {
                        value = false;
                        return false;
                    }
                    value = (source[0] & 1) != 0;
                    return true;
                }
                finally
                {
                    if (rented is not null) ArrayPool<byte>.Shared.Return(rented);
                }
            }

            int physicalUnits = binding.GetPhysicalUnitCount(Descriptor);
            int physicalBytes = checked(physicalUnits * Descriptor.UnitBytes);
            int logicalBytes = binding.Layout.PhysicalByteCount;
            if (physicalBytes > 8 || logicalBytes > physicalBytes)
            {
                value = false;
                return false;
            }
            ValidateBindingSlice(binding, physicalBytes);
            Span<byte> raw = stackalloc byte[8];
            if (effective || desiredOnly)
            {
                Span<byte> requestedMask = stackalloc byte[8];
                requestedMask.Clear();
                RegisterCodec.SetBitValue(binding, requestedMask[..logicalBytes], true);
                lock (_desiredGate)
                {
                    bool staged = true;
                    for (int i = 0; i < physicalBytes; i++)
                    {
                        byte requested = requestedMask[i];
                        if (requested == 0) continue;
                        long unit = binding.Address.UnitIndex + i / Descriptor.UnitBytes;
                        byte mask = _pending.TryGetValue(unit, out var pending)
                            ? (byte)(pending.Mask >> ((i % Descriptor.UnitBytes) * 8)) : (byte)0;
                        if ((mask & requested) != requested) { staged = false; break; }
                    }
                    if (staged)
                    {
                        CopyDesiredUnitsUnsafe(binding.Address.UnitIndex, physicalUnits, raw[..physicalBytes]);
                        value = RegisterCodec.DecodeBitValue(binding, raw[..logicalBytes]);
                        return true;
                    }
                }
            }
            bool stable;
            if (desiredOnly)
            {
                lock (_desiredGate)
                {
                    stable = IsRangeKnownUnsafe(binding.Address.UnitIndex, physicalUnits, includeDesired: true);
                    if (stable) CopyDesiredUnitsUnsafe(binding.Address.UnitIndex, physicalUnits, raw[..physicalBytes]);
                }
            }
            else if (effective)
            {
                stable = TryReadEffectiveUnits(binding.Address.UnitIndex, physicalUnits, raw[..physicalBytes]);
            }
            else
            {
                stable = TryReadUnits(binding.Address.UnitIndex, physicalUnits, raw[..physicalBytes]);
            }
            if (!stable)
            {
                value = false;
                return false;
            }
            value = RegisterCodec.DecodeBitValue(binding, raw.Slice(binding.ValueByteOffset, logicalBytes));
            return true;
        }

        public void StageBoundBit(RegisterBinding binding, bool value)
        {
            binding.ValidateAgainst(Descriptor, forWrite: true);
            if (!binding.IsBitBinding) throw new ArgumentException("Binding is not BIT.", nameof(binding));
            if (Descriptor.Addressing == RegisterAddressingMode.Bit)
            {
                Span<byte> packed = stackalloc byte[1];
                if (value) packed[0] = 1;
                StageBits(binding.Address.UnitIndex, 1, packed);
                return;
            }

            int physicalUnits = binding.GetPhysicalUnitCount(Descriptor);
            int physicalBytes = checked(physicalUnits * Descriptor.UnitBytes);
            if (physicalBytes > 8) throw new NotSupportedException("Bit views larger than 64 bits are not supported.");
            if (Descriptor.Access == RegisterAccess.WriteOnly)
                throw new NotSupportedException("Partial write-only units require an atomic mask-write provider.");
            ValidateBindingSlice(binding, physicalBytes);

            Span<byte> raw = stackalloc byte[8];
            Span<byte> mask = stackalloc byte[8];
            mask.Clear();
            RegisterCodec.SetBitValue(binding, mask[..binding.Layout.PhysicalByteCount], true);
            lock (_desiredGate)
            {
                CopyDesiredUnitsUnsafe(binding.Address.UnitIndex, physicalUnits, raw[..physicalBytes]);
                RegisterCodec.SetBitValue(binding, raw.Slice(binding.ValueByteOffset, binding.Layout.PhysicalByteCount), value);
                raw[..physicalBytes].CopyTo(_desired.AsSpan(checked((int)(binding.Address.UnitIndex * Descriptor.UnitBytes)), physicalBytes));
                MarkPendingByteMasksUnsafe(checked((int)(binding.Address.UnitIndex * Descriptor.UnitBytes)), mask[..physicalBytes]);
            }
        }

        public void StageWordBit(long unitIndex, int bitIndex, bool value)
        {
            ValidateWriteAccess();
            if (Descriptor.Addressing != RegisterAddressingMode.Unit)
                throw new InvalidOperationException("The area is bit addressed.");
            if (Descriptor.Access == RegisterAccess.WriteOnly)
                throw new NotSupportedException("Partial write-only units require an atomic mask-write provider.");
            ValidateUnitRange(unitIndex, 1);
            int bytes = Descriptor.UnitBytes;
            if (bitIndex < 0 || bitIndex >= Descriptor.NativeUnitBits) throw new ArgumentOutOfRangeException(nameof(bitIndex));
            if (bytes > 8) throw new NotSupportedException();

            Span<byte> raw = stackalloc byte[8];
            Span<byte> mask = stackalloc byte[8];
            mask.Clear();
            SetBit(mask[..bytes], bitIndex, true, Descriptor.ByteOrder, Descriptor.BitOrder);
            lock (_desiredGate)
            {
                CopyDesiredUnitsUnsafe(unitIndex, 1, raw[..bytes]);
                SetBit(raw[..bytes], bitIndex, value, Descriptor.ByteOrder, Descriptor.BitOrder);
                raw[..bytes].CopyTo(_desired.AsSpan(checked((int)(unitIndex * bytes)), bytes));
                MarkPendingByteMasksUnsafe(checked((int)(unitIndex * bytes)), mask[..bytes]);
            }
        }

        public void PublishBits(long startBit, int bitCount, ReadOnlySpan<byte> packed, SignalObservationSource observationSource = SignalObservationSource.ReadBack,
            long? observedTick = null, DateTimeOffset? observedAt = null, bool retainMatchingReadBack = false)
        {
            if (Descriptor.Addressing != RegisterAddressingMode.Bit)
                throw new InvalidOperationException("The area is unit addressed.");
            ValidateBitRange(startBit, bitCount);
            int bytes = (bitCount + 7) / 8;
            if (packed.Length < bytes) throw new ArgumentException("Packed source is too small.", nameof(packed));

            lock (_publishGate)
            {
                if (retainMatchingReadBack && bitCount == 1 && GetBitInArray(_observed, startBit) == GetBitFromPacked(packed, 0)
                    && HasCoherentReadBack(startBit, bitCount))
                    return;
                int byteStart = checked((int)(startBit / 8));
                int byteEnd = checked((int)((startBit + bitCount + 7) / 8));
                int sourceShift = checked((int)(startBit % 8));
                int firstPage = byteStart / _pageSizeBytes;
                int lastPage = (byteEnd - 1) / _pageSizeBytes;

                for (int page = firstPage; page <= lastPage; page++)
                    Interlocked.Increment(ref _pageVersions[page]);

                for (int targetByte = byteStart; targetByte < byteEnd; targetByte++)
                {
                    int relativeBitBase = (targetByte - byteStart) * 8 - sourceShift;
                    byte current = _observed[targetByte];
                    for (int bit = 0; bit < 8; bit++)
                    {
                        int logicalBit = relativeBitBase + bit;
                        if (logicalBit < 0 || logicalBit >= bitCount) continue;
                        byte mask = (byte)(1 << bit);
                        if (GetBitFromPacked(packed, logicalBit)) current |= mask;
                        else current &= (byte)~mask;
                    }
                    _observed[targetByte] = current;
                }

                MarkObservedValidUnsafe(startBit, bitCount);
                _history.Publish(startBit, bitCount, _owner.ObservationEpoch, observationSource, observedTick, observedAt);

                for (int page = firstPage; page <= lastPage; page++)
                    Interlocked.Increment(ref _pageVersions[page]);

                lock (_desiredGate)
                {
                    for (int i = 0; i < bitCount; i++)
                    {
                        long bit = checked(startBit + i);
                        if (!IsDirtyUnsafe(bit)) SetBitInArray(_desired, bit, GetBitFromPacked(packed, i));
                    }
                }
                NotifyRange(startBit, bitCount);
            }
        }

        public bool TryReadBits(long startBit, int bitCount, Span<byte> destination)
            => TryReadBitsCore(startBit, bitCount, destination, includeDesired: false);

        // includeDesired is used only while holding _desiredGate.
        private bool TryReadBitsCore(long startBit, int bitCount, Span<byte> destination, bool includeDesired)
        {
            if (Descriptor.Addressing != RegisterAddressingMode.Bit)
                throw new InvalidOperationException("The area is unit addressed.");
            ValidateBitRange(startBit, bitCount);
            int bytes = (bitCount + 7) / 8;
            if (destination.Length < bytes) throw new ArgumentException("Destination too small.", nameof(destination));
            destination[..bytes].Clear();

            int byteStart = checked((int)(startBit / 8));
            int byteEnd = checked((int)((startBit + bitCount + 7) / 8));
            int count = byteEnd - byteStart;
            byte[]? rented = null;
            Span<byte> snapshot = count <= 256
                ? stackalloc byte[256]
                : (rented = ArrayPool<byte>.Shared.Rent(count));
            try
            {
                for (int attempt = 0; attempt < 4; attempt++)
                {
                    if (!TryReadObservedBytesWithVersions(byteStart, count, snapshot[..count],
                            startBit, bitCount, includeDesired))
                        continue;

                    int shift = checked((int)(startBit % 8));
                    for (int i = 0; i < bitCount; i++)
                    {
                        int sourceBit = shift + i;
                        if (((snapshot[sourceBit / 8] >> (sourceBit % 8)) & 1) != 0)
                            destination[i / 8] |= (byte)(1 << (i % 8));
                    }
                    return true;
                }
                return false;
            }
            finally
            {
                if (rented is not null) ArrayPool<byte>.Shared.Return(rented);
            }
        }

        public bool TryReadEffectiveBits(long startBit, int bitCount, Span<byte> destination)
        {
            if (Descriptor.Addressing != RegisterAddressingMode.Bit)
                throw new InvalidOperationException("The area is unit addressed.");
            ValidateBitRange(startBit, bitCount);
            int bytes = (bitCount + 7) / 8;
            if (destination.Length < bytes) throw new ArgumentException("Destination too small.", nameof(destination));
            destination[..bytes].Clear();

            lock (_desiredGate)
            {
                if (AreAllDirtyUnsafe(startBit, bitCount))
                {
                    for (int i = 0; i < bitCount; i++)
                        if (GetBitInArray(_desired, startBit + i))
                            destination[i / 8] |= (byte)(1 << (i % 8));
                    return true;
                }
                if (!TryReadBitsCore(startBit, bitCount, destination, includeDesired: true)) return false;
                for (int i = 0; i < bitCount; i++)
                {
                    long bit = checked(startBit + i);
                    if (IsDirtyUnsafe(bit))
                    {
                        byte mask = (byte)(1 << (i % 8));
                        if (GetBitInArray(_desired, bit)) destination[i / 8] |= mask;
                        else destination[i / 8] &= (byte)~mask;
                    }
                }
            }
            return true;
        }

        public void StageBits(long startBit, int bitCount, ReadOnlySpan<byte> packed)
        {
            ValidateWriteAccess();
            if (Descriptor.Addressing != RegisterAddressingMode.Bit)
                throw new InvalidOperationException("The area is unit addressed.");
            ValidateBitRange(startBit, bitCount);
            int bytes = (bitCount + 7) / 8;
            if (packed.Length < bytes) throw new ArgumentException("Packed source is too small.", nameof(packed));
            lock (_desiredGate)
            {
                for (int i = 0; i < bitCount; i++)
                {
                    long bit = checked(startBit + i);
                    SetBitInArray(_desired, bit, GetBitFromPacked(packed, i));
                    SetPendingUnsafe(bit, 1);
                }
            }
        }

        public bool CopyDesiredBits(long startBit, int bitCount, Span<byte> destination)
        {
            if (Descriptor.Addressing != RegisterAddressingMode.Bit)
                throw new InvalidOperationException("The area is unit addressed.");
            ValidateBitRange(startBit, bitCount);
            int bytes = (bitCount + 7) / 8;
            if (destination.Length < bytes) throw new ArgumentException("Destination too small.", nameof(destination));
            destination[..bytes].Clear();
            lock (_desiredGate)
            {
                for (int i = 0; i < bitCount; i++)
                    if (GetBitInArray(_desired, checked(startBit + i)))
                        destination[i / 8] |= (byte)(1 << (i % 8));
            }
            return true;
        }

        public bool HasDirtyBits(long startBit, int bitCount)
        {
            ValidateBitRange(startBit, bitCount);
            lock (_desiredGate)
            {
                return HasDirtyUnsafe(startBit, bitCount);
            }
        }

        public void ClearDirtyBits(long startBit, int bitCount)
        {
            ValidateBitRange(startBit, bitCount);
            lock (_desiredGate)
            {
                for (int i = 0; i < bitCount; i++) SetDirtyUnsafe(startBit + i, false);
            }
        }

        public bool ClearDirtyBitsIfUnchanged(long startBit, int bitCount, ReadOnlySpan<byte> successfulWrite)
        {
            ValidateBitRange(startBit, bitCount);
            int bytes = (bitCount + 7) / 8;
            if (successfulWrite.Length < bytes) throw new ArgumentException("Successful write buffer is too small.", nameof(successfulWrite));
            lock (_desiredGate)
            {
                for (int i = 0; i < bitCount; i++)
                {
                    bool expected = GetBitFromPacked(successfulWrite, i);
                    if (GetBitInArray(_desired, startBit + i) != expected) return false;
                }
                for (int i = 0; i < bitCount; i++) SetDirtyUnsafe(startBit + i, false);
                return true;
            }
        }

        private bool HasCoherentReadBack(long start, int count)
        {
            var observed = _history.Read(start, count, _owner.ObservationEpoch);
            return observed.Complete && observed.CurrentEpoch && !observed.HasError
                && observed.Source == SignalObservationSource.ReadBack && observed.Version == observed.OldestVersion;
        }

        private bool TryReadObservedBytes(int offset, int count, Span<byte> destination)
            => TryReadObservedBytesWithVersions(offset, count, destination,
                offset / Descriptor.UnitBytes, count / Descriptor.UnitBytes, includeDesired: false);

        private void PublishObservedBytes(int offset, ReadOnlySpan<byte> source)
        {
            lock (_publishGate)
            {
                int firstPage = offset / _pageSizeBytes;
                int lastPage = (offset + source.Length - 1) / _pageSizeBytes;

                // Mark every affected page as being updated before touching any of them.
                // This prevents a multi-page reader from observing a mixture of old/new pages.
                for (int page = firstPage; page <= lastPage; page++)
                    Interlocked.Increment(ref _pageVersions[page]);

                int remaining = source.Length;
                int sourceOffset = 0;
                int currentOffset = offset;
                while (remaining > 0)
                {
                    int page = currentOffset / _pageSizeBytes;
                    int pageStart = page * _pageSizeBytes;
                    int copyStart = Math.Max(currentOffset, pageStart);
                    int copyEnd = Math.Min(offset + source.Length, pageStart + _pageSizeBytes);
                    int count = copyEnd - copyStart;
                    source.Slice(sourceOffset, count).CopyTo(_observed.AsSpan(copyStart, count));
                    currentOffset += count;
                    sourceOffset += count;
                    remaining -= count;
                }

                MarkObservedValidUnsafe(offset / Descriptor.UnitBytes, source.Length / Descriptor.UnitBytes);

                for (int page = firstPage; page <= lastPage; page++)
                    Interlocked.Increment(ref _pageVersions[page]);
            }
        }

        private bool TryReadObservedBytesWithVersions(int offset, int count, Span<byte> destination,
            long validityStart, int validityCount, bool includeDesired)
        {
            int firstPage = offset / _pageSizeBytes;
            int lastPage = (offset + count - 1) / _pageSizeBytes;
            int pageCount = lastPage - firstPage + 1;

            Span<long> versions = stackalloc long[64];
            long[]? rentedVersions = null;
            if (pageCount > versions.Length)
            {
                rentedVersions = ArrayPool<long>.Shared.Rent(pageCount);
                versions = rentedVersions.AsSpan(0, pageCount);
            }

            try
            {
                for (int attempt = 0; attempt < 4; attempt++)
                {
                    bool stable = true;
                    for (int i = 0; i < pageCount; i++)
                    {
                        long version = Volatile.Read(ref _pageVersions[firstPage + i]);
                        versions[i] = version;
                        if ((version & 1L) != 0) { stable = false; break; }
                    }
                    if (!stable) continue;
                    if (!IsRangeKnownUnsafe(validityStart, validityCount, includeDesired)) return false;

                    _observed.AsSpan(offset, count).CopyTo(destination);
                    // DATA-04: complete data/coverage reads before checking publication versions.
                    Thread.MemoryBarrier();
                    for (int i = 0; i < pageCount; i++)
                    {
                        long current = Volatile.Read(ref _pageVersions[firstPage + i]);
                        if (current != versions[i] || (current & 1L) != 0) { stable = false; break; }
                    }
                    if (stable) return true;
                }
                return false;
            }
            finally
            {
                if (rentedVersions is not null) ArrayPool<long>.Shared.Return(rentedVersions);
            }
        }

        // The caller holds _publishGate; coverage is published before page versions become even.
        private void MarkObservedValidUnsafe(long start, int count)
        {
            while (count > 0)
            {
                int word = checked((int)(start >> 6));
                int shift = (int)(start & 63);
                int take = Math.Min(count, 64 - shift);
                ulong mask = (ulong.MaxValue >> (64 - take)) << shift;
                ulong previous = unchecked((ulong)Volatile.Read(ref _observedValid[word]));
                Volatile.Write(ref _observedValid[word], unchecked((long)(previous | mask)));
                start += take;
                count -= take;
            }
        }

        private bool IsRangeKnownUnsafe(long start, int count, bool includeDesired)
        {
            while (count > 0)
            {
                int word = checked((int)(start >> 6));
                int shift = (int)(start & 63);
                int take = Math.Min(count, 64 - shift);
                ulong mask = (ulong.MaxValue >> (64 - take)) << shift;
                ulong known = unchecked((ulong)Volatile.Read(ref _observedValid[word]));
                if (includeDesired && (known & mask) != mask)
                {
                    // A partial mask does not make an unknown native unit fully available.
                    // _desiredGate is held by the caller.
                    for (int i = 0; i < take; i++)
                        if (_pending.TryGetValue(start + i, out var pending) && pending.Mask == FullUnitMask)
                            known |= 1UL << (shift + i);
                }
                if ((known & mask) != mask) return false;
                start += take;
                count -= take;
            }
            return true;
        }

        private bool AreAllDirtyUnsafe(long startUnit, int unitCount)
        {
            for (int i = 0; i < unitCount; i++)
                if (!_pending.TryGetValue(startUnit + i, out var pending) || pending.Mask != FullUnitMask) return false;
            return true;
        }

        private bool HasDirtyUnsafe(long startUnit, int unitCount)
        {
            while (unitCount > 0)
            {
                int word = checked((int)(startUnit >> 6));
                int shift = (int)(startUnit & 63);
                int take = Math.Min(unitCount, 64 - shift);
                ulong mask = (ulong.MaxValue >> (64 - take)) << shift;
                if ((_dirty[word] & mask) != 0) return true;
                startUnit += take;
                unitCount -= take;
            }
            return false;
        }

        private void MarkDirtyUnsafe(long startUnit, int unitCount, bool value)
        {
            for (int i = 0; i < unitCount; i++)
                if (value) SetPendingUnsafe(startUnit + i, FullUnitMask);
                else SetDirtyUnsafe(startUnit + i, false);
        }

        private bool IsDirtyUnsafe(long index)
        {
            int word = checked((int)(index >> 6));
            int bit = (int)(index & 63);
            return ((_dirty[word] >> bit) & 1UL) != 0;
        }

        private void SetDirtyUnsafe(long index, bool value)
        {
            int word = checked((int)(index >> 6));
            int bit = (int)(index & 63);
            ulong mask = 1UL << bit;
            if (value) _dirty[word] |= mask;
            else { _dirty[word] &= ~mask; _pending.Remove(index); }
        }

        private ulong FullUnitMask => Descriptor.NativeUnitBits == 64
            ? ulong.MaxValue : (1UL << Descriptor.NativeUnitBits) - 1;

        private void SetPendingUnsafe(long unit, ulong mask)
        {
            if (mask == 0) return;
            if (_pending.TryGetValue(unit, out var old)) mask |= old.Mask;
            _pending[unit] = new PendingUnit(mask, checked(++_desiredRevision));
            SetDirtyUnsafe(unit, true);
        }

        private void MarkPendingByteRangeUnsafe(int offset, int count)
        {
            while (count > 0)
            {
                int inUnit = offset % Descriptor.UnitBytes;
                int take = Math.Min(count, Descriptor.UnitBytes - inUnit);
                ulong mask = take == 8 ? ulong.MaxValue : ((1UL << (take * 8)) - 1) << (inUnit * 8);
                SetPendingUnsafe(offset / Descriptor.UnitBytes, mask);
                offset += take;
                count -= take;
            }
        }

        private void MarkPendingByteMasksUnsafe(int offset, ReadOnlySpan<byte> masks)
        {
            for (int i = 0; i < masks.Length;)
            {
                long unit = (offset + i) / Descriptor.UnitBytes;
                ulong mask = 0;
                do
                {
                    mask |= (ulong)masks[i] << (((offset + i) % Descriptor.UnitBytes) * 8);
                    i++;
                } while (i < masks.Length && (offset + i) / Descriptor.UnitBytes == unit);
                SetPendingUnsafe(unit, mask);
            }
        }

        public PendingRegisterWrite CapturePendingWrite(long start, int count)
        {
            ValidateUnitRange(start, count);
            var snapshot = new PendingRegisterWrite(Descriptor, start, count);
            lock (_desiredGate)
            {
                snapshot.Values.Clear();
                if (snapshot.IsBits)
                {
                    for (int i = 0; i < count; i++)
                        if (GetBitInArray(_desired, start + i)) snapshot.Values[i / 8] |= (byte)(1 << (i % 8));
                }
                else CopyDesiredUnitsUnsafe(start, count, snapshot.Values);
                for (int i = 0; i < count; i++)
                {
                    bool pending = _pending.TryGetValue(start + i, out var state);
                    snapshot.Masks[i] = pending ? state.Mask : 0;
                    snapshot.Revisions[i] = pending ? state.Revision : 0;
                }
            }
            return snapshot;
        }

        public void CompletePendingWrite(PendingRegisterWrite snapshot, int offset, int count,
            ReadOnlySpan<byte> successful)
        {
            if (offset < 0 || count <= 0 || offset + count > snapshot.Count)
                throw new ArgumentOutOfRangeException(nameof(offset));
            int bytes = snapshot.IsBits ? (count + 7) / 8 : checked(count * Descriptor.UnitBytes);
            if (successful.Length < bytes) throw new ArgumentException("Successful transfer is too small.", nameof(successful));
            lock (_desiredGate)
                for (int i = 0; i < count; i++)
                {
                    int captured = offset + i;
                    long unit = snapshot.Start + captured;
                    if (_pending.TryGetValue(unit, out var current) &&
                        current.Revision == snapshot.Revisions[captured] &&
                        snapshot.MatchesSuccessfulUnit(captured, i, successful))
                        SetDirtyUnsafe(unit, false);
                }
        }

        private void ValidateBindingSlice(RegisterBinding binding, int physicalBytes)
        {
            if (binding.ValueByteOffset < 0 || binding.LogicalByteCount < 0 || checked(binding.ValueByteOffset + binding.LogicalByteCount) > physicalBytes)
                throw new ArgumentOutOfRangeException(nameof(binding), "Binding logical value does not fit in its physical storage span.");
        }

        private void ValidateWriteAccess()
        {
            if (Descriptor.Access == RegisterAccess.ReadOnly)
                throw new InvalidOperationException($"Register area '{Descriptor.Id}' is read-only.");
        }

        private void ValidateUnitRange(long startUnit, int unitCount)
        {
            if (startUnit < 0 || unitCount <= 0 || checked(startUnit + unitCount) > Descriptor.Capacity)
                throw new ArgumentOutOfRangeException(nameof(startUnit));
        }

        private void ValidateBitRange(long startBit, int bitCount)
        {
            if (startBit < 0 || bitCount <= 0 || checked(startBit + bitCount) > Descriptor.Capacity)
                throw new ArgumentOutOfRangeException(nameof(startBit));
        }

        private static bool ExtractBit(ReadOnlySpan<byte> raw, int bitIndex, ByteOrder byteOrder, BitOrder bitOrder)
        {
            int byteIndex = bitIndex / 8;
            int bitInByte = bitIndex % 8;
            if (byteOrder == ByteOrder.Big)
                byteIndex = raw.Length - 1 - byteIndex;
            int effectiveBit = bitOrder == BitOrder.LeastSignificantBitFirst ? bitInByte : 7 - bitInByte;
            return ((raw[byteIndex] >> effectiveBit) & 1) != 0;
        }

        private static void SetBit(Span<byte> raw, int bitIndex, bool value, ByteOrder byteOrder, BitOrder bitOrder)
        {
            int byteIndex = bitIndex / 8;
            int bitInByte = bitIndex % 8;
            if (byteOrder == ByteOrder.Big)
                byteIndex = raw.Length - 1 - byteIndex;
            int effectiveBit = bitOrder == BitOrder.LeastSignificantBitFirst ? bitInByte : 7 - bitInByte;
            byte mask = (byte)(1 << effectiveBit);
            if (value) raw[byteIndex] |= mask;
            else raw[byteIndex] &= (byte)~mask;
        }

        private static void WriteBitsToArray(byte[] target, long startBit, int bitCount, ReadOnlySpan<byte> packed)
        {
            for (int i = 0; i < bitCount; i++) SetBitInArray(target, startBit + i, GetBitFromPacked(packed, i));
        }

        private static bool GetBitFromPacked(ReadOnlySpan<byte> packed, int index)
            => ((packed[index / 8] >> (index % 8)) & 1) != 0;

        private static bool GetBitInArray(byte[] array, long bit)
        {
            int index = checked((int)bit);
            return ((array[index / 8] >> (index % 8)) & 1) != 0;
        }

        private static void SetBitInArray(byte[] array, long bit, bool value)
        {
            int index = checked((int)bit);
            byte mask = (byte)(1 << (index % 8));
            int byteIndex = index / 8;
            if (value) array[byteIndex] |= mask;
            else array[byteIndex] &= (byte)~mask;
        }

    }
}

