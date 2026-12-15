using System.Buffers;
using System.Threading.Channels;
using RegWeave.Codecs;
using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>
/// Owns one transport, one shadow store, one compiled scan plan and one runtime worker.
/// Application threads never call a native or network transport directly.
/// </summary>
public sealed partial class ControllerRuntime : IDisposable, IAsyncDisposable, ISignalGeneration
{
    long ISignalGeneration.Generation => _store.ObservationEpoch;
    bool ISignalGeneration.IsCurrent(long generation) => _store.ObservationEpoch == generation
        && Volatile.Read(ref _disposed) == 0 && Volatile.Read(ref _stopRequested) == 0
        && (Health.State == ConnectionState.Online || IsSimulation && !HasStarted);
    private readonly object _lifecycleGate = new();
    private readonly IRegisterTransport _transport;
    private readonly RegisterAreaCatalog _catalog;
    private readonly IReadOnlyDictionary<RegisterAreaId, RegisterAreaDescriptor> _descriptors;
    private readonly RegisterScanPlan _scanPlan;
    private readonly RegisterShadowStore _store;
    private readonly Channel<RuntimeCommandBase> _commands;
    private readonly CancellationTokenSource _disposeCts = new();
    private readonly Dictionary<string, byte> _completedOneShots = new(StringComparer.Ordinal);
    private readonly Dictionary<string, IOutputDelivery> _outputsById = new(StringComparer.Ordinal);
    private IOutputDelivery[] _outputs = Array.Empty<IOutputDelivery>();
    private int _nextOutput;
    private bool _startedOnce;
    private bool _bindingsComplete;

    /// <summary>Closes output composition; cached read-only projections remain available.</summary>
    public void CompleteBindings()
    {
        lock (_lifecycleGate) { ThrowIfDisposed(); _bindingsComplete = true; }
    }
    private long _outputEpoch, _outputConnection;
    internal long OutputEpoch => Interlocked.Read(ref _outputEpoch);
    internal long OutputConnection => Interlocked.Read(ref _outputConnection);
    /// <summary>Unique endpoint lifetime identity; never compare revisions from unrelated devices.</summary>
    public Guid EndpointInstanceId { get; } = Guid.NewGuid();
    private long _lastScanPlanVersion;
    private Thread? _worker;
    private CancellationTokenSource? _runCts;
    private readonly AutoResetEvent _workAvailable = new(false);
    private readonly ControllerRuntimeOptions _options;
    private int _waitingCommands;
    private long _queueHighWaterMark;
    private long _directTimeouts;
    private long _maximumScanLatenessTicks;
    private long _maximumCommandDurationTicks, _maximumScanDurationTicks, _maximumWakeLatenessTicks;
    private int _stopRequested;
    private bool _stopObservationInvalidated;
    private bool _resourcesReleased;
    private bool _transportClosePending;
    private TransportCleanupException? _cleanupFailure;
    private int _disposed;
    private int _workerThreadId;
    private int _consecutiveFailures;
    private bool _successPending;
    private int _retryCount;
    private DateTimeOffset _nextRetryAt;
    private long _nextRetryTimestamp;
    private bool _retrySuppressed;
    private bool _retryScheduled;
    private IoResult _lastConnectionFailure;
    private long _nextProbeTimestamp;
    private DateTimeOffset? _lastSuccessAt;
    private DateTimeOffset? _lastFailureAt;
    private ConnectionHealthSnapshot _health = new(ConnectionState.Stopped, null, null, 0, 0, null, ErrorClass.None, null, null);

    /// <summary>Creates the cyclic range worker with explicit transport ownership and bounded execution options.</summary>
    public ControllerRuntime(
        RegisterAreaCatalog catalog,
        IRegisterTransport transport,
        TimeSpan? scanInterval = null,
        TimeSpan? healthProbeInterval = null, ControllerRuntimeOptions? options = null)
    {
        _options = options ?? new ControllerRuntimeOptions();
        _options.Validate();
        if (_options.RangeFailureDiagnosticsCapacity > 0)
            _rangeFailures = new(_options.RangeFailureDiagnosticsCapacity);
        _commands = Channel.CreateBounded<RuntimeCommandBase>(new BoundedChannelOptions(_options.CommandQueueCapacity)
        {
            SingleReader = false, SingleWriter = false, AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait
        });
        _catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
        _catalog.Freeze();
        _transport = transport ?? throw new ArgumentNullException(nameof(transport));
        _store = new RegisterShadowStore(_catalog, _options.TimeProvider,
            () => Volatile.Read(ref _stopRequested) == 0 && !IsDisposed
                && (Health.State == ConnectionState.Online || IsSimulation && !HasStarted));
        _scanPlan = new RegisterScanPlan(_catalog, _options.MaxDirectReadBytes, _options.MaxDirectReadRequests);
        if (_transport is RegWeave.Transports.InMemoryRegisterTransport simulation) simulation.Initialize(_store);
        _descriptors = _catalog.Areas.ToDictionary(static x => x.Id);
        ScanInterval = scanInterval.GetValueOrDefault(TimeSpan.FromMilliseconds(10));
        HealthProbeInterval = healthProbeInterval.GetValueOrDefault(TimeSpan.FromSeconds(1));
        if (ScanInterval <= TimeSpan.Zero || ScanInterval.TotalMilliseconds > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(scanInterval));
        if (HealthProbeInterval <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(healthProbeInterval));
        InitializeMetrics();
    }

    /// <summary>Unresolved cleanup failure; ownership remains with this runtime.</summary>
    public TransportCleanupException? CleanupFailure => Volatile.Read(ref _cleanupFailure);
    /// <summary>Is Disposed operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public bool IsDisposed => Volatile.Read(ref _disposed) != 0;
    /// <summary>True after the first worker start; remains true after Stop (initialization gate).</summary>
    public bool HasStarted => Volatile.Read(ref _startedOnce);
    /// <summary>Advanced shadow-state infrastructure; arbitrary mutation bypasses typed ownership and qualification contracts.</summary>
    public RegisterShadowStore Store => _store;
    /// <summary>Scan Plan value within the owning register, layout or provider contract.</summary>
    public RegisterScanPlan ScanPlan => _scanPlan;
    /// <summary>Scan Interval value within the owning register, layout or provider contract.</summary>
    public TimeSpan ScanInterval { get; }
    /// <summary>Health Probe Interval value within the owning register, layout or provider contract.</summary>
    public TimeSpan HealthProbeInterval { get; }
    /// <summary>Detached endpoint connection/recovery status.</summary>
    public ConnectionHealthSnapshot Health
    {
        get
        {
            var health = Volatile.Read(ref _health);
            return Volatile.Read(ref _stopRequested) != 0 && health.State is not (ConnectionState.Stopping or ConnectionState.Stopped or ConnectionState.Disposed)
                ? health with { State = ConnectionState.Stopping, IsPeerVerified = false } : health;
        }
    }
    /// <summary>Pending Command Count value within the owning register, layout or provider contract.</summary>
    public int PendingCommandCount => _commands.Reader.Count;
    /// <summary>Waiting Command Count operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public int WaitingCommandCount => Volatile.Read(ref _waitingCommands);
    /// <summary>Maximum queued direct commands; outstanding admission is bounded separately.</summary>
    public int CommandQueueCapacity => _options.CommandQueueCapacity;
    /// <summary>Command Queue High Water Mark operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public long CommandQueueHighWaterMark => Interlocked.Read(ref _queueHighWaterMark);
    /// <summary>Direct Operation Timeout Count operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public long DirectOperationTimeoutCount => Interlocked.Read(ref _directTimeouts);
    /// <summary>Maximum Scan Lateness operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public TimeSpan MaximumScanLateness => TimeSpan.FromSeconds(
        Interlocked.Read(ref _maximumScanLatenessTicks) / (double)_options.TimeProvider.TimestampFrequency);

    /// <summary>Longest executing direct command, including provider and publication work.</summary>
    public TimeSpan MaximumCommandDuration => TimeSpan.FromSeconds(
        Interlocked.Read(ref _maximumCommandDurationTicks) / (double)_options.TimeProvider.TimestampFrequency);

    /// <summary>Longest scan pass, including automatic outputs, observed reads and cache publication.</summary>
    public TimeSpan MaximumScanDuration => TimeSpan.FromSeconds(
        Interlocked.Read(ref _maximumScanDurationTicks) / (double)_options.TimeProvider.TimestampFrequency);

    /// <summary>Maximum elapsed time past an intended timed worker wake-up. Command/event wake-ups are excluded.</summary>
    public TimeSpan MaximumWakeLateness => TimeSpan.FromSeconds(
        Interlocked.Read(ref _maximumWakeLatenessTicks) / (double)_options.TimeProvider.TimestampFrequency);

    private static void UpdateMaximum(ref long value, long candidate)
    {
        long observed = Interlocked.Read(ref value);
        while (candidate > observed)
        {
            long actual = Interlocked.CompareExchange(ref value, candidate, observed);
            if (actual == observed) break;
            observed = actual;
        }
    }
    /// <summary>Validated bound for application-owner drain and runtime worker shutdown waits.</summary>
    public TimeSpan ShutdownTimeout => _options.ShutdownTimeout;

    /// <summary>True only for an explicitly selected isolated in-memory endpoint.</summary>
    public bool IsSimulation => _transport is RegWeave.Transports.InMemoryRegisterTransport;

    /// <summary>Publishes development feedback in an in-memory device without granting production write permissions.</summary>
    public void SetSimulatedValue<T>(RegisterDefinition<T> definition, T value)
    {
        ThrowIfDisposed();
        if (_transport is not RegWeave.Transports.InMemoryRegisterTransport simulation)
            throw new InvalidOperationException("Feedback injection requires an explicitly simulated endpoint.");
        simulation.SetValue(definition, value, _store);
    }

    /// <summary>Whether runtime connection status permits online operation; does not qualify every individual signal.</summary>
    public bool IsConnected => Volatile.Read(ref _stopRequested) == 0 && Health.State is ConnectionState.Online or ConnectionState.Degraded;

    /// <summary>Creates an observed-cache view only; it does not enroll cyclic acquisition.</summary>
    public InputSignal<T> BindInput<T>(RegisterDefinition<T> definition, TimeSpan freshnessThreshold)
    {
        ThrowIfDisposed();
        if (freshnessThreshold <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(freshnessThreshold));
        var (descriptor, decodeBytes) = ValidateReadableDefinition(definition);
        return new(this, definition, descriptor, freshnessThreshold, decodeBytes);
    }

    private (RegisterAreaDescriptor Descriptor, int DecodeBytes) ValidateReadableDefinition<T>(RegisterDefinition<T> definition)
    {
        ArgumentNullException.ThrowIfNull(definition);
        if (definition.Access == RegisterAccess.WriteOnly)
            throw new InvalidOperationException($"Signal '{definition.Id}' is write-only.");
        definition.ValidateAgainst(_catalog);
        var descriptor = GetDescriptor(definition.Binding.Address.Area);
        bool nativeBits = descriptor.Addressing == RegisterAddressingMode.Bit;
        if (nativeBits ? !_transport.Capabilities.SupportsBitRead : !_transport.Capabilities.SupportsUnitRead)
            throw new NotSupportedException($"Signal '{definition.Id}': transport does not support reads in '{descriptor.Id}'.");
        if (nativeBits && definition.Binding.PhysicalUnitCount != 1)
            throw new ArgumentException($"Signal '{definition.Id}': a Boolean input selects exactly one native bit.", nameof(definition));
        int scalarBytes = definition.Binding.FixedScalarBytes;
        if (scalarBytes != 0 && definition.Binding.LogicalByteCount != scalarBytes)
            throw new ArgumentException($"Signal '{definition.Id}': logical scalar extent is incorrect.", nameof(definition));
        int decodeBytes = nativeBits ? 1 : definition.Binding.IsBitBinding ? definition.Binding.Layout.PhysicalByteCount
            : definition.Binding.ValueType == BuiltInValueTypes.Ascii ? definition.Binding.Layout.PhysicalByteCount
            : scalarBytes > 1 ? checked((scalarBytes + definition.Binding.Layout.UnitBytes - 1)
                / definition.Binding.Layout.UnitBytes * definition.Binding.Layout.UnitBytes)
            : definition.Binding.LogicalByteCount;
        if (definition.Binding.ValueByteOffset + decodeBytes > definition.Binding.GetPhysicalByteCount(descriptor)
            || (definition.Binding.ValueType == BuiltInValueTypes.DateTime && definition.Binding.Layout.PhysicalByteCount < 12))
            throw new ArgumentException($"Signal '{definition.Id}': physical extent does not contain the codec's padded value.", nameof(definition));
        return (descriptor, decodeBytes);
    }

    internal SignalObservation<T> CreateObservation<T>(InputSignal<T> signal)
        => new(_store.ObservationGate(signal.Definition.Binding.Address.Area),
            () => { ThrowIfDisposed(); signal.TryRead(out var sample); return sample; }, _options.TimeProvider,
            () => IsSimulation && !HasStarted ? TimeSpan.MaxValue : signal.FreshnessThreshold,
            callback => _store.AddObserver(signal.Definition.Binding, callback),
            callback => _store.RemoveObserver(signal.Definition.Binding.Address.Area, callback));

    internal bool TryReadSample<T>(InputSignal<T> signal, out SignalSample<T> sample)
    {
        // Bound cache handles can outlive transport ownership during UI teardown.
        // The managed image remains readable; QualifySample revokes control use.
        var binding = signal.Definition.Binding;
        int bytes = binding.GetPhysicalByteCount(signal.Descriptor);
        byte[]? rented = null;
        Span<byte> raw = bytes <= 256 ? stackalloc byte[256] : (rented = ArrayPool<byte>.Shared.Rent(bytes));
        try
        {
            long epoch = _store.ObservationEpoch;
            bool hasValue = _store.TryReadObservedSnapshot(binding, raw[..bytes], out var metadata);
            T value = default!;
            // A multi-unit scalar assembled from separate publications can be a plausible but false value.
            bool invalidData = hasValue && binding.FixedScalarBytes > 0 && binding.PhysicalUnitCount > 1
                && metadata.Version != metadata.OldestVersion;
            if (invalidData) hasValue = false;
            if (hasValue)
            {
                try { value = RegisterCodec.Decode<T>(binding, raw.Slice(binding.ValueByteOffset, signal.DecodeByteCount)); }
                catch (ArgumentOutOfRangeException) when (binding.ValueType == BuiltInValueTypes.DateTime)
                { hasValue = false; invalidData = true; }
                catch (FormatException)
                { hasValue = false; invalidData = true; }
            }
            SignalQuality quality = QualifySample(signal, hasValue, invalidData, metadata, epoch);
            sample = new(value, hasValue, quality, metadata.UpdatedAt, metadata.Age,
                metadata.Version, metadata.OldestVersion, metadata.Source);
            return hasValue;
        }
        finally { if (rented is not null) ArrayPool<byte>.Shared.Return(rented); }
    }

    private SignalQuality QualifySample<T>(InputSignal<T> signal, bool hasValue, bool invalidData,
        ObservationMetadata metadata, long epoch)
    {
        var state = Health.State;
        return Volatile.Read(ref _disposed) != 0 || Volatile.Read(ref _stopRequested) != 0 ? SignalQuality.Disconnected
                : invalidData ? SignalQuality.InvalidData : metadata.HasError ? SignalQuality.CommunicationError
                : !hasValue ? SignalQuality.Uninitialized
                : IsSimulation && !HasStarted && metadata.Source == SignalObservationSource.ReadBack ? SignalQuality.Good
                : state is ConnectionState.Stopped or ConnectionState.Stopping or ConnectionState.Starting
                    or ConnectionState.Connecting or ConnectionState.Disposed ? SignalQuality.Disconnected
                : state is ConnectionState.Offline or ConnectionState.Reconnecting or ConnectionState.Degraded ? SignalQuality.CommunicationError
                : !metadata.CurrentEpoch || epoch != _store.ObservationEpoch
                    || metadata.Source != SignalObservationSource.ReadBack || metadata.Age >= signal.FreshnessThreshold
                    ? SignalQuality.Stale : SignalQuality.Good;
    }

    internal bool TryCopySample(InputSignal<byte[]> signal, Memory<byte> destination,
        out SignalSample<ReadOnlyMemory<byte>> sample)
    {
        var binding = signal.Definition.Binding;
        int bytes = binding.GetPhysicalByteCount(signal.Descriptor);
        int logicalBytes = signal.DecodeByteCount;
        if (destination.Length < logicalBytes) throw new ArgumentException("Destination must hold the complete logical byte block.", nameof(destination));
        byte[]? rented = null;
        Span<byte> raw = bytes <= 256 ? stackalloc byte[256] : (rented = ArrayPool<byte>.Shared.Rent(bytes));
        try
        {
            long epoch = _store.ObservationEpoch;
            bool hasValue = _store.TryReadObservedSnapshot(binding, raw[..bytes], out var metadata);
            var quality = QualifySample(signal, hasValue, false, metadata, epoch);
            if (hasValue) raw.Slice(binding.ValueByteOffset, logicalBytes).CopyTo(destination.Span);
            sample = new(hasValue ? destination[..logicalBytes] : ReadOnlyMemory<byte>.Empty,
                hasValue, quality, metadata.UpdatedAt, metadata.Age, metadata.Version,
                metadata.OldestVersion, metadata.Source);
            return hasValue;
        }
        finally { if (rented is not null) ArrayPool<byte>.Shared.Return(rented); }
    }

    private IoResult ReadObservedTransport(RegisterRange range, Span<byte> raw)
    {
        try
        {
            var result = VerifyTransferCount(ReadProvider(range, raw), range.UnitCount);
            if (!result.IsSuccess) _store.MarkObservedError(range);
            return result;
        }
        catch { _store.MarkObservedError(range); throw; }
    }

    private IoResult ReadObservedTransportBits(RegisterBitRange range, Span<byte> raw)
    {
        try
        {
            var result = VerifyTransferCount(ReadProviderBits(range, raw), range.BitCount);
            if (!result.IsSuccess) _store.MarkObservedError(range);
            return result;
        }
        catch { _store.MarkObservedError(range); throw; }
    }

    /// <summary>Creates  Command using validated native addressing and explicit value representation.</summary>
    public OutputSignal<T> BindCommand<T>(RegisterDefinition<T> definition, OutputOwnership ownership,
        TimeSpan? observationFreshness = null)
        => BindOutput(definition, new(OutputDeliveryMode.ExplicitCommit, TimeSpan.Zero,
            OutputRecoveryPolicy.RequireRestage, ownership, OutputSemantics.NonIdempotentCommand), observationFreshness);

    /// <summary>Advanced typed owner binding; prefer ControllerDevice.Output for alias-aware composition.</summary>
    public OutputSignal<T> BindOutput<T>(RegisterDefinition<T> definition, OutputDeliveryPolicy policy,
        TimeSpan? observationFreshness = null)
    {
        lock (_lifecycleGate)
        {
            ThrowIfDisposed(); ArgumentNullException.ThrowIfNull(definition); ArgumentNullException.ThrowIfNull(policy);
            policy.Validate(_options.TimeProvider);
            if (_outputsById.TryGetValue(definition.Id, out var existing))
            {
                if (existing is OutputSignal<T> typed && ReferenceEquals(typed.Definition, definition)
                    && typed.Policy == policy && typed.Observed?.FreshnessThreshold == observationFreshness) return typed;
                throw new InvalidOperationException($"Output '{definition.Id}' is already bound with another definition or policy.");
            }
            if (_startedOnce || _bindingsComplete) throw new InvalidOperationException("Bind outputs during device initialization, before its first Start.");
            if (definition.Access == RegisterAccess.ReadOnly) throw new InvalidOperationException($"Output '{definition.Id}' is read-only.");
            definition.ValidateAgainst(_catalog);
            var binding = definition.Binding; var descriptor = GetDescriptor(binding.Address.Area);
            bool nativeBits = descriptor.Addressing == RegisterAddressingMode.Bit;
            if (nativeBits ? !_transport.Capabilities.SupportsBitWrite : !_transport.Capabilities.SupportsUnitWrite)
                throw new NotSupportedException($"Output '{definition.Id}': provider cannot write this area.");
            if (nativeBits && binding.PhysicalUnitCount != 1)
                throw new ArgumentException("A Boolean output selects exactly one native bit.", nameof(definition));
            if (nativeBits && (binding.ValueByteOffset != 0 || binding.ValueByteCountOverride != 0 || binding.BitIndex != -1))
                throw new ArgumentException("Native Boolean outputs do not use byte slices or register-bit indexes.", nameof(definition));
            int limit = descriptor.MaxWriteUnits;
            if (binding.PhysicalUnitCount > limit)
                throw new NotSupportedException("Oversized output payloads require the structured block commit API.");
            int scalarBytes = binding.FixedScalarBytes;
            if (scalarBytes != 0 && binding.LogicalByteCount != scalarBytes)
                throw new ArgumentException("Incorrect output scalar extent.", nameof(definition));
            if (binding.ValueType == BuiltInValueTypes.Ascii && binding.LogicalByteCount != binding.Layout.PhysicalByteCount)
                throw new ArgumentException("ASCII output requires its explicit full wire extent.", nameof(definition));
            int encodeBytes = nativeBits ? 1 : binding.ValueType == BuiltInValueTypes.Bytes ? binding.LogicalByteCount
                : scalarBytes == 1 ? 1 : binding.Layout.PhysicalByteCount;
            int physicalBytes = binding.GetPhysicalByteCount(descriptor);
            if (binding.ValueByteOffset + encodeBytes > physicalBytes || scalarBytes > 0 && encodeBytes < scalarBytes)
                throw new ArgumentException("Output codec does not fit its physical extent.", nameof(definition));
            var mask = new byte[physicalBytes];
            if (nativeBits) mask[0] = 1; else RegisterCodec.CreatePhysicalValueMask(binding, mask);
            bool partial = !nativeBits && mask.Any(static b => b != 0xFF);
            if (policy.Mode == OutputDeliveryMode.ExplicitCommit && (physicalBytes > _options.MaxCommitBytes
                || partial && (binding.PhysicalUnitCount - 1) / descriptor.MaxReadUnits + 1 > _options.MaxCommitRequests))
                throw new NotSupportedException("Explicit output exceeds configured commit byte or baseline-request bounds.");
            if (partial && (descriptor.Access == RegisterAccess.WriteOnly || !_transport.Capabilities.SupportsUnitRead))
                throw new NotSupportedException("Partial output requires permitted baseline readback; native atomic mask writes are not implemented.");
            foreach (var output in _outputs)
                if (MasksOverlap(output, binding, descriptor, mask))
                    throw new InvalidOperationException($"Output '{definition.Id}' overlaps an existing typed output owner.");
            foreach (var block in _scanPlan.Snapshot().Writes)
                if (PhysicalOverlap(binding, block.Area, block.StartUnit, block.UnitCount))
                    throw new InvalidOperationException("Typed output overlaps legacy write-monitor ownership.");
            bool legacyDirty = nativeBits ? _store.HasDirtyBits(binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount)
                : _store.HasDirtyUnits(binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount);
            if (legacyDirty) throw new InvalidOperationException("Resolve existing legacy pending writes before binding a typed output.");
            if (definition.Access == RegisterAccess.WriteOnly && observationFreshness is not null)
                throw new InvalidOperationException("Write-only output cannot expose observed sampling.");
            InputSignal<T>? observed = observationFreshness is { } threshold ? BindInput(definition, threshold) : null;
            var signal = new OutputSignal<T>(this, definition, policy, descriptor, mask, encodeBytes, _options.TimeProvider, observed);
            _outputsById.Add(definition.Id, signal);
            Volatile.Write(ref _outputs, _outputsById.Values.ToArray());
            return signal;
        }
    }

    internal void EnsureOutputLifetime() => ThrowIfDisposed();
    internal long BeginOutputStage()
    {
        lock (_lifecycleGate)
        {
            ThrowIfDisposed();
            if (_worker is { IsAlive: true } && _stopRequested != 0)
                throw new InvalidOperationException("Shutdown is in progress; output staging is not accepted.");
            return OutputEpoch;
        }
    }
    internal void NotifyOutputStaged()
    { lock (_lifecycleGate) { if (!_resourcesReleased && _worker is { IsAlive: true }) _workAvailable.Set(); } }

    private static bool PhysicalOverlap(RegisterBinding binding, RegisterAreaId area, long start, int count)
        => binding.Address.Area == area && binding.Address.UnitIndex < checked(start + count)
            && start < checked(binding.Address.UnitIndex + binding.PhysicalUnitCount);

    private static bool MasksOverlap(IOutputDelivery existing, RegisterBinding binding, RegisterAreaDescriptor descriptor, byte[] mask)
    {
        if (!PhysicalOverlap(existing.Binding, binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount)) return false;
        if (descriptor.Addressing == RegisterAddressingMode.Bit) return true;
        long first = Math.Max(existing.Binding.Address.UnitIndex, binding.Address.UnitIndex);
        long end = Math.Min(existing.Binding.Address.UnitIndex + existing.Binding.PhysicalUnitCount,
            binding.Address.UnitIndex + binding.PhysicalUnitCount);
        var previous = existing.Mask.Span;
        int oldOffset = checked((int)(first - existing.Binding.Address.UnitIndex) * descriptor.UnitBytes);
        int newOffset = checked((int)(first - binding.Address.UnitIndex) * descriptor.UnitBytes);
        int bytes = checked((int)(end - first) * descriptor.UnitBytes);
        for (int i = 0; i < bytes; i++) if ((previous[oldOffset + i] & mask[newOffset + i]) != 0) return true;
        return false;
    }

    private bool HasTypedOutputOverlap(RegisterAreaId area, long start, int count)
    {
        foreach (var output in Volatile.Read(ref _outputs))
            if (PhysicalOverlap(output.Binding, area, start, count)) return true;
        return false;
    }
    private void EnsureNoTypedOutputOverlap(RegisterAreaId area, long start, int count)
    {
        if (HasTypedOutputOverlap(area, start, count))
            throw new InvalidOperationException("Use the bound OutputSignal.Stage API for this typed output owner.");
    }
    private void ValidateMonitorOwnership(RegisterMonitor monitor)
    {
        ArgumentNullException.ThrowIfNull(monitor);
        ArgumentNullException.ThrowIfNull(monitor.Binding);
        if (monitor.Mode is MonitorMode.CyclicWrite or MonitorMode.WriteOnce)
            EnsureNoTypedOutputOverlap(monitor.Binding.Address.Area, monitor.Binding.Address.UnitIndex, monitor.Binding.PhysicalUnitCount);
    }

    /// <summary>Advanced immediate scan enrollment; prefer typed Input and one Seal for batched composition.</summary>
    public void AddMonitor(RegisterMonitor monitor)
    {
        ThrowIfDisposed();
        lock (_lifecycleGate) { ValidateMonitorOwnership(monitor); _scanPlan.Add(monitor); }
    }
    /// <summary>Advanced batched scan enrollment; validates the whole set before publication.</summary>
    public void AddMonitors(IEnumerable<RegisterMonitor> monitors)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(monitors);
        var additions = monitors.ToArray();
        lock (_lifecycleGate)
        { foreach (var monitor in additions) ValidateMonitorOwnership(monitor); _scanPlan.AddRange(additions); }
    }

    /// <summary>Reads or copies read raw within the declared range and owning publication domain.</summary>
    public byte[] ReadRaw(RegisterRange range)
    {
        ThrowIfDisposed();
        var descriptor = GetDescriptor(range.Area);
        ValidateRange(range, descriptor);
        ValidateAccess(descriptor, forWrite: false);
        int bytes = checked(range.UnitCount * descriptor.UnitBytes);
        if (bytes > _options.MaxDirectReadBytes) throw new NotSupportedException("Raw read exceeds the configured byte bound.");
        var request = CreateAdmittedCommand(() => new ReadRawCommand(range, new byte[bytes]));
        ExecuteDirect(request).GetAwaiter().GetResult();
        return request.Buffer;
    }

    /// <summary>Write Raw operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void WriteRaw(RegisterRange range, ReadOnlySpan<byte> source, bool stageOnly = false)
    {
        ThrowIfDisposed();
        var descriptor = GetDescriptor(range.Area);
        ValidateRange(range, descriptor);
        ValidateAccess(descriptor, forWrite: true);
        EnsureNoTypedOutputOverlap(range.Area, range.StartUnit, range.UnitCount);
        int bytes = checked(range.UnitCount * descriptor.UnitBytes);
        if (source.Length < bytes) throw new ArgumentException("Source too small.", nameof(source));
        if (stageOnly)
        {
            lock (_lifecycleGate) { BeginOutputStage(); _store.StageUnits(range.Area, range.StartUnit, source[..bytes]); }
            return;
        }

        if (bytes > _options.MaxCommitBytes) throw new NotSupportedException("Raw write exceeds the configured byte bound.");
        ExecuteDirect(CreateAdmittedCommand(source[..bytes], data => new WriteRawCommand(range, data))).GetAwaiter().GetResult();
    }

    /// <summary>Reads or copies read raw bits within the declared range and owning publication domain.</summary>
    public byte[] ReadRawBits(RegisterBitRange range)
    {
        ThrowIfDisposed();
        var descriptor = GetDescriptor(range.Area);
        if (descriptor.Addressing != RegisterAddressingMode.Bit) throw new ArgumentException("Area is not bit addressed.", nameof(range));
        ValidateBitRange(range, descriptor);
        ValidateAccess(descriptor, forWrite: false);
        int bytes = checked((int)((range.BitCount + 7L) / 8));
        if (bytes > _options.MaxDirectReadBytes) throw new NotSupportedException("Raw read exceeds the configured byte bound.");
        var request = CreateAdmittedCommand(() => new ReadRawBitsCommand(range, new byte[bytes]));
        ExecuteDirect(request).GetAwaiter().GetResult();
        return request.Buffer;
    }

    /// <summary>Write Raw Bits operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void WriteRawBits(RegisterBitRange range, ReadOnlySpan<byte> source, bool stageOnly = false)
    {
        ThrowIfDisposed();
        var descriptor = GetDescriptor(range.Area);
        if (descriptor.Addressing != RegisterAddressingMode.Bit) throw new ArgumentException("Area is not bit addressed.", nameof(range));
        ValidateBitRange(range, descriptor);
        ValidateAccess(descriptor, forWrite: true);
        EnsureNoTypedOutputOverlap(range.Area, range.StartBit, range.BitCount);
        int bytes = checked((int)((range.BitCount + 7L) / 8));
        if (source.Length < bytes) throw new ArgumentException("Source too small.", nameof(source));
        if (stageOnly)
        {
            lock (_lifecycleGate) { BeginOutputStage(); _store.StageBits(range.Area, range.StartBit, range.BitCount, source[..bytes]); }
            return;
        }

        if (bytes > _options.MaxCommitBytes) throw new NotSupportedException("Raw write exceeds the configured byte bound.");
        ExecuteDirect(CreateAdmittedCommand(source[..bytes], data => new WriteRawBitsCommand(range, data))).GetAwaiter().GetResult();
    }

    /// <summary>Starts the endpoint worker; use Health to distinguish startup admission from an online connection.</summary>
    public int Start()
    {
        ThrowIfDisposed();
        if (Volatile.Read(ref _asynchronousStop) is { IsCompleted: false }
            || Volatile.Read(ref _asynchronousDisposal) is { IsCompleted: false }) return -1;
        lock (_lifecycleGate)
        {
            ThrowIfDisposed();
            if (_worker is { IsAlive: true }) return _stopRequested != 0 ? -1 : 0;
            if (CleanupFailure is { } cleanupFailure) throw cleanupFailure;
            _runCts?.Dispose();
            _runCts = CancellationTokenSource.CreateLinkedTokenSource(_disposeCts.Token);
            _store.InvalidateObservationEpoch();
            _stopObservationInvalidated = false;
            Volatile.Write(ref _stopRequested, 0);
            _retrySuppressed = false;
            _retryScheduled = false;
            _readTimeoutRetries.Clear();
            _readResumeIndex = 0;
            _nextRetryAt = _options.TimeProvider.GetUtcNow();
            _nextRetryTimestamp = _nextProbeTimestamp = _options.TimeProvider.GetTimestamp();
            PublishHealth(ConnectionState.Starting, null);
            _worker = new Thread(WorkerLoop) { IsBackground = true, Name = "ControllerRuntime" };
            Volatile.Write(ref _startedOnce, true);
            _worker.Start(_runCts.Token);
            return 0;
        }
    }

    /// <summary>Closes admission and pauses scheduling while retaining the transport owner.
    /// Call Stop after application operations drain; this method never establishes resource release.</summary>
    public void BeginStop()
    {
        lock (_lifecycleGate) { ThrowIfDisposed(); BeginStopCore(); }
    }

    // Caller holds the lifecycle gate. Dispose also uses this path after closing public admission.
    private void BeginStopCore()
    {
        if (_worker is not { IsAlive: true } || _runCts is null) return;
        if (!_stopObservationInvalidated)
        {
            _store.InvalidateObservationEpoch(); Interlocked.Increment(ref _outputEpoch);
            _stopObservationInvalidated = true;
        }
        Volatile.Write(ref _stopRequested, 1);
        PublishHealth(ConnectionState.Stopping, null);
        while (_commands.Reader.TryRead(out var pending))
        { pending.TryCancelPending(IoResult.Cancelled("Shutdown rejected queued work.")); pending.Retire(); }
        _workAvailable.Set();
    }
    /// <summary>Returns -1 while the worker retains ownership. Cleanup failures throw and remain retryable.</summary>
    public int Stop()
    {
        Thread? worker;
        lock (_lifecycleGate)
        {
            worker = _worker;
            if (worker is null || !worker.IsAlive)
            {
                if (_transportClosePending && _disposed == 0) TryCloseTransport();
                if (CleanupFailure is { } failure) throw failure;
                PublishHealth(_disposed != 0 ? ConnectionState.Disposed : ConnectionState.Stopped, null);
                return 0;
            }
            if (_runCts is not null)
            {
                BeginStopCore();
                _runCts.Cancel();
            }
        }
        // Never hold the lifecycle gate while waiting for worker finalization.
        if (worker == Thread.CurrentThread) return -1;
        if (!worker.Join(_options.ShutdownTimeout))
        {
            lock (_lifecycleGate)
            {
                if (_runCts is not null)
                    PublishHealth(ConnectionState.Stopping,
                        "Worker exit timed out; transport ownership is retained until the native call returns.",
                        errorClass: ErrorClass.Timeout);
            }
            return -1;
        }
        if (CleanupFailure is { } stoppedFailure) throw stoppedFailure;
        return 0;
    }

    /// <summary>Reads the declared physical units; complete transfer counts must be checked by the runtime.</summary>
    public T Read<T>(RegisterBinding binding, ReadPolicy policy = ReadPolicy.Cached)
    {
        ThrowIfDisposed();
        ValidateBinding(binding, forWrite: false);
        if (binding.ValueType == BuiltInValueTypes.Bit)
            return (T)(object)ReadBit(binding, policy);

        int bytes = RegisterCodec.RequiredBytes(binding);
        if (bytes > 4096)
            throw new NotSupportedException("Large typed reads should be performed with ReadRaw.");

        Span<byte> raw = bytes <= 1024 ? stackalloc byte[1024] : new byte[bytes];
        switch (policy)
        {
            case ReadPolicy.Cached:
                ReadCached(binding, raw[..bytes]);
                break;
            case ReadPolicy.Observed:
                ReadObserved(binding, raw[..bytes]);
                break;
            case ReadPolicy.Desired:
                ReadDesired(binding, raw[..bytes]);
                break;
            case ReadPolicy.Device:
            {
                ValidateDirectExtent(binding, forWrite: false);
                var request = CreateAdmittedCommand(() => new ReadCommand(binding, new byte[bytes]));
                ExecuteDirect(request).GetAwaiter().GetResult();
                request.Buffer.AsSpan().CopyTo(raw);
                break;
            }
            default:
                throw new ArgumentOutOfRangeException(nameof(policy));
        }
        return RegisterCodec.Decode<T>(binding, raw[..bytes]);
    }

    /// <summary>Reads or copies read bit within the declared range and owning publication domain.</summary>
    public bool ReadBit(RegisterBinding binding, ReadPolicy policy = ReadPolicy.Cached)
    {
        ThrowIfDisposed();
        ValidateBinding(binding, forWrite: false);
        if (binding.ValueType != BuiltInValueTypes.Bit) throw new ArgumentException("Binding is not BIT.", nameof(binding));
        var descriptor = GetDescriptor(binding.Address.Area);

        if (descriptor.Addressing == RegisterAddressingMode.Bit)
        {
            Span<byte> packed = stackalloc byte[1];
            switch (policy)
            {
                case ReadPolicy.Cached:
                    if (!_store.TryReadEffectiveBits(binding.Address.Area, binding.Address.UnitIndex, 1, packed))
                        throw new InvalidOperationException("Could not obtain a stable bit snapshot.");
                    break;
                case ReadPolicy.Observed:
                    if (!_store.TryReadBits(binding.Address.Area, binding.Address.UnitIndex, 1, packed))
                        throw new InvalidOperationException("No observed bit value is available yet.");
                    break;
                case ReadPolicy.Desired:
                    if (!_store.CopyDesiredBits(binding.Address.Area, binding.Address.UnitIndex, 1, packed))
                        throw new InvalidOperationException("No desired bit value is available.");
                    break;
                case ReadPolicy.Device:
                {
                    var request = CreateAdmittedCommand(() => new ReadBitCommand(binding, new byte[1]));
                    ExecuteDirect(request).GetAwaiter().GetResult();
                    request.Buffer.AsSpan(0, 1).CopyTo(packed);
                    break;
                }
                default:
                    throw new ArgumentOutOfRangeException(nameof(policy));
            }
            return (packed[0] & 1) != 0;
        }

        if (binding.BitIndex < 0) throw new ArgumentException("A word-bit binding requires BitIndex.", nameof(binding.BitIndex));
        return policy switch
        {
            ReadPolicy.Cached => _store.TryGetEffectiveBoundBit(binding, out bool effective)
                ? effective : throw new InvalidOperationException("No stable cached bit value is available yet."),
            ReadPolicy.Observed => _store.TryGetBoundBit(binding, out bool observed)
                ? observed : throw new InvalidOperationException("No observed bit value is available yet."),
            ReadPolicy.Desired => _store.TryGetDesiredBoundBit(binding, out bool desired) && desired,
            ReadPolicy.Device => ReadDeviceBit(binding, descriptor),
            _ => throw new ArgumentOutOfRangeException(nameof(policy))
        };
    }

    /// <summary>Writes the declared physical units; success is transport completion, not controller acknowledgement.</summary>
    public void Write<T>(RegisterBinding binding, T value, WritePolicy policy = WritePolicy.Stage)
    {
        ThrowIfDisposed();
        ValidateBinding(binding, forWrite: true);
        if (binding.ValueType == BuiltInValueTypes.Bit)
        {
            WriteBit(binding, Convert.ToBoolean(value), policy);
            return;
        }

        int bytes = RegisterCodec.RequiredBytes(binding);
        if (bytes > 4096) throw new NotSupportedException("Large typed writes should be performed with WriteRaw.");

        byte[]? rented = null;
        Span<byte> raw = bytes <= 1024 ? stackalloc byte[1024] : (rented = ArrayPool<byte>.Shared.Rent(bytes));
        try
        {
            RegisterCodec.Encode(binding, value!, raw[..bytes]);
            if (policy == WritePolicy.Stage)
            {
                lock (_lifecycleGate) { BeginOutputStage(); _store.StageBinding(binding, raw[..bytes]); }
            }
            else
            {
                // WriteThrough is intentionally not retained as a persistent desired intent.
                // Manual/command writes must never be silently replayed after reconnection.
                ValidateDirectExtent(binding, forWrite: true);
                ExecuteDirect(CreateAdmittedCommand(raw[..bytes], data => new WriteCommand(binding, data))).GetAwaiter().GetResult();
            }
        }
        finally
        {
            if (rented is not null) ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>Write Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void WriteBit(RegisterBinding binding, bool value, WritePolicy policy = WritePolicy.Stage)
    {
        ThrowIfDisposed();
        ValidateBinding(binding, forWrite: true);
        if (binding.ValueType != BuiltInValueTypes.Bit) throw new ArgumentException("Binding is not BIT.", nameof(binding));
        var descriptor = GetDescriptor(binding.Address.Area);

        if (descriptor.Addressing == RegisterAddressingMode.Bit)
        {
            Span<byte> packed = stackalloc byte[1];
            if (value) packed[0] = 1;
            if (policy == WritePolicy.Stage)
            {
                lock (_lifecycleGate) { BeginOutputStage(); _store.StageBits(binding.Address.Area, binding.Address.UnitIndex, 1, packed); }
            }
            else
                ExecuteDirect(CreateAdmittedCommand(packed, data => new WriteBitCommand(binding, data, true))).GetAwaiter().GetResult();
            return;
        }

        if (binding.BitIndex < 0) throw new ArgumentException("A word-bit binding requires BitIndex.", nameof(binding));
        if (policy == WritePolicy.Stage)
        {
            lock (_lifecycleGate) { BeginOutputStage(); _store.StageBoundBit(binding, value); }
        }
        else
        {
            // Write-through bit changes are command-like operations. Do not create a persistent
            // desired-state retry intent before the physical write succeeds. The command performs
            // its own serialized read-modify-write against the live device value.
            ValidateDirectExtent(binding, forWrite: true);
            ExecuteDirect(CreateAdmittedCommand(() => new WriteWordBitCommand(binding, value))).GetAwaiter().GetResult();
        }
    }

    private bool ReadDeviceBit(RegisterBinding binding, RegisterAreaDescriptor descriptor)
    {
        ValidateDirectExtent(binding, forWrite: false);
        var request = CreateAdmittedCommand(() => new ReadCommand(binding, new byte[checked(binding.GetPhysicalUnitCount(descriptor) * descriptor.UnitBytes)]));
        ExecuteDirect(request).GetAwaiter().GetResult();
        return _store.TryGetBoundBit(binding, out bool value) && value;
    }

    /// <summary>Reads or copies read observed within the declared range and owning publication domain.</summary>
    public void ReadObserved(RegisterBinding binding, Span<byte> raw)
    {
        ThrowIfDisposed();
        ValidateBinding(binding, forWrite: false);
        if (binding.ValueType == BuiltInValueTypes.Bit) throw new ArgumentException("BIT values require ReadBit.", nameof(binding));
        int logicalBytes = RegisterCodec.RequiredBytes(binding);
        if (raw.Length < logicalBytes) throw new ArgumentException("Destination too small.", nameof(raw));
        var descriptor = GetDescriptor(binding.Address.Area);
        if (descriptor.Addressing != RegisterAddressingMode.Unit)
            throw new ArgumentException("Binding targets a native bit area.", nameof(binding));
        int physicalUnits = binding.GetPhysicalUnitCount(descriptor);
        int physicalBytes = checked(physicalUnits * descriptor.UnitBytes);
        ValidateBindingSlice(binding, physicalBytes);
        byte[]? rented = null;
        Span<byte> physical = physicalBytes <= 256 ? stackalloc byte[256] : (rented = ArrayPool<byte>.Shared.Rent(physicalBytes));
        try
        {
            if (!_store.TryReadUnits(binding.Address.Area, binding.Address.UnitIndex, physicalUnits, physical[..physicalBytes]))
                throw new InvalidOperationException("No observed register value is available yet.");
            physical.Slice(binding.ValueByteOffset, logicalBytes).CopyTo(raw[..logicalBytes]);
        }
        finally { if (rented is not null) ArrayPool<byte>.Shared.Return(rented); }
    }

    /// <summary>Reads or copies read desired within the declared range and owning publication domain.</summary>
    public void ReadDesired(RegisterBinding binding, Span<byte> raw)
    {
        ThrowIfDisposed();
        ValidateBinding(binding, forWrite: false);
        if (binding.ValueType == BuiltInValueTypes.Bit) throw new ArgumentException("BIT values require ReadBit.", nameof(binding));
        int logicalBytes = RegisterCodec.RequiredBytes(binding);
        if (raw.Length < logicalBytes) throw new ArgumentException("Destination too small.", nameof(raw));
        var descriptor = GetDescriptor(binding.Address.Area);
        if (descriptor.Addressing != RegisterAddressingMode.Unit)
            throw new ArgumentException("Binding targets a native bit area.", nameof(binding));
        int physicalUnits = binding.GetPhysicalUnitCount(descriptor);
        int physicalBytes = checked(physicalUnits * descriptor.UnitBytes);
        ValidateBindingSlice(binding, physicalBytes);
        byte[]? rented = null;
        Span<byte> physical = physicalBytes <= 256 ? stackalloc byte[256] : (rented = ArrayPool<byte>.Shared.Rent(physicalBytes));
        try
        {
            _store.CopyDesiredUnits(binding.Address.Area, binding.Address.UnitIndex, physicalUnits, physical[..physicalBytes]);
            physical.Slice(binding.ValueByteOffset, logicalBytes).CopyTo(raw[..logicalBytes]);
        }
        finally { if (rented is not null) ArrayPool<byte>.Shared.Return(rented); }
    }

    /// <summary>Reads or copies read cached within the declared range and owning publication domain.</summary>
    public void ReadCached(RegisterBinding binding, Span<byte> raw)
    {
        ThrowIfDisposed();
        ValidateBinding(binding, forWrite: false);
        if (binding.ValueType == BuiltInValueTypes.Bit)
            throw new ArgumentException("BIT values require ReadBit.", nameof(binding));

        int logicalBytes = RegisterCodec.RequiredBytes(binding);
        if (raw.Length < logicalBytes) throw new ArgumentException("Destination too small.", nameof(raw));
        var descriptor = GetDescriptor(binding.Address.Area);
        if (descriptor.Addressing != RegisterAddressingMode.Unit)
            throw new ArgumentException("Binding targets a native bit area.", nameof(binding));

        int physicalUnits = binding.GetPhysicalUnitCount(descriptor);
        int physicalBytes = checked(physicalUnits * descriptor.UnitBytes);
        ValidateBindingSlice(binding, physicalBytes);

        byte[]? rented = null;
        Span<byte> physical = physicalBytes <= 256 ? stackalloc byte[256] : (rented = ArrayPool<byte>.Shared.Rent(physicalBytes));
        try
        {
            if (!_store.TryReadEffectiveUnits(binding.Address.Area, binding.Address.UnitIndex, physicalUnits, physical[..physicalBytes]))
                throw new InvalidOperationException("Could not obtain a stable register snapshot.");
            physical.Slice(binding.ValueByteOffset, logicalBytes).CopyTo(raw[..logicalBytes]);
        }
        finally
        {
            if (rented is not null) ArrayPool<byte>.Shared.Return(rented);
        }
    }

    private void WorkerLoop(object? state)
    {
        Volatile.Write(ref _workerThreadId, Environment.CurrentManagedThreadId);
        var token = (CancellationToken)state!;
        var waits = new WaitHandle[] { token.WaitHandle, _workAvailable };
        try
        {
            while (!token.IsCancellationRequested)
            {
                try
                {
                    if (Volatile.Read(ref _stopRequested) != 0)
                    {
                        while (_commands.Reader.TryRead(out var pending))
                        { pending.TryCancelPending(IoResult.Cancelled()); pending.Retire(); }
                        WaitHandle.WaitAny(waits);
                        continue;
                    }
                    EnsureConnected(token);
                    if (token.IsCancellationRequested) break;
                    if (Volatile.Read(ref _stopRequested) != 0) continue;
                    DrainCommands(token);
                    if (!token.IsCancellationRequested && IsConnected)
                    {
                        long scanStart = _options.TimeProvider.GetTimestamp();
                        long operations = _providerReads + _providerWrites;
                        try { ExecuteScan(token); }
                        finally { RecordScanDuration(_options.TimeProvider.GetTimestamp() - scanStart, operations == _providerReads + _providerWrites); }
                    }
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested) { break; }
                catch (Exception ex) { RegisterFailure(ErrorClass.Unknown, null, $"Runtime pass failed ({ex.GetType().Name})."); }

                if (_successPending) PublishSuccess();

                // A backlog needs another bounded cycle, rather than a full scan-interval sleep.
                if (!_commands.Reader.TryPeek(out _))
                {
                    int wait = GetWorkerWaitMilliseconds(out long deadline);
                    int wake = WaitHandle.WaitAny(waits, wait);
                    if (wake == 1) Interlocked.Increment(ref _workSignalWakes);
                    else if (wake == WaitHandle.WaitTimeout)
                    {
                        if (wait == 0) Interlocked.Increment(ref _immediatePasses);
                        else
                        {
                            Interlocked.Increment(ref _timedWakes);
                            UpdateMaximum(ref _maximumWakeLatenessTicks, _options.TimeProvider.GetTimestamp() - deadline);
                        }
                    }
                }
                else Interlocked.Increment(ref _immediatePasses);
            }
        }
        finally
        {
            // Only the transport owner closes/releases it, after the last native call returns.
            _store.InvalidateObservationEpoch();
            Interlocked.Increment(ref _outputEpoch);
            TryCloseTransport();
            lock (_lifecycleGate)
            {
                while (_commands.Reader.TryRead(out var pending))
                { pending.TryCancelPending(IoResult.Cancelled()); pending.Retire(); }
                _runCts?.Dispose();
                _runCts = null;
                if (_disposed != 0) ReleaseResources();
                else if (CleanupFailure is { } failure) PublishCleanupFailure(failure);
                else PublishHealth(ConnectionState.Stopped, null);
                Volatile.Write(ref _workerThreadId, 0);
            }
        }
    }

    private long NextReadDeadline(long deadline)
    {
        foreach (var acquisition in _scanPlan.Snapshot().ReadAcquisitions)
        {
            var block = acquisition.Publication;
            if (block.OneShot && _completedOneShots.ContainsKey(block.Key)) continue;
            if (!block.OneShot && _readTimeoutRetries.Count != 0 && _readTimeoutRetries.TryGetValue(ReadRetryKey(block), out var retry)
                && retry.Due is long retryDue)
                deadline = Math.Min(deadline, retryDue);
            else if (_nextDue.TryGetValue(block.Key, out long due))
                deadline = Math.Min(deadline, due);
            else return _options.TimeProvider.GetTimestamp();
        }
        return deadline;
    }

    private int GetWorkerWaitMilliseconds(out long deadline)
    {
        long now = _options.TimeProvider.GetTimestamp();
        deadline = AddTimestamp(now, ScanInterval);
        if (IsConnected)
        {
            deadline = NextReadDeadline(Math.Min(deadline, _nextProbeTimestamp));
            if (!IsDiagnosticMode)
            {
                foreach (var output in Volatile.Read(ref _outputs))
                    if (output.NextAutomaticDeadline is long due) deadline = Math.Min(deadline, due);
                foreach (var block in _scanPlan.Snapshot().Writes)
                {
                    if (block.OneShot && _completedOneShots.ContainsKey(block.Key)) continue;
                    if (HasTypedOutputOverlap(block.Area, block.StartUnit, block.UnitCount)) continue;
                    if (_nextDue.TryGetValue(block.Key, out long due)) deadline = Math.Min(deadline, due);
                }
            }
        }
        else deadline = _nextRetryTimestamp;
        if (deadline == long.MaxValue) return Timeout.Infinite;
        if (deadline <= now) return 0;
        return (int)Math.Min(int.MaxValue, Math.Ceiling(_options.TimeProvider.GetElapsedTime(now, deadline).TotalMilliseconds));
    }

    private void EnsureConnected(CancellationToken token)
    {
        long now = _options.TimeProvider.GetTimestamp();
        if (IsConnected)
        {
            if (now < _nextProbeTimestamp) return;
            IoResult probe;
            try { probe = _transport.Probe(); }
            catch (Exception ex) when (!token.IsCancellationRequested)
            { probe = IoResult.Failed($"Transport probe failed ({ex.GetType().Name})."); }
            _nextProbeTimestamp = AddTimestamp(_options.TimeProvider.GetTimestamp(), HealthProbeInterval);
            if (probe.IsSuccess)
            {
                if (_transport.Capabilities.ProbeVerifiesPeer) RegisterSuccess();
                return;
            }

            if (probe.Status == IoStatus.Busy) return;
            if (probe.FailureScope == IoFailureScope.Address)
            {
                RegisterIoFailure(probe);
                return;
            }

            RegisterConnectionFailure(probe);
            return;
        }

        if (_retrySuppressed || now < _nextRetryTimestamp) return;
        // Never Open over a handle whose previous Close failed.
        if (_transportClosePending && !TryCloseTransport())
        {
            ScheduleRetry();
            PublishCleanupFailure(CleanupFailure!);
            return;
        }
        if (token.IsCancellationRequested) return;
        PublishHealth(_consecutiveFailures == 0 ? ConnectionState.Connecting : ConnectionState.Reconnecting, null);
        IoResult result;
        try { result = _transport.Open(); }
        catch (Exception ex) when (!token.IsCancellationRequested)
        { result = IoResult.Failed($"Transport open failed ({ex.GetType().Name})."); }
        if (result.IsSuccess)
        {
            Interlocked.Increment(ref _outputConnection);
            // Periods while the endpoint could not scan belong to recovery, not healthy deadline misses.
            _nextDue.Clear();
            _nextProbeTimestamp = AddTimestamp(_options.TimeProvider.GetTimestamp(), HealthProbeInterval);
            if (_transport.Capabilities.OpenVerifiesPeer)
            {
                RegisterSuccess();
                _store.NotifyObservers(false);
            }
            else
            {
                _retryScheduled = false;
                var failure = _lastConnectionFailure;
                PublishHealth(Volatile.Read(ref _stopRequested) != 0 ? ConnectionState.Stopping : ConnectionState.Online,
                    failure.Message, failure.NativeCode == 0 ? null : failure.NativeCode, failure.ErrorClass);
            }
            return;
        }

        RegisterConnectionFailure(result);
    }

    private void ExecuteScan(CancellationToken token)
    {
        ExecuteOutputDeliveries(token);
        var plan = _scanPlan.Snapshot();
        if (plan.Version != _lastScanPlanVersion)
        {
            // RUN-03: preserve scheduling/completion for unchanged physical work.
            var activeKeys = plan.ReadAcquisitions.Select(static a => a.Publication).Concat(plan.Writes).Select(static b => b.Key)
                .ToHashSet(StringComparer.Ordinal);
            foreach (var key in _completedOneShots.Keys.Where(key => !activeKeys.Contains(key)).ToArray())
                _completedOneShots.Remove(key);
            foreach (var key in _nextDue.Keys.Where(key => !activeKeys.Contains(key)).ToArray())
                _nextDue.Remove(key);
            foreach (var pair in _readTimeoutRetries.Where(pair => !activeKeys.Contains(pair.Value.BlockKey)).ToArray())
                _readTimeoutRetries.Remove(pair.Key);
            _readResumeIndex = 0;
            _lastScanPlanVersion = plan.Version;
        }

        foreach (var block in plan.Writes)
        {
            if (IsDiagnosticMode) break;
            if (HasTypedOutputOverlap(block.Area, block.StartUnit, block.UnitCount))
            {
                PublishHealth(ConnectionState.Degraded, "Legacy write plan overlaps a typed output owner; remove the conflicting monitor.",
                    errorClass: ErrorClass.InvalidConfiguration);
                continue; // Fail closed even if the legacy plan was mutated directly.
            }
            if (token.IsCancellationRequested || !IsConnected) return;
            if (block.OneShot && _completedOneShots.ContainsKey(block.Key))
            {
                var descriptor = GetDescriptor(block.Area);
                bool pending = descriptor.Addressing == RegisterAddressingMode.Bit
                    ? _store.HasDirtyBits(block.Area, block.StartUnit, block.UnitCount)
                    : _store.HasDirtyUnits(block.Area, block.StartUnit, block.UnitCount);
                if (!pending) continue;
                _completedOneShots.Remove(block.Key); // Explicit staging rearms writable work.
            }
            if (!BlockDue(block)) continue;
            if (ExecuteWriteBlock(block, token) && block.OneShot) _completedOneShots.TryAdd(block.Key, 0);
        }

        var reads = plan.ReadAcquisitions;
        int index = _readResumeIndex;
        _readResumeIndex = 0;
        for (int visited = 0; visited < reads.Count; visited++)
        {
            if (token.IsCancellationRequested || !IsConnected) return;
            var acquisition = reads[index];
            if (++index == reads.Count) index = 0;
            var block = acquisition.Publication;
            if (block.OneShot && _completedOneShots.ContainsKey(block.Key)) continue;

            (RegisterAreaId? Group, string? Block) retryKey = default;
            if (!block.OneShot && _readTimeoutRetries.Count != 0)
            {
                retryKey = ReadRetryKey(block);
                if (_readTimeoutRetries.TryGetValue(retryKey, out var retry) && retry.Due is long due)
                {
                    if (_options.TimeProvider.GetTimestamp() < due) continue;
                    _readTimeoutRetries[retryKey] = retry with { Due = null };
                }
            }

            if (!BlockDue(block)) continue;
            long deferrals = _cyclicReadTimeoutDeferrals;
            if (ExecuteReadBlock(block, acquisition.Requests))
            {
                if (block.OneShot) _completedOneShots.TryAdd(block.Key, 0);
                else if (retryKey != default && _readTimeoutRetries.TryGetValue(retryKey, out var retry)
                    && retry.BlockKey == block.Key)
                    _readTimeoutRetries.Remove(retryKey);
            }
            else if (!IsConnected && _cyclicReadTimeoutDeferrals != deferrals)
            {
                // Continue beyond the failed route on the first pass after reconnect.
                _readResumeIndex = index;
            }
        }
    }

    private readonly Dictionary<string, long> _nextDue = new(StringComparer.Ordinal);
    private readonly Dictionary<(RegisterAreaId? Group, string? Block), ReadRetry> _readTimeoutRetries = new();
    private int _readResumeIndex;

    private readonly record struct ReadRetry(string BlockKey, long? Due, int Failures);

    private (RegisterAreaId? Group, string? Block) ReadRetryKey(RegisterScanPlan.CompiledBlock block)
        => GetDescriptor(block.Area).CyclicReadRetryGroup is { } group ? (group, null) : (null, block.Key);

    private void DeferTimedOutRead(RegisterScanPlan.CompiledBlock block)
    {
        var key = ReadRetryKey(block);
        _readTimeoutRetries.TryGetValue(key, out var previous);
        int failures = Math.Min(previous.Failures + 1, 31);
        var delay = _options.CyclicReadTimeoutRetryInterval;
        if (_options.CyclicReadTimeoutRetryMaximumInterval > delay)
            delay = TimeSpan.FromTicks((long)Math.Min(_options.CyclicReadTimeoutRetryMaximumInterval.Ticks,
                delay.Ticks * Math.Pow(2, failures - 1)));
        _readTimeoutRetries[key] = new ReadRetry(block.Key, AddTimestamp(_options.TimeProvider.GetTimestamp(), delay), failures);
        _nextDue.Remove(block.Key);
        Interlocked.Increment(ref _cyclicReadTimeoutDeferrals);
    }

    private long _missedScanPeriods;
    /// <summary>Total complete periods skipped across periodic scan blocks over this endpoint lifetime.</summary>
    public long MissedScanPeriods => Interlocked.Read(ref _missedScanPeriods);

    private bool BlockDue(RegisterScanPlan.CompiledBlock block)
    {
        long now = _options.TimeProvider.GetTimestamp();
        if (_nextDue.TryGetValue(block.Key, out long due))
        {
            if (now < due) return false;
            long lateness = now - due;
            UpdateMaximum(ref _maximumScanLatenessTicks, lateness);
            // Keep the original phase and skip missed periods after a delayed scan.
            long period = AddTimestamp(0, block.Interval);
            if (!block.OneShot && lateness >= period) Interlocked.Add(ref _missedScanPeriods, lateness / period);
            long remaining = period - lateness % period;
            _nextDue[block.Key] = now > long.MaxValue - remaining ? long.MaxValue : now + remaining;
            return true;
        }
        _nextDue[block.Key] = AddTimestamp(now, block.Interval);
        return true;
    }

    // Only the transport worker writes. Restart and reconnect cannot overtake that worker,
    // but BeginStop can invalidate observations while a native write is in flight.
    private void PublishWriteEcho(RegisterAreaId area, long start, ReadOnlySpan<byte> data, int bitCount = 0,
        bool retainMatchingReadBack = false)
    {
        lock (_lifecycleGate)
        {
            if (_stopRequested != 0) return;
            if (bitCount != 0) _store.PublishWrittenBits(area, start, bitCount, data, retainMatchingReadBack);
            else _store.PublishWrittenUnits(area, start, data, retainMatchingReadBack);
        }
    }

    private bool TryPublishRead(long epoch, RegisterAreaId area, long start, int count, ReadOnlySpan<byte> data, bool bits)
    {
        lock (_lifecycleGate)
        {
            if (_stopRequested != 0 || _store.ObservationEpoch != epoch) return false;
            if (bits) _store.PublishBits(area, start, count, data);
            else _store.PublishUnits(area, start, data);
            return true;
        }
    }

    private bool ExecuteReadBlock(RegisterScanPlan.CompiledBlock block, IReadOnlyList<RegisterScanPlan.CompiledBlock> requests)
    {
        long epoch = _store.ObservationEpoch;
        if (Volatile.Read(ref _stopRequested) != 0) return false;

        var descriptor = GetDescriptor(block.Area);
        bool bitAddressed = descriptor.Addressing == RegisterAddressingMode.Bit;
        int bytes = bitAddressed ? checked((int)((block.UnitCount + 7L) / 8)) : checked(block.UnitCount * descriptor.UnitBytes);
        byte[] buffer = ArrayPool<byte>.Shared.Rent(bytes);
        byte[]? packed = bitAddressed && requests.Count > 1 ? ArrayPool<byte>.Shared.Rent(bytes) : null;
        try
        {
            var data = buffer.AsSpan(0, bytes);
            if (packed is not null) data.Clear();
            long observedTick = _options.TimeProvider.GetTimestamp();
            var observedAt = _options.TimeProvider.GetUtcNow();
            foreach (var request in requests)
            {
                if (Volatile.Read(ref _stopRequested) != 0 || _store.ObservationEpoch != epoch) return false;
                int offset = checked((int)(request.StartUnit - block.StartUnit));
                var destination = bitAddressed
                    ? (packed is null ? data : packed.AsSpan(0, (request.UnitCount + 7) / 8))
                    : data.Slice(checked(offset * descriptor.UnitBytes), checked(request.UnitCount * descriptor.UnitBytes));
                IoResult result = bitAddressed
                    ? ReadObservedTransportBits(new(block.Area, request.StartUnit, request.UnitCount), destination)
                    : ReadObservedTransport(new(block.Area, request.StartUnit, request.UnitCount), destination);
                if (!result.IsSuccess)
                {
                    if (bitAddressed) _store.MarkObservedError(new RegisterBitRange(block.Area, block.StartUnit, block.UnitCount));
                    else _store.MarkObservedError(new RegisterRange(block.Area, block.StartUnit, block.UnitCount));
                    if (!block.OneShot && result.Status == IoStatus.Timeout
                        && _options.CyclicReadTimeoutRetryInterval > block.Interval)
                        DeferTimedOutRead(block);
                    else if (result.FailureScope == IoFailureScope.Address && _options.CyclicReadAddressRetryInterval > block.Interval)
                        _nextDue[block.Key] = AddTimestamp(_options.TimeProvider.GetTimestamp(), _options.CyclicReadAddressRetryInterval);
                    RegisterIoFailure(result);
                    return false;
                }
                if (packed is not null)
                    for (int bit = 0; bit < request.UnitCount; bit++)
                        if ((destination[bit / 8] & (1 << (bit % 8))) != 0)
                            data[(offset + bit) / 8] |= (byte)(1 << ((offset + bit) % 8));
            }
            lock (_lifecycleGate)
            {
                if (_stopRequested != 0 || _store.ObservationEpoch != epoch) return false;
                _store.PublishReadImage(block.Area, block.StartUnit, block.UnitCount, data, bitAddressed, observedTick, observedAt);
            }
            RegisterSuccess();
            return true;
        }
        finally { ArrayPool<byte>.Shared.Return(buffer); if (packed is not null) ArrayPool<byte>.Shared.Return(packed); }
    }

    private bool ExecuteWriteBlock(RegisterScanPlan.CompiledBlock block, CancellationToken token)
    {
        long dispatchEpoch = OutputEpoch;
        var descriptor = GetDescriptor(block.Area);
        bool hasChanges = descriptor.Addressing == RegisterAddressingMode.Bit
            ? _store.HasDirtyBits(block.Area, block.StartUnit, block.UnitCount)
            : _store.HasDirtyUnits(block.Area, block.StartUnit, block.UnitCount);
        if (!hasChanges) return !block.OneShot;
        using var pending = _store.CapturePendingWrite(block.Area, block.StartUnit, block.UnitCount);
        bool transferred = false;
        // WRITE-10: never transfer clean/unspecified units merely because a monitor covers them.
        for (int offset = 0; offset < pending.Count;)
        {
            if (dispatchEpoch != OutputEpoch || IsDiagnosticMode || Volatile.Read(ref _stopRequested) != 0) return false;
            if (!pending.IsDirty(offset)) { offset++; continue; }
            int end = offset + 1;
            while (end < pending.Count && pending.IsDirty(end)) end++;
            int count = end - offset;
            long start = block.StartUnit + offset;
            int bytes = pending.IsBits ? (count + 7) / 8 : checked(count * descriptor.UnitBytes);
            byte[] data = ArrayPool<byte>.Shared.Rent(bytes);
            try
            {
                Span<byte> payload = data.AsSpan(0, bytes);
                IoResult result;
                if (pending.IsBits)
                {
                    pending.CopyBitValues(offset, count, payload);
                    result = WriteProviderBits(new(block.Area, start, count), payload);
                }
                else
                {
                    if (pending.RequiresBaseline(offset, count))
                    {
                        if (descriptor.Access == RegisterAccess.WriteOnly)
                        {
                            RegisterIoFailure(IoResult.Unsupported("Partial write-only units require atomic mask-write support."));
                            return false;
                        }
                        result = ReadWriteBaseline(new(block.Area, start, count), descriptor, payload);
                        if (!result.IsSuccess) { RegisterIoFailure(result); return false; }
                    }
                    else payload.Clear();
                    if (dispatchEpoch != OutputEpoch || IsDiagnosticMode || Volatile.Read(ref _stopRequested) != 0) return false;
                    pending.ApplyUnitValues(offset, count, payload);
                    result = WriteProvider(new(block.Area, start, count), payload);
                }
                result = VerifyTransferCount(result, count);
                if (!result.IsSuccess)
                {
                    RegisterIoFailure(result);
                    return false;
                }
                PublishWriteEcho(block.Area, start, payload, pending.IsBits ? count : 0);
                _store.CompletePendingWrite(pending, offset, count, payload);
                RegisterSuccess();
                transferred = true;
            }
            finally { ArrayPool<byte>.Shared.Return(data); }
            offset = end;
        }
        // An empty one-shot remains eligible; it never writes initial zeroes.
        return transferred || !block.OneShot;
    }

    private IoResult ReadWriteBaseline(RegisterRange range, RegisterAreaDescriptor descriptor, Span<byte> destination)
    {
        // Read limits can be smaller than write limits.
        for (int offset = 0; offset < range.UnitCount;)
        {
            if (Volatile.Read(ref _stopRequested) != 0) return IoResult.Cancelled();
            int count = Math.Min(range.UnitCount - offset, descriptor.MaxReadUnits);
            var result = ReadObservedTransport(new(range.Area, range.StartUnit + offset, count),
                destination.Slice(offset * descriptor.UnitBytes, count * descriptor.UnitBytes));
            if (!result.IsSuccess) return result;
            offset += count;
        }
        return IoResult.Ok(range.UnitCount);
    }

    private RegisterAreaDescriptor GetDescriptor(RegisterAreaId area) => _descriptors[area];

    private void ValidateBinding(RegisterBinding binding, bool forWrite = false)
    {
        ArgumentNullException.ThrowIfNull(binding);
        if (!_descriptors.TryGetValue(binding.Address.Area, out var descriptor))
            throw new KeyNotFoundException($"Register area '{binding.Address.Area}' is not registered.");
        binding.ValidateAgainst(descriptor, forWrite);
        if (forWrite) EnsureNoTypedOutputOverlap(binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount);
    }

    private static void ValidateBindingSlice(RegisterBinding binding, int physicalBytes)
    {
        if (binding.ValueByteOffset < 0 || binding.LogicalByteCount < 0 || checked(binding.ValueByteOffset + binding.LogicalByteCount) > physicalBytes)
            throw new ArgumentOutOfRangeException(nameof(binding), "Binding logical value does not fit inside its physical storage span.");
    }

    private void ValidateDirectExtent(RegisterBinding binding, bool forWrite)
    {
        int bytes = binding.GetPhysicalByteCount(GetDescriptor(binding.Address.Area));
        if (bytes > (forWrite ? _options.MaxCommitBytes : _options.MaxDirectReadBytes))
            throw new NotSupportedException("Direct operation exceeds the configured physical byte bound.");
    }

    private void ValidateRange(RegisterRange range, RegisterAreaDescriptor descriptor)
    {
        if (descriptor.Addressing != RegisterAddressingMode.Unit) throw new ArgumentException("Area is not unit addressed.", nameof(range));
        if (range.StartUnit < 0 || range.UnitCount <= 0 || checked(range.StartUnit + range.UnitCount) > descriptor.Capacity)
            throw new ArgumentOutOfRangeException(nameof(range));
    }

    // SEC-01: raw requests follow the same area permissions as typed bindings.
    private static void ValidateAccess(RegisterAreaDescriptor descriptor, bool forWrite)
    {
        if (forWrite && descriptor.Access == RegisterAccess.ReadOnly)
            throw new InvalidOperationException($"Register area '{descriptor.Id}' is read-only.");
        if (!forWrite && descriptor.Access == RegisterAccess.WriteOnly)
            throw new InvalidOperationException($"Register area '{descriptor.Id}' is write-only.");
    }

    private static void ValidateBitRange(RegisterBitRange range, RegisterAreaDescriptor descriptor)
    {
        if (descriptor.Addressing != RegisterAddressingMode.Bit) throw new ArgumentException("Area is not bit addressed.", nameof(range));
        if (range.StartBit < 0 || range.BitCount <= 0 || checked(range.StartBit + range.BitCount) > descriptor.Capacity)
            throw new ArgumentOutOfRangeException(nameof(range));
    }

    private async ValueTask ExecuteDirect(RuntimeCommandBase command)
    {
        bool queued = false;
        try
        {
            CancellationToken runToken;
            lock (_lifecycleGate)
            {
                ThrowIfDisposed();
                if (IsDiagnosticMode && command.IsWrite) throw new InvalidOperationException("Automatic writes are suspended by IO Test Mode.");
                if (_stopRequested != 0 || _worker is not { IsAlive: true } || _runCts is null)
                    throw new InvalidOperationException("ControllerRuntime is not accepting commands.");
                if (command.IsWrite) command.DirectWriteEpoch = OutputEpoch;
                runToken = _runCts.Token;
            }
            // Native calls on the owning worker cannot be preempted, including reentrant calls.
            if (Environment.CurrentManagedThreadId == Volatile.Read(ref _workerThreadId))
            {
                if (command.TryBeginExecution()) command.Execute(this);
            }
            else
            {
                using var deadline = CancellationTokenSource.CreateLinkedTokenSource(runToken);
                deadline.CancelAfter(_options.DirectOperationTimeout);
                try
                {
                    Interlocked.Increment(ref _waitingCommands);
                    try
                    {
                        while (!queued)
                        {
                            deadline.Token.ThrowIfCancellationRequested();
                            if (!await _commands.Writer.WaitToWriteAsync(deadline.Token).ConfigureAwait(false))
                                throw new OperationCanceledException(runToken);
                            lock (_lifecycleGate)
                            {
                                deadline.Token.ThrowIfCancellationRequested();
                                if (_disposed != 0 || _stopRequested != 0 || _runCts is null || _runCts.Token != runToken)
                                    throw new OperationCanceledException(runToken);
                                queued = _commands.Writer.TryWrite(command);
                                if (queued)
                                {
                                    UpdateMaximum(ref _queueHighWaterMark, _commands.Reader.Count);
                                    _workAvailable.Set();
                                }
                            }
                        }
                    }
                    finally { Interlocked.Decrement(ref _waitingCommands); }
                    await command.Completion.WaitAsync(deadline.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    command.TryCancelPending(IoResult.Cancelled());
                    if (runToken.IsCancellationRequested || Volatile.Read(ref _stopRequested) != 0)
                        throw new ControllerOperationCanceledException(command.ExecutionStarted, runToken);
                    bool dispatched = command.ExecutionStarted;
                    RecordDirectTimeout(dispatched);
                    throw new ControllerOperationTimeoutException(dispatched);
                }
            }
            if ((runToken.IsCancellationRequested || Volatile.Read(ref _stopRequested) != 0) && !command.Result.IsSuccess)
                throw new ControllerOperationCanceledException(command.ExecutionStarted, runToken);
            if (!command.Result.IsSuccess)
                throw new IOException(command.Result.Message ?? command.Result.Status.ToString());
        }
        finally { if (!queued) command.Retire(); }
    }

    private void DrainCommands(CancellationToken token)
    {
        long deadline = NextReadDeadline(AddTimestamp(_options.TimeProvider.GetTimestamp(), _options.CommandProcessingBudget));
        for (int count = 0; count < _options.MaxCommandsPerCycle; count++)
        {
            // Admit at least one command per pass so a continuously late scan cannot starve commands.
            if (count != 0 && _options.TimeProvider.GetTimestamp() >= deadline) break;
            if (!_commands.Reader.TryRead(out var command)) break;
            long commandStart = _options.TimeProvider.GetTimestamp();
            try
            {
                if (token.IsCancellationRequested || Volatile.Read(ref _stopRequested) != 0)
                { command.TryCancelPending(IoResult.Cancelled()); return; }
                if (!command.TryBeginExecution()) continue;
                try
                {
                    if (!IsConnected) command.Fail(IoResult.Offline("Transport is offline; operation was not dispatched."));
                    else if (IsDiagnosticMode && command.IsWrite) command.Fail(IoResult.Cancelled("Automatic writes are suspended by IO Test Mode."));
                    else command.Execute(this);
                }
                catch (Exception ex) { command.Fail(IoResult.Failed($"Transport operation failed ({ex.GetType().Name}).")); }
            }
            finally
            {
                UpdateMaximum(ref _maximumCommandDurationTicks, _options.TimeProvider.GetTimestamp() - commandStart);
                command.Retire();
            }
        }
    }

    private void RegisterIoFailure(IoResult result)
    {
        if (Volatile.Read(ref _stopRequested) != 0 || result.Status == IoStatus.Busy) return;
        if (result.FailureScope == IoFailureScope.Address)
        {
            lock (_lifecycleGate) _lastAddressFailure = result;
            Interlocked.Increment(ref _addressFailures);
            return; // Read publication already marks the affected range. Do not reset unrelated owners.
        }
        if (!CanRetryConnection(result)) { RegisterConnectionFailure(result); return; }
        bool connectionFailure = result.Status is IoStatus.Offline or IoStatus.Timeout or IoStatus.NativeError or IoStatus.Failed
            || result.ErrorClass is ErrorClass.TransportUnavailable or ErrorClass.Timeout or ErrorClass.NativeEnvironment;
        if (connectionFailure)
            RegisterConnectionFailure(result);
        else
            RegisterFailure(result.ErrorClass, result.NativeCode, result.Message);
    }

    private void RegisterSuccess()
    {
        _lastSuccessAt = _options.TimeProvider.GetUtcNow();
        // Publish the first verified operation immediately, then coalesce healthy updates per worker pass.
        if (_health.State == ConnectionState.Online && _health.IsPeerVerified && Volatile.Read(ref _stopRequested) == 0)
        {
            _successPending = true;
            return;
        }

        _retryScheduled = false;
        _consecutiveFailures = 0;
        _lastConnectionFailure = default;
        PublishSuccess();
    }

    private void PublishSuccess()
    {
        _successPending = false;
        bool stopping = Volatile.Read(ref _stopRequested) != 0;
        Volatile.Write(ref _health, new ConnectionHealthSnapshot(
            stopping ? ConnectionState.Stopping : ConnectionState.Online,
            _lastSuccessAt,
            _lastFailureAt,
            0,
            _retryCount,
            null,
            ErrorClass.None,
            null,
            null) { IsPeerVerified = !stopping });
        UpdateReadiness(_health.State, !stopping);
    }

    private void RegisterConnectionFailure(IoResult result)
    {
        _retryScheduled = false;
        _lastConnectionFailure = result;
        var errorClass = result.ErrorClass == ErrorClass.None ? ErrorClass.TransportUnavailable : result.ErrorClass;
        long? nativeCode = result.NativeCode;
        string? message = result.Message;
        if (Volatile.Read(ref _stopRequested) != 0) return;
        _consecutiveFailures++;
        _retryCount++;
        // Revoke readiness before any potentially slow native Close.
        PublishHealth(ConnectionState.Offline, message, nativeCode, errorClass);
        _store.InvalidateObservationEpoch();
        Interlocked.Increment(ref _outputEpoch);
        TryCloseTransport();
        ScheduleRetry();
        if (CleanupFailure is { } failure) PublishCleanupFailure(failure);
        else PublishHealth(ConnectionState.Offline, message, nativeCode, errorClass);
    }

    private void RegisterFailure(ErrorClass errorClass, long? nativeCode, string? message)
    {
        if (Volatile.Read(ref _stopRequested) != 0) return;
        _consecutiveFailures++;
        _retryCount++;
        _store.InvalidateObservationEpoch();
        Interlocked.Increment(ref _outputEpoch);
        long now = _options.TimeProvider.GetTimestamp();

        int recoveryThreshold = _transport.Capabilities.AutomaticRecoveryAfterFailures;
        if (recoveryThreshold > 0 && (_consecutiveFailures % recoveryThreshold) == 0)
        {
            PublishHealth(ConnectionState.Reconnecting, message, nativeCode, errorClass);
            IoResult recovery = _transport.Recover();
            if (recovery.IsSuccess)
            {
                Interlocked.Increment(ref _outputConnection);
                _nextProbeTimestamp = now;
                PublishHealth(ConnectionState.Degraded, "Transport recovery completed; awaiting a successful health probe.", null, ErrorClass.None);
                return;
            }

            message = recovery.Message ?? message;
            nativeCode = recovery.NativeCode != 0 ? recovery.NativeCode : nativeCode;
            errorClass = recovery.ErrorClass != ErrorClass.None ? recovery.ErrorClass : errorClass;
        }

        _nextProbeTimestamp = AddTimestamp(now, HealthProbeInterval);
        PublishHealth(ConnectionState.Degraded, message, nativeCode, errorClass);
    }

    private long AddTimestamp(long timestamp, TimeSpan delay)
    {
        double ticks = Math.Max(1, delay.TotalSeconds * _options.TimeProvider.TimestampFrequency);
        return ticks >= long.MaxValue || timestamp > long.MaxValue - (long)ticks
            ? long.MaxValue : timestamp + (long)ticks;
    }

    private bool CanRetryConnection(IoResult failure)
    {
        try
        {
            return _options.ShouldRetryConnection?.Invoke(failure)
                ?? (failure.Status is not (IoStatus.AccessDenied or IoStatus.ConfigurationError or IoStatus.InvalidAddress or IoStatus.Unsupported)
                    && failure.ErrorClass is not (ErrorClass.InvalidConfiguration or ErrorClass.NativeEnvironment));
        }
        catch { return false; }
    }

    private void ScheduleRetry()
    {
        var failure = _lastConnectionFailure;
        bool retry = CanRetryConnection(failure);
        _retrySuppressed = !retry;
        if (!retry) { _retryScheduled = false; _nextRetryTimestamp = long.MaxValue; return; }
        int exponent = Math.Min(Math.Max(_consecutiveFailures - 1, 0), 30);
        double milliseconds = Math.Min(_options.ReconnectMaximumDelay.TotalMilliseconds,
            _options.ReconnectInitialDelay.TotalMilliseconds * Math.Pow(2, exponent));
        if (_options.ReconnectJitterRatio > 0)
            milliseconds *= 1 + (Random.Shared.NextDouble() * 2 - 1) * _options.ReconnectJitterRatio;
        if (failure.RetryAfter is { } hint && hint > TimeSpan.Zero) milliseconds = Math.Max(milliseconds, hint.TotalMilliseconds);
        var delay = TimeSpan.FromMilliseconds(Math.Clamp(milliseconds, 1, _options.ReconnectMaximumDelay.TotalMilliseconds));
        _nextRetryTimestamp = AddTimestamp(_options.TimeProvider.GetTimestamp(), delay);
        _nextRetryAt = _options.TimeProvider.GetUtcNow().Add(delay);
        _retryScheduled = true;
    }

    private void PublishHealth(ConnectionState state, string? message, long? nativeCode = null, ErrorClass errorClass = ErrorClass.None)
    {
        _successPending = false;
        if (state is ConnectionState.Offline or ConnectionState.Reconnecting or ConnectionState.Degraded)
            _lastFailureAt = _options.TimeProvider.GetUtcNow();

        DateTimeOffset? nextRetry = !_retryScheduled || _retrySuppressed || state is ConnectionState.Online or ConnectionState.Stopped or ConnectionState.Disposed
            ? null
            : _nextRetryAt;

        _health = new ConnectionHealthSnapshot(
            state,
            _lastSuccessAt,
            _lastFailureAt,
            _consecutiveFailures,
            _retryCount,
            nativeCode,
            errorClass,
            message,
            nextRetry);
        UpdateReadiness(state, peerVerified: false);
        _store.NotifyObservers(state == ConnectionState.Disposed);
    }

    private sealed class ReadRawCommand(RegisterRange range, byte[] buffer) : RuntimeCommandBase
    {
        private readonly RegisterRange _range = range;
        public byte[] Buffer { get; } = buffer;
        public override void Execute(ControllerRuntime runtime)
        {
            long epoch = runtime._store.ObservationEpoch;
            IoResult result = runtime.ReadObservedTransport(_range, Buffer);
            if (result.IsSuccess)
            {
                if (!runtime.TryPublishRead(epoch, _range.Area, _range.StartUnit, _range.UnitCount, Buffer, false))
                {
                    Complete(IoResult.Cancelled("Read session ended."));
                    return;
                }
                runtime.RegisterSuccess();
            }
            else
            {
                runtime.RegisterIoFailure(result);
            }
            Complete(result);
        }
    }

    private sealed class WriteRawCommand(RegisterRange range, byte[] buffer) : RuntimeCommandBase
    {
        public override bool IsWrite => true;
        private readonly RegisterRange _range = range;
        public byte[] Buffer { get; } = buffer;
        public override void Execute(ControllerRuntime runtime)
        {
            using var pending = runtime._store.CapturePendingWrite(_range.Area, _range.StartUnit, _range.UnitCount);
            if (!CanDispatchDirectWrite(runtime)) return;
            IoResult result = VerifyTransferCount(runtime.WriteProvider(_range, Buffer), _range.UnitCount);
            if (result.IsSuccess)
            {
                runtime.PublishWriteEcho(_range.Area, _range.StartUnit, Buffer);
                runtime._store.CompletePendingWrite(pending, 0, _range.UnitCount, Buffer);
                runtime.RegisterSuccess();
            }
            else
            {
                runtime.RegisterIoFailure(result);
            }
            Complete(result);
        }
    }

    private sealed class ReadRawBitsCommand(RegisterBitRange range, byte[] buffer) : RuntimeCommandBase
    {
        private readonly RegisterBitRange _range = range;
        public byte[] Buffer { get; } = buffer;
        public override void Execute(ControllerRuntime runtime)
        {
            long epoch = runtime._store.ObservationEpoch;
            IoResult result = runtime.ReadObservedTransportBits(_range, Buffer);
            if (result.IsSuccess)
            {
                if (!runtime.TryPublishRead(epoch, _range.Area, _range.StartBit, _range.BitCount, Buffer, true))
                {
                    Complete(IoResult.Cancelled("Read session ended."));
                    return;
                }
                runtime.RegisterSuccess();
            }
            else
            {
                runtime.RegisterIoFailure(result);
            }
            Complete(result);
        }
    }

    private sealed class WriteRawBitsCommand(RegisterBitRange range, byte[] buffer) : RuntimeCommandBase
    {
        public override bool IsWrite => true;
        private readonly RegisterBitRange _range = range;
        public byte[] Buffer { get; } = buffer;
        public override void Execute(ControllerRuntime runtime)
        {
            using var pending = runtime._store.CapturePendingWrite(_range.Area, _range.StartBit, _range.BitCount);
            if (!CanDispatchDirectWrite(runtime)) return;
            IoResult result = VerifyTransferCount(runtime.WriteProviderBits(_range, Buffer), _range.BitCount);
            if (result.IsSuccess)
            {
                runtime.PublishWriteEcho(_range.Area, _range.StartBit, Buffer, _range.BitCount);
                runtime._store.CompletePendingWrite(pending, 0, _range.BitCount, Buffer);
                runtime.RegisterSuccess();
            }
            else
            {
                runtime.RegisterIoFailure(result);
            }
            Complete(result);
        }
    }

    private sealed class ReadCommand(RegisterBinding binding, byte[] buffer) : RuntimeCommandBase
    {
        private readonly RegisterBinding _binding = binding;
        public byte[] Buffer { get; } = buffer;
        public override void Execute(ControllerRuntime runtime)
        {
            var descriptor = runtime.GetDescriptor(_binding.Address.Area);
            if (descriptor.Addressing == RegisterAddressingMode.Bit)
            {
                Complete(IoResult.Unsupported("Use ReadBit for native bit areas."));
                return;
            }

            int units = _binding.GetPhysicalUnitCount(descriptor);
            int physicalBytes = checked(units * descriptor.UnitBytes);
            ValidateBindingSlice(_binding, physicalBytes);
            byte[] physical = ArrayPool<byte>.Shared.Rent(physicalBytes);
            try
            {
                long epoch = runtime._store.ObservationEpoch;
                IoResult result = runtime.ReadObservedTransport(new RegisterRange(_binding.Address.Area, _binding.Address.UnitIndex, units), physical.AsSpan(0, physicalBytes));
                if (result.IsSuccess)
                {
                    if (!runtime.TryPublishRead(epoch, _binding.Address.Area, _binding.Address.UnitIndex, units, physical.AsSpan(0, physicalBytes), false))
                    {
                        Complete(IoResult.Cancelled("Read session ended."));
                        return;
                    }
                    physical.AsSpan(_binding.ValueByteOffset, _binding.LogicalByteCount).CopyTo(Buffer);
                    runtime.RegisterSuccess();
                }
                else
                {
                    runtime.RegisterIoFailure(result);
                }
                Complete(result);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(physical);
            }
        }
    }

    private sealed class WriteCommand(RegisterBinding binding, byte[] logicalBytes) : RuntimeCommandBase
    {
        public override bool IsWrite => true;
        private readonly RegisterBinding _binding = binding;
        private readonly byte[] _logical = logicalBytes;
        public override void Execute(ControllerRuntime runtime)
        {
            var descriptor = runtime.GetDescriptor(_binding.Address.Area);
            if (descriptor.Addressing != RegisterAddressingMode.Unit)
            {
                Complete(IoResult.Unsupported("Typed BIT writes use WriteBit."));
                return;
            }

            int units = _binding.GetPhysicalUnitCount(descriptor);
            int physicalBytes = checked(units * descriptor.UnitBytes);
            ValidateBindingSlice(_binding, physicalBytes);
            using var pending = runtime._store.CapturePendingWrite(_binding.Address.Area, _binding.Address.UnitIndex, units);
            byte[] physical = ArrayPool<byte>.Shared.Rent(physicalBytes);
            try
            {
                Span<byte> physicalSpan = physical.AsSpan(0, physicalBytes);
                bool fullReplace = _binding.ValueByteOffset == 0 && _binding.LogicalByteCount == physicalBytes;
                if (fullReplace)
                {
                    physicalSpan.Clear();
                    _logical.AsSpan().CopyTo(physicalSpan);
                }
                else
                {
                    if (descriptor.Access == RegisterAccess.WriteOnly)
                    {
                        Complete(IoResult.Unsupported("Partial write-only units require atomic mask-write support."));
                        return;
                    }
                    IoResult readResult = runtime.ReadObservedTransport(
                        new RegisterRange(_binding.Address.Area, _binding.Address.UnitIndex, units), physicalSpan);
                    if (!readResult.IsSuccess)
                    {
                        runtime.RegisterIoFailure(readResult);
                        Complete(readResult);
                        return;
                    }
                    _logical.AsSpan().CopyTo(physicalSpan.Slice(_binding.ValueByteOffset, _binding.LogicalByteCount));
                }

                if (!CanDispatchDirectWrite(runtime)) return;
                IoResult result = VerifyTransferCount(runtime.WriteProvider(new RegisterRange(_binding.Address.Area, _binding.Address.UnitIndex, units), physicalSpan), units);
                if (result.IsSuccess)
                {
                    runtime.PublishWriteEcho(_binding.Address.Area, _binding.Address.UnitIndex, physicalSpan);
                    runtime._store.CompletePendingWrite(pending, 0, units, physicalSpan);
                    runtime.RegisterSuccess();
                }
                else
                {
                    runtime.RegisterIoFailure(result);
                }
                Complete(result);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(physical);
            }
        }
    }

    private sealed class ReadBitCommand(RegisterBinding binding, byte[] buffer) : RuntimeCommandBase
    {
        private readonly RegisterBinding _binding = binding;
        public byte[] Buffer { get; } = buffer;
        public override void Execute(ControllerRuntime runtime)
        {
            long epoch = runtime._store.ObservationEpoch;
            IoResult result = runtime.ReadObservedTransportBits(new RegisterBitRange(_binding.Address.Area, _binding.Address.UnitIndex, 1), Buffer);
            if (result.IsSuccess)
            {
                if (!runtime.TryPublishRead(epoch, _binding.Address.Area, _binding.Address.UnitIndex, 1, Buffer, true))
                {
                    Complete(IoResult.Cancelled("Read session ended."));
                    return;
                }
                runtime.RegisterSuccess();
            }
            else
            {
                runtime.RegisterIoFailure(result);
            }
            Complete(result);
        }
    }

    private sealed class WriteBitCommand(RegisterBinding binding, byte[] buffer, bool clearIfUnchanged) : RuntimeCommandBase
    {
        public override bool IsWrite => true;
        private readonly RegisterBinding _binding = binding;
        private readonly bool _clearIfUnchanged = clearIfUnchanged;
        public byte[] Buffer { get; } = buffer;
        public override void Execute(ControllerRuntime runtime)
        {
            using var pending = runtime._store.CapturePendingWrite(_binding.Address.Area, _binding.Address.UnitIndex, 1);
            if (!CanDispatchDirectWrite(runtime)) return;
            IoResult result = VerifyTransferCount(runtime.WriteProviderBits(new RegisterBitRange(_binding.Address.Area, _binding.Address.UnitIndex, 1), Buffer), 1);
            if (result.IsSuccess)
            {
                runtime.PublishWriteEcho(_binding.Address.Area, _binding.Address.UnitIndex, Buffer, 1);
                if (_clearIfUnchanged) runtime._store.CompletePendingWrite(pending, 0, 1, Buffer);
                runtime.RegisterSuccess();
            }
            else
            {
                runtime.RegisterIoFailure(result);
            }
            Complete(result);
        }
    }

    private sealed class WriteWordBitCommand(RegisterBinding binding, bool value) : RuntimeCommandBase
    {
        public override bool IsWrite => true;
        private readonly RegisterBinding _binding = binding;
        private readonly bool _value = value;

        public override void Execute(ControllerRuntime runtime)
        {
            var descriptor = runtime.GetDescriptor(_binding.Address.Area);
            int physicalUnits = _binding.GetPhysicalUnitCount(descriptor);
            int bytes = checked(physicalUnits * descriptor.UnitBytes);
            if (descriptor.Access == RegisterAccess.WriteOnly)
            {
                Complete(IoResult.Unsupported("Partial write-only units require atomic mask-write support."));
                return;
            }
            if (bytes > 8)
            {
                Complete(IoResult.Unsupported("Bit views larger than 64 bits are not supported."));
                return;
            }

            byte[] buffer = ArrayPool<byte>.Shared.Rent(bytes);
            using var pending = runtime._store.CapturePendingWrite(_binding.Address.Area, _binding.Address.UnitIndex, physicalUnits);
            try
            {
                IoResult readResult = runtime.ReadObservedTransport(
                    new RegisterRange(_binding.Address.Area, _binding.Address.UnitIndex, physicalUnits),
                    buffer.AsSpan(0, bytes));
                if (!readResult.IsSuccess)
                {
                    runtime.RegisterIoFailure(readResult);
                    Complete(readResult);
                    return;
                }

                ValidateBindingSlice(_binding, bytes);
                RegisterCodec.SetBitValue(_binding, buffer.AsSpan(_binding.ValueByteOffset, _binding.Layout.PhysicalByteCount), _value);
                if (!CanDispatchDirectWrite(runtime)) return;
                IoResult writeResult = runtime.WriteProvider(
                    new RegisterRange(_binding.Address.Area, _binding.Address.UnitIndex, physicalUnits),
                    buffer.AsSpan(0, bytes));
                writeResult = VerifyTransferCount(writeResult, physicalUnits);
                if (!writeResult.IsSuccess)
                {
                    runtime.RegisterIoFailure(writeResult);
                    Complete(writeResult);
                    return;
                }

                runtime.PublishWriteEcho(_binding.Address.Area, _binding.Address.UnitIndex, buffer.AsSpan(0, bytes));
                runtime._store.CompletePendingWrite(pending, 0, physicalUnits, buffer.AsSpan(0, bytes));
                runtime.RegisterSuccess();
                Complete(IoResult.Ok(physicalUnits));
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }
    }

    private abstract class RuntimeCommandBase
    {
        private ControllerRuntime? _admissionOwner;
        public void Admit(ControllerRuntime owner) => _admissionOwner = owner;
        public void Retire()
        {
            var owner = Interlocked.Exchange(ref _admissionOwner, null);
            if (owner is not null) Interlocked.Decrement(ref owner._outstandingCommands);
        }
        public virtual void Prepare() { }
        private readonly TaskCompletionSource<bool> _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _state; // 0 queued, 1 executing, 2 completed/canceled before dispatch.
        private int _executionStarted;
        public bool ExecutionStarted => Volatile.Read(ref _state) == 1 || Volatile.Read(ref _executionStarted) != 0;
        public Task Completion => _completion.Task;
        public IoResult Result { get; private set; } = IoResult.Failed("Command has not executed.");
        public virtual bool IsWrite => false;
        public long DirectWriteEpoch { private get; set; }

        protected bool CanDispatchDirectWrite(ControllerRuntime runtime)
        {
            if (DirectWriteEpoch == runtime.OutputEpoch && !runtime.IsDiagnosticMode && Volatile.Read(ref runtime._stopRequested) == 0)
                return true;
            Complete(IoResult.Cancelled("Direct write eligibility changed. Issue a new write."));
            return false;
        }
        public abstract void Execute(ControllerRuntime runtime);
        public bool TryBeginExecution()
        {
            if (Interlocked.CompareExchange(ref _state, 1, 0) != 0) return false;
            Volatile.Write(ref _executionStarted, 1);
            return true;
        }
        public virtual bool TryCancelPending(IoResult result)
        {
            if (Interlocked.CompareExchange(ref _state, 2, 0) != 0) return false;
            Result = result;
            _completion.TrySetResult(true);
            return true;
        }
        protected void Complete(IoResult result)
        {
            Result = result;
            Volatile.Write(ref _state, 2);
            _completion.TrySetResult(true);
        }
        public virtual void Fail(IoResult result) => Complete(result);
    }

    private void ThrowIfDisposed()
        => ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

    // Never take a gate held by native cleanup on an asynchronous caller's thread.
    private readonly object _asynchronousLifecycleGate = new();
    private Task<int>? _asynchronousStop;
    private Task? _asynchronousDisposal;
    /// <summary>Awaits worker termination without blocking the UI thread. A failed or timed-out stop remains retryable.</summary>
    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        Task<int> stop;
        lock (_asynchronousLifecycleGate)
        {
            if (Environment.CurrentManagedThreadId == Volatile.Read(ref _workerThreadId))
                throw new InvalidOperationException("A runtime worker cannot await its own stop.");
            // Admission and decision qualification close synchronously; native cleanup stays asynchronous.
            Volatile.Write(ref _stopRequested, 1);
            UpdateReadiness(ConnectionState.Stopping);
            if (_asynchronousStop is null || _asynchronousStop.IsCompleted)
                _asynchronousStop = Task.Run(Stop);
            stop = _asynchronousStop;
        }
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(_options.ShutdownTimeout);
        int result = await stop.WaitAsync(timeout.Token).ConfigureAwait(false);
        if (result != 0) throw new OperationCanceledException("Shutdown wait expired; transport ownership is retained.", timeout.Token);
    }
    /// <summary>Disposes on a bounded caller wait while retaining native ownership until actual completion.</summary>
    public ValueTask DisposeAsync()
    {
        Task disposal;
        lock (_asynchronousLifecycleGate)
        {
            Volatile.Write(ref _stopRequested, 1);
            UpdateReadiness(ConnectionState.Stopping);
            if (_asynchronousDisposal is null || _asynchronousDisposal.IsFaulted || _asynchronousDisposal.IsCanceled)
                _asynchronousDisposal = Task.Run(Dispose);
            disposal = _asynchronousDisposal;
        }
        return new ValueTask(disposal.WaitAsync(_options.ShutdownTimeout));
    }

    /// <summary>Releases owned resources; native ownership cannot be revoked by a timeout.</summary>
    public void Dispose()
    {
        lock (_lifecycleGate)
        {
            if (_resourcesReleased) return;
            Volatile.Write(ref _disposed, 1);
            _commands.Writer.TryComplete();
            if (_worker is not { IsAlive: true })
            {
                ReleaseResources();
                if (CleanupFailure is { } failure) throw failure;
                return;
            }
        }
        // Background cleanup records failures; the external lifetime owner observes them.
        int stopped = Stop();
        if (stopped != 0 && Thread.CurrentThread != _worker)
            throw new TimeoutException("Shutdown timed out; the worker retains transport ownership and will release resources when its native call returns.");
    }

    private bool TryCloseTransport()
    {
        TransportCleanupException? failure = null;
        try
        {
            var result = _transport.Close();
            if (!result.IsSuccess) failure = new("Close", result);
        }
        catch (Exception error) { failure = new("Close", IoResult.Failed("Transport close threw an exception."), error); }
        _transportClosePending = failure != null;
        Volatile.Write(ref _cleanupFailure, failure);
        return failure == null;
    }

    private void PublishCleanupFailure(TransportCleanupException failure)
        => PublishHealth(_disposed != 0 || Volatile.Read(ref _stopRequested) != 0
            ? ConnectionState.Stopping : ConnectionState.Offline,
            failure.Message, failure.Result.NativeCode,
            failure.Result.ErrorClass == ErrorClass.None ? ErrorClass.Unknown : failure.Result.ErrorClass);

    // Caller holds the lifecycle gate; no active transport call. Failed disposal is retryable.
    private void ReleaseResources()
    {
        if (_resourcesReleased) return;
        while (_commands.Reader.TryRead(out var pending))
        { pending.TryCancelPending(IoResult.Cancelled()); pending.Retire(); }
        try { _transport.Dispose(); }
        catch (Exception error)
        {
            var failure = new TransportCleanupException("Dispose",
                IoResult.Failed("Transport disposal threw an exception."), error);
            Volatile.Write(ref _cleanupFailure, failure);
            PublishCleanupFailure(failure);
            return;
        }
        _transportClosePending = false;
        Volatile.Write(ref _cleanupFailure, null);
        _disposeCts.Cancel();
        _disposeCts.Dispose();
        _workAvailable.Dispose();
        _metrics?.Dispose();
        _resourcesReleased = true;
        PublishHealth(ConnectionState.Disposed, null);
    }
}

