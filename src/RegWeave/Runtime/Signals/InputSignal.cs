using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>Validated observed-only handle. Cached reads do not initiate I/O or include desired edits.</summary>
public sealed class InputSignal<T> : IObservableSignal<T>, IObservable<SignalSample<T>>
{
    private SignalObservation<T>? _observations;
    IObservable<SignalSample<T>> IObservableSignal<T>.Observe(int? capacity, long maximumBufferedBytes)
        => LazyInitializer.EnsureInitialized(ref _observations, () => _runtime.CreateObservation(this)).Observe(capacity, maximumBufferedBytes);
    /// <summary>Observe latest qualified state. Intermediate pending states may coalesce; subscription does not start or stop hardware.</summary>
    public IDisposable Subscribe(IObserver<SignalSample<T>> observer) => ((IObservableSignal<T>)this).Observe(null).Subscribe(observer);
    private readonly ControllerRuntime _runtime;
    internal ControllerRuntime Endpoint => _runtime;
    internal readonly RegisterAreaDescriptor Descriptor;
    internal readonly int DecodeByteCount;
    internal InputSignal(ControllerRuntime runtime, RegisterDefinition<T> definition,
        RegisterAreaDescriptor descriptor, TimeSpan freshnessThreshold, int decodeByteCount)
    {
        _runtime = runtime; Definition = definition; Descriptor = descriptor;
        FreshnessThreshold = freshnessThreshold;
        DecodeByteCount = decodeByteCount;
    }
    private System.Collections.Concurrent.ConcurrentDictionary<(long Address, int Bit), InputSignal<bool>>? _bits;
    /// <summary>Projects an absolute byte-addressed bit inside this existing byte-block observation. Adds no monitor.</summary>
    public InputSignal<bool> Bit(long byteAddress, int bit)
    {
        var binding = Definition.Binding;
        if (typeof(T) != typeof(byte[]) || Descriptor.NativeUnitBits != 8 || binding.Layout.NativeUnitBits != 8
            || binding.ValueByteOffset != 0 || byteAddress < binding.Address.UnitIndex
            || byteAddress - binding.Address.UnitIndex >= binding.LogicalByteCount || bit is < 0 or > 7)
            throw new ArgumentOutOfRangeException(nameof(byteAddress), "Bit must belong to the observed byte block.");
        return LazyInitializer.EnsureInitialized(ref _bits).GetOrAdd((byteAddress, bit), point => _runtime.BindInput(new RegisterDefinition<bool>(
            $"{Definition.Id}.Byte{point.Address}.Bit{point.Bit}", new RegisterBinding(new(binding.Address.Area, point.Address),
                BuiltInValueTypes.Bit, new RegisterLayout(8, 1, binding.Layout.ByteOrder, binding.Layout.UnitOrder, binding.Layout.BitOrder), point.Bit),
            RegisterAccess.ReadOnly), FreshnessThreshold));
    }
    /// <summary>Immutable semantic identity, wire binding and access permissions.</summary>
    public RegisterDefinition<T> Definition { get; }
    /// <summary>Stable semantic identity of the bound signal.</summary>
    public string SignalId => Definition.Id;
    /// <summary>Unique endpoint lifetime identity; never compare revisions from unrelated devices.</summary>
    public Guid EndpointInstanceId => _runtime.EndpointInstanceId;
    /// <summary>Owning logical area's acquisition generation.</summary>
    public ISignalGeneration Acquisition => _runtime.Store.Acquisition(Definition.Binding.Address.Area);
    /// <summary>Freshness Threshold value within the owning register, layout or provider contract.</summary>
    public TimeSpan FreshnessThreshold { get; }
    /// <summary>Returns HasValue from the managed cache, including during/after disposal.
    /// A disposed endpoint reports Disconnected and never qualified data. This does
    /// not access or extend native resource lifetime. Inspect IsGood for control use.</summary>
    public bool TryRead(out SignalSample<T> sample) => _runtime.TryReadSample(this, out sample);
    /// <summary>Explicit bounded worker read; receipt exposes late native completion independently of caller waiting.</summary>
    public Task<RegisterDirectReadReceipt<T>> ReadAsync(CancellationToken cancellationToken = default)
        => _runtime.ReadInputAsync(this, cancellationToken);
}
