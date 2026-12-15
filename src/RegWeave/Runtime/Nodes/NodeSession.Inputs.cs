using RegWeave.Core;

namespace RegWeave.Runtime;

public sealed partial class NodeSession<TNode>
{
    private readonly Dictionary<TNode, IBoundInput> _inputs = new();
    private readonly Dictionary<string, IBoundInput> _inputIds = new(StringComparer.Ordinal);
    private IBoundInput[] _inputSnapshot = Array.Empty<IBoundInput>();

    /// <summary>Read cached requested/provider-revised sampling settings for a composed input.
    /// Effective is null before registration or when the protocol does not report it. This is not measured source age/cadence.</summary>
    public bool TryGetInputSamplingInterval(string signalId, out TimeSpan requested, out TimeSpan? effective)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(signalId);
        lock (_gate)
        {
            if (_inputIds.TryGetValue(signalId, out var input))
            { requested = input.Interval; effective = _open ? input.GetEffectiveInterval(_generation) : null; return true; }
        }
        requested = default; effective = null; return false;
    }

    /// <summary>Compose an endpoint-owned input before StartAsync. Compatible aliases share acquisition;
    /// the endpoint starts, recovers and disposes it. Readiness does not imply a first qualified value.
    /// Sampling defaults to the subscription provider default; read-only polling requires an explicit positive interval.</summary>
    public IObservableSignal<T> Input<T>(string signalId, TNode node, TimeSpan freshnessThreshold, TimeProvider? timeProvider = null,
        TimeSpan? samplingInterval = null, int? maximumValueBytes = null)
        => ComposeInput<T>(signalId, node, freshnessThreshold, timeProvider, samplingInterval, maximumValueBytes, forcePolling: false);

    /// <summary>Compose an endpoint-owned polled input, even when this transport also supports native subscriptions.
    /// Reads share the session's request dispatcher and byte budget; no I/O starts until StartAsync.
    /// The interval is a fixed delay after each completed read, not a cyclic deadline guarantee.</summary>
    public IObservableSignal<T> PolledInput<T>(string signalId, TNode node, TimeSpan samplingInterval, TimeSpan freshnessThreshold,
        TimeProvider? timeProvider = null, int? maximumValueBytes = null)
        => ComposeInput<T>(signalId, node, freshnessThreshold, timeProvider, samplingInterval, maximumValueBytes, forcePolling: true);

    private IObservableSignal<T> ComposeInput<T>(string signalId, TNode node, TimeSpan freshnessThreshold,
        TimeProvider? timeProvider, TimeSpan? samplingInterval, int? maximumValueBytes, bool forcePolling)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(signalId);
        ArgumentNullException.ThrowIfNull(node);
        timeProvider ??= TimeProvider.System;
        if (freshnessThreshold <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(freshnessThreshold));
        if (timeProvider.TimestampFrequency <= 0) throw new ArgumentException("Clock must have a positive timestamp frequency.", nameof(timeProvider));
        var interval = samplingInterval ?? TimeSpan.Zero;
        if (interval < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(samplingInterval));
        bool polling = forcePolling || (_capabilities & NodeCapabilities.Subscribe) == 0;
        bool shared = polling || _transport is INodeSubscriptionTransport<TNode>;
        if (polling && (_capabilities & NodeCapabilities.Read) == 0)
            throw new NotSupportedException("Polled inputs require native read support.");
        if (polling && !forcePolling && interval <= TimeSpan.Zero)
            throw new NotSupportedException("Read-only transports require an explicit positive samplingInterval for polled inputs.");
        if (polling && (interval < TimeSpan.FromMilliseconds(1) || interval.TotalMilliseconds > uint.MaxValue - 1))
            throw new ArgumentOutOfRangeException(nameof(samplingInterval), "Polled acquisition requires a timer interval from 1 ms through 4294967294 ms.");
        if (!shared && interval != TimeSpan.Zero)
            throw new NotSupportedException("This provider's per-item streams do not accept sampling intervals. Implement shared subscription acquisition.");
        int payloadBound = ResolvePayloadBound<T>(maximumValueBytes);
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_stopping, this);
            if (_inputIds.TryGetValue(signalId, out var named))
            {
                if (named is BoundInput<T> same && EqualityComparer<TNode>.Default.Equals(same.Node, node)
                    && same.Freshness == freshnessThreshold && same.Interval == interval && same.Polling == polling && same.PayloadBound == payloadBound
                    && ReferenceEquals(same.Clock, timeProvider)) return same.Signal;
                throw new InvalidOperationException("Input identity already has another node, type or acquisition policy.");
            }
            if (_opening is not null) throw new InvalidOperationException("Compose native inputs before starting the endpoint.");
            if (_inputs.TryGetValue(node, out var existing))
            {
                if (existing is not BoundInput<T> compatible || compatible.Freshness != freshnessThreshold || compatible.Interval != interval || compatible.Polling != polling || compatible.PayloadBound != payloadBound
                    || !ReferenceEquals(compatible.Clock, timeProvider))
                    throw new InvalidOperationException("Node already has an incompatible input type or acquisition policy.");
                _inputIds.Add(signalId, existing);
                return compatible.Signal;
            }
            if (_inputs.Count >= _maximumSubscriptions) throw new InvalidOperationException("Composed native input capacity reached.");
            if (!_inputBytes.TryReserve(payloadBound)) throw new InvalidOperationException("Native cached-input payload budget reached.");
            try
            {
                var signal = shared ? SubscriptionSignal<T>.CreateOwnedCache(signalId, freshnessThreshold, timeProvider, EndpointInstanceId, this, payloadBound)
                    : SubscriptionSignal<T>.FromOwnedCallback(signalId, async (publish, token) =>
                {
                    await foreach (var publication in ObserveCoreAsync<T>(node, true, token).ConfigureAwait(false))
                        publish(publication.Sample, publication.Generation);
                }, freshnessThreshold, timeProvider, EndpointInstanceId, this, payloadBound);
                var binding = new BoundInput<T>(node, freshnessThreshold, timeProvider, signal, interval, shared, polling, payloadBound, _inputBytes);
                _inputs.Add(node, binding);
                _inputIds.Add(signalId, binding);
                return signal;
            }
            catch { _inputBytes.Release(payloadBound); throw; }
        }
    }

    // Type erasure belongs to the endpoint's heterogeneous binding table, not to consumer values.
    private interface IBoundInput : IAsyncDisposable
    {
        bool Shared { get; }
        bool Polling { get; }
        TimeSpan Interval { get; }
        TimeSpan? GetEffectiveInterval(long generation);
        void SetEffectiveInterval(TimeSpan? interval, long generation);
        Type ValueType { get; }
        int PayloadBound { get; }
        long ReadReservationBytes { get; }
        TimeSpan? ReadAge();
        void Start();
        void Complete(Exception? error);
        void Invalidate(long obsoleteGeneration);
        void Enroll(INodeSubscription<TNode> group, long generation, int valueBytes, Func<bool> accepting, Action<Exception> fail);
        IPollBatch CreatePollBatch(IBoundInput[] inputs);
    }
    private sealed record BoundInput<T>(TNode Node, TimeSpan Freshness, TimeProvider Clock, SubscriptionSignal<T> Signal,
        TimeSpan Interval, bool Shared, bool Polling, int PayloadBound, PayloadBudget Budget) : IBoundInput
    {
        private int _reserved = PayloadBound;
        private TimeSpan? _effectiveInterval;
        private long _intervalGeneration;
        // This binding object is private to the endpoint and never exposed to adapter/consumer code.
        public TimeSpan? GetEffectiveInterval(long generation) { lock (this) return generation == _intervalGeneration ? _effectiveInterval : null; }
        public void SetEffectiveInterval(TimeSpan? interval, long generation)
        { lock (this) { _effectiveInterval = interval; _intervalGeneration = generation; } }
        public Type ValueType => typeof(T);
        public TimeSpan? ReadAge() { Signal.TryRead(out var sample); return sample.Age; }
        public long ReadReservationBytes => (long)PayloadBound + System.Runtime.CompilerServices.Unsafe.SizeOf<SignalSample<T>>() + System.Runtime.CompilerServices.Unsafe.SizeOf<TNode>();
        public void Start() { if (Shared) Signal.ActivateOwned(); else Signal.Start(); }
        public void Complete(Exception? error) { if (Shared) Signal.CompleteOwned(error); }
        public void Invalidate(long obsoleteGeneration) => Signal.InvalidateOwned(obsoleteGeneration);
        public void Enroll(INodeSubscription<TNode> group, long generation, int valueBytes, Func<bool> accepting, Action<Exception> fail) =>
            group.Add<T>(Node, sample =>
            {
                try
                {
                    if (!accepting()) return;
                    ValidateSample(sample, allowVerification: true);
                    ValidateValueSize(sample, Math.Min(valueBytes, PayloadBound));
                    Signal.PublishOwned(sample, generation);
                }
                catch (Exception error) { fail(error); }
            });
        public IPollBatch CreatePollBatch(IBoundInput[] inputs) => new PollBatch<T>(inputs.Cast<BoundInput<T>>().ToArray());
        public async ValueTask DisposeAsync()
        {
            try { await Signal.DisposeAsync().ConfigureAwait(false); }
            finally { Budget.Release(Interlocked.Exchange(ref _reserved, 0)); }
        }
    }
}
