using System.Runtime.CompilerServices;
using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>
/// Owns one native session with bounded request/subscription admission, ordered typed batches,
/// overlapping-write exclusion, and shutdown that joins every owner before native disposal.
/// Shared acquisition groups with bounded per-item fallback; no automatic command retries or global registry.
/// </summary>
public sealed partial class NodeSession<TNode> : IControllerEndpoint, ISignalGeneration where TNode : notnull
{
    private readonly NodeSessionOptions _options;
    private readonly PayloadBudget _requestBytes, _inputBytes, _outputBytes;
    private long _generation;
    long ISignalGeneration.Generation => Interlocked.Read(ref _generation);
    bool ISignalGeneration.IsCurrent(long generation)
    {
        lock (_gate) return _open && !_stopping && _generation == generation;
    }
    private readonly object _gate = new();
    private readonly INodeTransport<TNode> _transport;
    private readonly SemaphoreSlim _dispatch;
    private readonly CancellationTokenSource _stop = new();
    private readonly HashSet<TNode> _writeOwners = new();
    private readonly NodeCapabilities _capabilities;
    private readonly int _maximumOutstanding;
    private Task? _opening, _shutdown, _cancelCallbacks;
    private TaskCompletionSource? _drained;
    private int _active, _requests, _subscriptions, _managedSubscriptions;
    private readonly int _maximumSubscriptions;
    private readonly int _maximumValueBytes;
    private NodeOperationLimits _effectiveLimits;
    private TaskCompletionSource _ready = NewGate(), _generationChanged = NewGate();
    private bool _initialOpenComplete, _connectionAttached, _connectionReported;
    private static TaskCompletionSource NewGate() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    private bool _open, _stopping, _disposed;
    private ConnectionState _state;

    /// <summary>Take exclusive lifetime ownership of a transport. Configured limits are capped by provider limits. The session opens only on StartAsync.</summary>
    public NodeSession(INodeTransport<TNode> transport, NodeSessionOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(transport);
        _options = options ?? new NodeSessionOptions();
        _options.Validate();
        _maximumValueBytes = _options.MaximumValueBytes;
        _maximumSubscriptions = _options.MaximumSubscriptionItems;
        _capabilities = transport.Capabilities;
        if ((_capabilities & ~(NodeCapabilities.Read | NodeCapabilities.Write | NodeCapabilities.Subscribe)) != 0
            || transport.MaxBatchSize <= 0 || transport.MaxConcurrentRequests <= 0)
            throw new ArgumentException("Invalid native transport capabilities or limits.", nameof(transport));
        _transport = transport; _maximumOutstanding = _options.MaximumOutstandingRequests;
        MaximumBatchSize = Math.Min(_options.MaximumBatchSize, transport.MaxBatchSize);
        MaximumConcurrentRequests = Math.Min(_options.MaximumConcurrentRequests, transport.MaxConcurrentRequests);
        _effectiveLimits = new(
            (_capabilities & NodeCapabilities.Read) != 0 ? MaximumBatchSize : 0,
            (_capabilities & NodeCapabilities.Write) != 0 ? MaximumBatchSize : 0,
            (_capabilities & NodeCapabilities.Subscribe) != 0 ? MaximumBatchSize : 0, _maximumValueBytes);
        _dispatch = new SemaphoreSlim(MaximumConcurrentRequests, MaximumConcurrentRequests);
        _requestBytes = new(_options.MaximumOutstandingBytes);
        _inputBytes = new(_options.MaximumCachedInputBytes);
        _outputBytes = new(_options.MaximumStagedOutputBytes);
        InitializeMetrics();
    }

    /// <summary>Unique session lifetime, shared by its native observations and receipts.</summary>
    public Guid EndpointInstanceId { get; } = Guid.NewGuid();
    /// <summary>Session access/lifetime status, independent of per-node quality.</summary>
    public ConnectionState State { get { lock (_gate) return _state; } }
    /// <summary>Configured batch ceiling capped by the provider's static maximum. Current service limits may be lower.</summary>
    public int MaximumBatchSize { get; }
    /// <summary>Cached, configuration-capped service limits. Negotiated after opening and refreshed before recovered access.
    /// Querying this property performs no provider I/O. Before opening these are configured ceilings.
    /// Unsupported service counts are zero, including before opening.</summary>
    public NodeOperationLimits EffectiveLimits { get { lock (_gate) return _effectiveLimits; } }
    /// <summary>Effective maximum simultaneous native requests.</summary>
    public int MaximumConcurrentRequests { get; }
    /// <summary>Separate limit for acquired input/stream owners; these do not consume request admission.</summary>
    public int MaximumSubscriptions => _maximumSubscriptions;
    /// <summary>Admitted queued/executing native requests.</summary>
    public int OutstandingRequestCount { get { lock (_gate) return _requests; } }
    /// <summary>Active native stream/input items, including items enrolled in shared or polled groups.</summary>
    public int ActiveSubscriptionCount { get { lock (_gate) return _subscriptions; } }
    /// <summary>All retained request and subscription owners, joined during shutdown.</summary>
    public int OutstandingCount { get { lock (_gate) return _active; } }

    /// <summary>Admit one shared opening attempt without awaiting the provider.
    /// Await WaitForReadyAsync before submitting native operations.</summary>
    public Task StartAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_stopping, this);
            if (_opening is null)
            {
                _state = ConnectionState.Connecting;
                _inputSnapshot = _inputs.Values.ToArray();
                _opening = OpenAsync();
                if (_inputs.Values.Any(input => input.Shared)) _inputAcquisition = AcquireInputsAsync(_opening);
            }
        }
        return Task.CompletedTask;
    }

    /// <summary>Await the shared native opening attempt. Cancellation ends only this
    /// wait, leaving connection and cleanup ownership with the session.</summary>
    public Task WaitForReadyAsync(CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_stopping, this);
            if (_opening is null) throw new InvalidOperationException("Start the endpoint before awaiting readiness.");
            return _ready.Task.WaitAsync(cancellationToken);
        }
    }

    private async Task OpenAsync()
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        _stop.Token.ThrowIfCancellationRequested();
        try
        {
            if (_transport is INodeConnectionSource connection)
            {
                connection.ConnectionStateChanged += OnConnectionStateChanged;
                _connectionAttached = true;
            }
            await _transport.OpenAsync(_stop.Token).ConfigureAwait(false);
            var limits = ReadLimits();
            lock (_gate)
            {
                _stop.Token.ThrowIfCancellationRequested();
                _initialOpenComplete = true;
                if (!_connectionReported) SetConnectionState(ConnectionState.Online, limits);
                else SetConnectionState(_state, limits);
            }
            // No provider/user code runs while holding the session ownership lock.
            foreach (var input in _inputs.Values.Where(input => !input.Shared))
            {
                _stop.Token.ThrowIfCancellationRequested();
                input.Start();
            }
            lock (_gate) if (_open && !_stopping) _ready.TrySetResult();
        }
        catch (Exception error)
        {
            lock (_gate)
            {
                if (!_stopping) { _open = false; _state = ConnectionState.Offline; _ready.TrySetException(error); }
            }
            throw;
        }
    }

    private void OnConnectionStateChanged(ConnectionState state)
    {
        if (Volatile.Read(ref _stopping)) return;
        if (state is not (ConnectionState.Connecting or ConnectionState.Reconnecting or ConnectionState.Offline
            or ConnectionState.Online or ConnectionState.Degraded))
            throw new ArgumentOutOfRangeException(nameof(state), "Adapter reports access state; the endpoint owns stopping and disposal.");
        NodeOperationLimits? limits = null;
        if (state is ConnectionState.Online or ConnectionState.Degraded)
        {
            try { limits = ReadLimits(); }
            catch
            {
                long obsolete;
                lock (_gate) { obsolete = _generation; if (!_stopping) SetConnectionState(ConnectionState.Offline); }
                InvalidateInputs(obsolete);
                throw;
            }
        }
        long previous;
        bool invalidated;
        lock (_gate)
        {
            if (_stopping) return;
            _connectionReported = true;
            previous = _generation;
            SetConnectionState(state, limits);
            invalidated = previous != _generation && previous != 0;
        }
        if (invalidated) InvalidateInputs(previous);
    }

    private void InvalidateInputs(long obsoleteGeneration)
    {
        // Signal reads take signal -> owner locks. Never reverse that ordering for invalidation/observation.
        foreach (var input in _inputs.Values) input.Invalidate(obsoleteGeneration);
    }

    private NodeOperationLimits ReadLimits()
    {
        var limits = _transport.Limits;
        if (limits.ValueBytes <= 0)
            throw new InvalidDataException("Invalid effective native service limits.");
        return new(ServiceLimit(limits.ReadNodes, NodeCapabilities.Read), ServiceLimit(limits.WriteNodes, NodeCapabilities.Write),
            ServiceLimit(limits.SubscriptionItems, NodeCapabilities.Subscribe), Math.Min(_maximumValueBytes, limits.ValueBytes));

        int ServiceLimit(int count, NodeCapabilities capability)
        {
            bool supported = (_capabilities & capability) != 0;
            if (count < 0 || supported && (count == 0 || count > _transport.MaxBatchSize))
                throw new InvalidDataException($"Invalid effective limit for native service '{capability}'.");
            return supported ? Math.Min(MaximumBatchSize, count) : 0;
        }
    }

    // Caller owns _gate. Generation changes and readiness revocation precede waking old streams.
    private void SetConnectionState(ConnectionState state, NodeOperationLimits? limits = null)
    {
        bool accessible = state is ConnectionState.Online or ConnectionState.Degraded;
        if (accessible && _inputAcquisitionFailure is not null) { _state = ConnectionState.Offline; return; }
        if (_open && (!accessible || limits.HasValue && limits.Value != _effectiveLimits))
        {
            Interlocked.Increment(ref _recoveries);
            _recoveryAt = _options.TimeProvider.GetTimestamp();
            _open = false;
            Interlocked.Increment(ref _generation);
            if (_ready.Task.IsCompleted) _ready = NewGate();
            var previous = _generationChanged;
            _generationChanged = NewGate();
            previous.TrySetResult();
        }
        _state = state;
        if (limits.HasValue) _effectiveLimits = limits.Value;
        if (accessible && _initialOpenComplete)
        {
            if (!_open && _recoveries != 0)
            {
                long ticks = Math.Max(0, _options.TimeProvider.GetElapsedTime(_recoveryAt).Ticks);
                if (ticks > _maximumRecoveryTicks) Interlocked.Exchange(ref _maximumRecoveryTicks, ticks);
            }
            if (_generation == 0) Interlocked.Increment(ref _generation);
            _open = true;
            _ready.TrySetResult();
        }
    }

    /// <summary>Submit one homogeneous typed native read batch. The returned task retains ownership after a canceled WaitAsync. Cancellation applies before dispatch only.</summary>
    public Task<IReadOnlyList<SignalSample<T>>> ReadAsync<T>(ReadOnlySpan<TNode> nodes, CancellationToken cancellationToken = default,
        int? maximumValueBytes = null)
    {
        ValidateCount(nodes.Length); long generation = Reserve(NodeCapabilities.Read, nodes.Length);
        long bytes = 0;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            int valueBound = ResolvePayloadBound<T>(maximumValueBytes);
            bytes = ReserveRequestBytes(checked((long)nodes.Length * ((long)valueBound + Unsafe.SizeOf<SignalSample<T>>() + Unsafe.SizeOf<TNode>())));
            var copy = CopyNodes(nodes);
            return ReadCoreAsync<T>(copy, cancellationToken, generation, valueBound, bytes);
        }
        catch { _requestBytes.Release(bytes); Release(); throw; }
    }

    private async Task<IReadOnlyList<SignalSample<T>>> ReadCoreAsync<T>(TNode[] nodes, CancellationToken admissionToken, long generation,
        int valueBound, long reservedBytes)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        bool entered = false;
        try
        {
            using (var admission = CancellationTokenSource.CreateLinkedTokenSource(admissionToken, _stop.Token))
                await _dispatch.WaitAsync(admission.Token).ConfigureAwait(false);
            entered = true;
            lock (_gate)
            {
                admissionToken.ThrowIfCancellationRequested();
                _stop.Token.ThrowIfCancellationRequested();
                if (!_open || _generation != generation) throw new InvalidOperationException("Native read admission belongs to an invalidated connection.");
            }
            var result = await _transport.ReadAsync<T>(nodes, _stop.Token).ConfigureAwait(false);
            if (result is null || result.Length != nodes.Length) throw new InvalidDataException("Native read result count differs from the submitted batch.");
            foreach (var sample in result) { ValidateSample(sample); ValidateValueSize(sample, valueBound); }
            lock (_gate)
            {
                if (_stopping || !_open || _generation != generation)
                    for (int i = 0; i < result.Length; i++)
                    {
                        var sample = result[i];
                        if (!sample.IsGood) continue;
                        result[i] = new(sample.Value, true, SignalQuality.Disconnected, sample.UpdatedAt,
                            sample.Age, sample.Version, sample.OldestVersion, sample.Source,
                            sample.SourceTimestamp, sample.ServerTimestamp, sample.NativeStatusCode, sample.SourceEpoch, sample.SourceSequence, sample.UpdateKind);
                    }
            }
            return Array.AsReadOnly(result);
        }
        finally
        {
            if (entered) _dispatch.Release();
            _requestBytes.Release(reservedBytes);
            Release();
        }
    }

    /// <summary>
    /// Submit exactly one write batch and return its final-result receipt immediately. Cancellation applies
    /// before dispatch only; use Completion.WaitAsync for a bounded caller wait. Reference-bearing values
    /// other than string require an explicit detached immutable snapshot function, executed before admission to dispatch.
    /// </summary>
    public NodeWriteReceipt<TNode> SubmitWrite<T>(ReadOnlySpan<TNode> nodes, ReadOnlySpan<T> values,
        Func<T, T>? snapshot = null, CancellationToken cancellationToken = default)
        => SubmitWriteCore(nodes, values, snapshot, cancellationToken, null);

    private NodeWriteReceipt<TNode> SubmitWriteCore<T>(ReadOnlySpan<TNode> nodes, ReadOnlySpan<T> values,
        Func<T, T>? snapshot, CancellationToken cancellationToken, object? bindingOwner, SignalWriteGuard? guard = null, long? requiredGeneration = null)
    {
        ValidateCount(nodes.Length);
        if (nodes.Length != values.Length) throw new ArgumentException("Node and value counts differ.", nameof(values));
        if (snapshot is null && typeof(T) != typeof(string) && RuntimeHelpers.IsReferenceOrContainsReferences<T>())
            throw new ArgumentException("Reference-bearing values require a detached immutable snapshot function.", nameof(snapshot));
        if (!TryReserve(NodeCapabilities.Write, nodes.Length, out long generation))
        {
            if (bindingOwner is null) throw new InvalidOperationException("Native operation capacity reached; nothing was dispatched.");
            var rejected = new NodeWriteReceipt<TNode>(EndpointInstanceId, CopyNodes(nodes), generation);
            rejected.Completion = Task.FromResult(WriteFailure(nodes.Length, OutputTransferOutcome.NotAttempted,
                new(IoStatus.Busy, Message: "Native operation capacity reached; nothing was dispatched.")));
            return rejected;
        }
        TNode[]? copy = null;
        bool claimed = false;
        long bytes = 0;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (requiredGeneration.HasValue && requiredGeneration != generation)
                throw new InvalidOperationException("Staged native output belongs to an invalidated connection.");
            int valueLimit = EffectiveLimits.ValueBytes;
            long payloadBytes = checked((long)nodes.Length * (Unsafe.SizeOf<T>() + Unsafe.SizeOf<TNode>() + Unsafe.SizeOf<NodeWriteResult>()));
            foreach (var value in values) payloadBytes = checked(payloadBytes + PayloadSize<T>.Validate(value, valueLimit));
            if (!_requestBytes.TryReserve(payloadBytes))
            {
                if (bindingOwner is null) throw new InvalidOperationException("Native request payload budget reached; nothing was dispatched.");
                var rejected = new NodeWriteReceipt<TNode>(EndpointInstanceId, CopyNodes(nodes), generation);
                rejected.Completion = Task.FromResult(WriteFailure(nodes.Length, OutputTransferOutcome.NotAttempted,
                    new(IoStatus.Busy, Message: "Native request payload budget reached; nothing was dispatched.")));
                Release();
                return rejected;
            }
            bytes = payloadBytes;
            copy = CopyNodes(nodes);
            var payload = new T[values.Length];
            for (int i = 0; i < values.Length; i++)
            {
                payload[i] = snapshot is null ? values[i] : snapshot(values[i]);
                ValidateValueSize(payload[i], valueLimit);
                if (PayloadSize<T>.Measure(payload[i]) > PayloadSize<T>.Measure(values[i]))
                    throw new InvalidDataException("Snapshot must not increase retained payload storage.");
            }
            lock (_gate)
            {
                if (_stopping) throw new ObjectDisposedException(nameof(NodeSession<TNode>));
                foreach (var node in copy)
                {
                    if (_boundOutputs.TryGetValue(node, out var bound) && !ReferenceEquals(bound, bindingOwner))
                        throw new InvalidOperationException("A bound output owns this node. Use its typed handle.");
                    if (_writeOwners.Contains(node)) throw new InvalidOperationException("A pending write already owns a node in this batch.");
                }
                foreach (var node in copy) _writeOwners.Add(node);
                claimed = true;
            }
            var receipt = new NodeWriteReceipt<TNode>(EndpointInstanceId, copy, generation);
            receipt.Completion = WriteCoreAsync(copy, payload, receipt, cancellationToken, guard, bytes);
            return receipt;
        }
        catch { _requestBytes.Release(bytes); Release(claimed ? copy : null); throw; }
    }

    private async Task<IReadOnlyList<NodeWriteResult>> WriteCoreAsync<T>(TNode[] nodes, T[] values,
        NodeWriteReceipt<TNode> receipt, CancellationToken admissionToken, SignalWriteGuard? guard, long reservedBytes)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        bool entered = false;
        try
        {
            using (var admission = CancellationTokenSource.CreateLinkedTokenSource(admissionToken, _stop.Token))
                await _dispatch.WaitAsync(admission.Token).ConfigureAwait(false);
            entered = true;
            if (guard is not null && !guard.IsCurrent())
                return WriteFailure(nodes.Length, OutputTransferOutcome.NotAttempted, IoResult.Cancelled("Decision expired or acquisition changed before dispatch."));
            lock (_gate)
            {
                admissionToken.ThrowIfCancellationRequested();
                _stop.Token.ThrowIfCancellationRequested();
                if (!_open || _generation != receipt.SessionGeneration)
                    return WriteFailure(nodes.Length, OutputTransferOutcome.NotAttempted, IoResult.Cancelled("Native connection changed before dispatch; restage the command."));
                receipt.MarkDispatched();
            }
            var results = await _transport.WriteAsync<T>(nodes, values, _stop.Token).ConfigureAwait(false);
            if (results is null || results.Length != nodes.Length)
                return WriteFailure(nodes.Length, OutputTransferOutcome.DeliveryUncertain, IoResult.ProtocolError(message: "Native write result count differs from the submitted batch."));
            for (int i = 0; i < results.Length; i++)
            {
                var result = results[i];
                if (!Enum.IsDefined(result.Outcome) || !Enum.IsDefined(result.Result.Status) || result.Result.UnitsTransferred < 0
                    || (result.Outcome == OutputTransferOutcome.TransportSucceeded) != result.Result.IsSuccess)
                    results[i] = new(OutputTransferOutcome.DeliveryUncertain, IoResult.ProtocolError(message: "Inconsistent native write outcome."));
            }
            // Final provider outcomes describe the admitted operation, including late known success.
            // They never re-arm an old generation or acknowledge machine completion. An adapter that
            // loses proof of the physical effect must return DeliveryUncertain, not successful defaults.
            return Array.AsReadOnly(results);
        }
        catch (OperationCanceledException)
        {
            return WriteFailure(nodes.Length, receipt.DispatchStarted ? OutputTransferOutcome.DeliveryUncertain : OutputTransferOutcome.NotAttempted,
                IoResult.Cancelled("Native write canceled; inspect the outcome before retrying."));
        }
        catch (Exception error)
        {
            return WriteFailure(nodes.Length, receipt.DispatchStarted ? OutputTransferOutcome.DeliveryUncertain : OutputTransferOutcome.NotAttempted,
                IoResult.Failed($"Native write failed ({error.GetType().Name})."));
        }
        finally
        {
            if (entered) _dispatch.Release();
            _requestBytes.Release(reservedBytes);
            Release(nodes);
        }
    }

    private static IReadOnlyList<NodeWriteResult> WriteFailure(int count, OutputTransferOutcome outcome, IoResult error)
    {
        var results = new NodeWriteResult[count];
        Array.Fill(results, new NodeWriteResult(outcome, error));
        return Array.AsReadOnly(results);
    }

    /// <summary>Observe an explicitly owned native stream. Its budget is separate from requests.
    /// Recovery joins the old enumerator before acquiring a new one; no writes are replayed.</summary>
    public async IAsyncEnumerable<SignalSample<T>> ObserveAsync<T>(TNode node, [EnumeratorCancellation] CancellationToken cancellationToken = default,
        int? maximumValueBytes = null)
    {
        await foreach (var publication in ObserveCoreAsync<T>(node, false, cancellationToken, maximumValueBytes).ConfigureAwait(false))
            yield return publication.Sample;
    }

    private async IAsyncEnumerable<(SignalSample<T> Sample, long Generation)> ObserveCoreAsync<T>(TNode node,
        bool managed, [EnumeratorCancellation] CancellationToken cancellationToken, int? maximumValueBytes = null)
    {
        ArgumentNullException.ThrowIfNull(node);
        if (!ReserveSubscription(managed)) yield break;
        long reservedBytes = 0;
        try
        {
            int valueBound = ResolvePayloadBound<T>(maximumValueBytes);
            if (!managed)
            {
                if (!_inputBytes.TryReserve(valueBound)) throw new InvalidOperationException("Native stream payload budget reached.");
                reservedBytes = valueBound;
            }
            using var owner = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _stop.Token);
            while (!owner.IsCancellationRequested)
            {
                try { await WaitForReadyAsync(owner.Token).ConfigureAwait(false); }
                catch (OperationCanceledException) when (owner.IsCancellationRequested || Volatile.Read(ref _stopping)) { yield break; }
                catch (ObjectDisposedException) when (Volatile.Read(ref _stopping)) { yield break; }
                long generation;
                Task changed;
                lock (_gate) { generation = _generation; changed = _generationChanged.Task; }
                if (!((ISignalGeneration)this).IsCurrent(generation)) continue;
                using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(owner.Token);
                var ended = NewGate();
                Task cancellation = CancelStreamOnChangeAsync(changed, ended.Task, lifetime);
                try
                {
                    await using var enumerator = _transport.ObserveAsync<T>(node, lifetime.Token).GetAsyncEnumerator(lifetime.Token);
                    while (true)
                    {
                        bool available;
                        try { available = await enumerator.MoveNextAsync().ConfigureAwait(false); }
                        catch (OperationCanceledException) when (lifetime.IsCancellationRequested) { break; }
                        if (!available || owner.IsCancellationRequested || !((ISignalGeneration)this).IsCurrent(generation)) break;
                        var sample = enumerator.Current;
                        ValidateSample(sample, allowVerification: true);
                        ValidateValueSize(sample, Math.Min(valueBound, EffectiveLimits.ValueBytes));
                        yield return (sample, generation);
                    }
                }
                finally { ended.TrySetResult(); await cancellation.ConfigureAwait(false); }
                if (owner.IsCancellationRequested) yield break;
                if (((ISignalGeneration)this).IsCurrent(generation)) yield break;
                yield return (SignalSample<T>.Unavailable(SignalQuality.Disconnected), generation);
            }
        }
        finally { _inputBytes.Release(reservedBytes); ReleaseSubscription(managed); }
    }

    private static async Task CancelStreamOnChangeAsync(Task changed, Task ended, CancellationTokenSource lifetime)
    {
        if (await Task.WhenAny(changed, ended).ConfigureAwait(false) == changed)
            await lifetime.CancelAsync().ConfigureAwait(false);
    }

    private static void ValidateSample<T>(SignalSample<T> sample, bool allowVerification = false)
    {
        if (!Enum.IsDefined(sample.Quality) || sample.Quality == SignalQuality.Good && !sample.HasValue && !(allowVerification && sample.IsVerification)
            || (sample.UpdateKind & SignalUpdateKind.VerifiedUnchanged) != 0 && !sample.IsVerification
            || sample.HasValue && (sample.Source != SignalObservationSource.ReadBack || !sample.IsSinglePublication))
            throw new InvalidDataException("Native values must be qualified coherent readback samples.");
    }

    private void ValidateCount(int count)
    {
        if (count <= 0 || count > MaximumBatchSize) throw new ArgumentOutOfRangeException(nameof(count), "Batch must be nonempty and within the configured node limit.");
    }

    private static TNode[] CopyNodes(ReadOnlySpan<TNode> nodes)
    {
        var copy = nodes.ToArray();
        var unique = new HashSet<TNode>();
        foreach (var node in copy)
        {
            ArgumentNullException.ThrowIfNull(node);
            if (!unique.Add(node)) throw new ArgumentException("Duplicate node in batch.", nameof(nodes));
        }
        return copy;
    }

    private long Reserve(NodeCapabilities capability, int count)
    {
        if (!TryReserve(capability, count, out var generation)) throw new InvalidOperationException("Native request capacity reached; nothing was dispatched.");
        return generation;
    }

    private bool TryReserve(NodeCapabilities capability, int count, out long generation)
    {
        lock (_gate)
        {
            RequireRequestAccess();
            if ((_capabilities & capability) == 0) throw new NotSupportedException("Native service is not supported.");
            int limit = capability == NodeCapabilities.Read ? _effectiveLimits.ReadNodes : _effectiveLimits.WriteNodes;
            if (count > limit) throw new ArgumentOutOfRangeException(nameof(count), "Batch exceeds the current native service limit; nothing was dispatched.");
            generation = _generation;
            return TryReserveRequest();
        }
    }

    // Caller holds _gate for both access validation and reservation.
    private void RequireRequestAccess()
    {
        ObjectDisposedException.ThrowIf(_stopping, this);
        if (!_open) throw new InvalidOperationException("Start the session and await current readiness before submitting operations.");
    }

    private bool TryReserveRequest()
    {
        if (_requests >= _maximumOutstanding) { Interlocked.Increment(ref _rejectedRequests); return false; }
        _requests++;
        if (_active++ == 0) _drained = NewGate();
        return true;
    }

    private bool ReserveSubscription(bool managed)
    {
        lock (_gate)
        {
            if (managed && _stopping) return false;
            ObjectDisposedException.ThrowIf(_stopping, this);
            if (_opening is null) throw new InvalidOperationException("Start the endpoint before acquiring a native stream.");
            if ((_capabilities & NodeCapabilities.Subscribe) == 0) throw new NotSupportedException("Native subscriptions are not supported.");
            // Explicit streams cannot steal capacity reserved by composed endpoint inputs.
            if (_subscriptions >= _maximumSubscriptions || !managed && _subscriptions - _managedSubscriptions >= _maximumSubscriptions - _inputs.Count)
                throw new InvalidOperationException("Native subscription capacity reached; no stream was acquired.");
            _subscriptions++;
            if (managed) _managedSubscriptions++;
            if (_active++ == 0) _drained = NewGate();
            return true;
        }
    }

    private void ReleaseSubscription(bool managed)
    {
        lock (_gate)
        {
            _subscriptions--;
            if (managed) _managedSubscriptions--;
            if (--_active == 0) _drained!.TrySetResult();
        }
    }

    private void Release(TNode[]? writes = null)
    {
        lock (_gate)
        {
            if (writes is not null) foreach (var node in writes) _writeOwners.Remove(node);
            _requests--;
            if (--_active == 0) _drained!.TrySetResult();
        }
    }

    /// <summary>Reject new work, cancel acquisition, join all operations/subscriptions and dispose the provider. Caller cancellation ends only the wait. Failed provider disposal can be retried.</summary>
    public Task StopAsync(CancellationToken cancellationToken = default)
    {
        Task shutdown;
        long? obsolete = null;
        lock (_gate)
        {
            if (!_stopping)
            {
                obsolete = _generation;
                Interlocked.Increment(ref _generation);
                _ready.TrySetCanceled(_stop.Token);
                _generationChanged.TrySetResult();
            }
            _stopping = true; _open = false;
            _state = _disposed ? ConnectionState.Disposed : ConnectionState.Stopping;
            if (_shutdown is null || _shutdown.IsCompleted && !_shutdown.IsCompletedSuccessfully && !_disposed)
            {
                _cancelCallbacks ??= _stop.CancelAsync();
                _shutdown = CloseAsync(_opening, _drained?.Task ?? Task.CompletedTask, _cancelCallbacks);
            }
            shutdown = _shutdown;
        }
        if (obsolete.HasValue) InvalidateInputs(obsolete.Value);
        return cancellationToken.CanBeCanceled ? shutdown.WaitAsync(cancellationToken) : shutdown;
    }

    private async Task CloseAsync(Task? opening, Task drained, Task callbacks)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        // Open failures belong to WaitForReadyAsync; ownership is still joined before cleanup.
        if (opening is not null) try { await opening.ConfigureAwait(false); } catch { }
        Exception? inputError = null;
        try
        {
            if (_inputAcquisition is not null) await _inputAcquisition.ConfigureAwait(false);
        }
        catch (Exception error) { inputError = error; }
        try { await Task.WhenAll(_inputs.Values.Select(input => input.DisposeAsync().AsTask())).ConfigureAwait(false); }
        catch (Exception error) { inputError = inputError is null ? error : new AggregateException(inputError, error); }
        await drained.ConfigureAwait(false);
        foreach (var output in _boundOutputs.Values.OfType<IBoundOutput>()) output.ClearIntent();
        Exception? cancellationError = null;
        try { await callbacks.ConfigureAwait(false); } catch (Exception error) { cancellationError = error; }
        try { await _transport.DisposeAsync().ConfigureAwait(false); }
        catch (Exception error)
        {
            if (inputError is not null || cancellationError is not null)
                throw new AggregateException(new[] { inputError, cancellationError, error }.OfType<Exception>());
            throw;
        }
        if (_connectionAttached && _transport is INodeConnectionSource connection)
        {
            connection.ConnectionStateChanged -= OnConnectionStateChanged;
            _connectionAttached = false;
        }
        lock (_gate)
        {
            _disposed = true;
            _state = ConnectionState.Disposed;
            _metrics?.Dispose();
            _dispatch.Dispose(); _stop.Dispose();
        }
        if (inputError is not null && cancellationError is not null) throw new AggregateException(inputError, cancellationError);
        if (inputError is not null) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(inputError).Throw();
        if (cancellationError is not null) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(cancellationError).Throw();
    }

    /// <summary>Await actual session cleanup. Does not forcibly release an active native call.</summary>
    public ValueTask DisposeAsync() => new(StopAsync());
}
