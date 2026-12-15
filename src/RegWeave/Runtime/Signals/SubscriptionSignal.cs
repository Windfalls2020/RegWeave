using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>
/// Bounded latest-value observation of an asynchronous native subscription or polling stream.
/// Owns enumeration, cancellation, publication and monotonic freshness; adds no register address,
/// dedicated thread, event queue, automatic reconnect or command replay.
/// </summary>
/// <remarks>
/// The source must yield detached immutable/read-only values, map native quality, and use bounded
/// buffering and cooperative cancellation. Its enumerator must release its subscription in DisposeAsync.
/// One stream may represent a structured process image; use Select to expose its typed fields.
/// This is a state snapshot, not a lossless alarm/event stream. Connection credentials remain adapter-owned.
/// </remarks>
public sealed class SubscriptionSignal<T> : IObservableSignal<T>, IAsyncDisposable, IObservable<SignalSample<T>>, ISignalGeneration
{
    private long _generation;
    private readonly ISignalGeneration? _parentAcquisition;
    private long _parentGeneration;
    /// <summary>Acquisition generation for guarded decisions over this subscription.</summary>
    public ISignalGeneration Acquisition => this;
    long ISignalGeneration.Generation => Interlocked.Read(ref _generation);
    bool ISignalGeneration.IsCurrent(long generation)
    {
        lock (_gate)
            return _generation == generation && !_stopping && !_disposeRequested && _sample.IsGood && CurrentAge() < _freshnessThreshold
                && (_parentAcquisition is null || _parentAcquisition.IsCurrent(_parentGeneration));
    }
    private SignalObservation<T>? _observations;
    IObservable<SignalSample<T>> IObservableSignal<T>.Observe(int? capacity, long maximumBufferedBytes)
    {
        lock (_gate)
        {
            if (_observations is null)
            {
                _observations = new(_gate, () => { TryRead(out var sample); return sample; }, _clock, () => _freshnessThreshold);
                if (_disposeRequested) _observations.Complete();
                else if (_completion.IsFaulted) _observations.Complete(_completion.Exception!.InnerException ?? _completion.Exception);
                else if (_externalError is not null) _observations.Complete(_externalError);
            }
            return _observations.Observe(capacity, maximumBufferedBytes);
        }
    }
    /// <summary>Observe latest state without creating a second native acquisition. Pending intermediate states may coalesce.</summary>
    public IDisposable Subscribe(IObserver<SignalSample<T>> observer) => ((IObservableSignal<T>)this).Observe(null).Subscribe(observer);
    private readonly object _gate = new();
    private readonly Func<Action<SignalSample<T>, long?>, CancellationToken, Task> _acquire;
    private readonly TimeProvider _clock;
    private readonly TimeSpan _freshnessThreshold;
    private readonly int _maximumValueBytes;
    private SignalSample<T> _sample = SignalSample<T>.Unavailable(SignalQuality.Uninitialized);
    private long _receivedAt, _version;
    private ulong? _sourceEpoch, _sourceSequence;
    private bool _needsResync, _connectionResyncNeeded;
    private CancellationTokenSource? _cancellation;
    private Task _completion = Task.CompletedTask;
    private Task? _shutdown;
    private Exception? _externalError;
    private bool _stopping, _disposeRequested, _disposed, _external, _externalRunning;

    /// <summary>Bind once. Acquisition begins only on Start. The factory must create a fresh enumerator for each run.</summary>
    /// <param name="signalId">Stable application identity, not a protocol address.</param>
    /// <param name="acquire">Asynchronous acquisition owned until its enumerator finishes disposal.</param>
    /// <param name="freshnessThreshold">Maximum source age permitted for Good observations.</param>
    /// <param name="timeProvider">Clock used for monotonic elapsed age; defaults to the system clock.</param>
    /// <param name="deviceContextId">Optional shared endpoint lifetime identity; versions still belong to each signal.</param>
    /// <param name="maximumValueBytes">Maximum retained payload bytes for one publication; custom reference payloads implement IBoundedPayload.</param>
    public SubscriptionSignal(string signalId, Func<CancellationToken, IAsyncEnumerable<SignalSample<T>>> acquire,
        TimeSpan freshnessThreshold, TimeProvider? timeProvider = null, Guid? deviceContextId = null, int maximumValueBytes = 1_048_576)
        : this(signalId, acquire, freshnessThreshold, timeProvider, deviceContextId, null, maximumValueBytes) { }

    internal SubscriptionSignal(string signalId, Func<CancellationToken, IAsyncEnumerable<SignalSample<T>>> acquire,
        TimeSpan freshnessThreshold, TimeProvider? timeProvider, Guid? deviceContextId, ISignalGeneration? parentAcquisition, int maximumValueBytes = 1_048_576)
        : this(signalId, async (publish, token) =>
        {
            await foreach (var sample in acquire(token).WithCancellation(token).ConfigureAwait(false))
            {
                token.ThrowIfCancellationRequested();
                publish(sample);
            }
        }, freshnessThreshold, timeProvider, deviceContextId, parentAcquisition, maximumValueBytes)
    {
        ArgumentNullException.ThrowIfNull(acquire);
    }

    /// <summary>Bind a callback-based provider. Each Start supplies a distinct publication callback.
    /// The provider task owns registration and cleanup until completion. Supply detached samples
    /// with their age at callback delivery. Concurrent notifications publish in lock acquisition order.</summary>
    public static SubscriptionSignal<T> FromCallback(string signalId,
        Func<Action<SignalSample<T>>, CancellationToken, Task> acquire, TimeSpan freshnessThreshold,
        TimeProvider? timeProvider = null, Guid? deviceContextId = null, int maximumValueBytes = 1_048_576) =>
        new(signalId, acquire, freshnessThreshold, timeProvider, deviceContextId, null, maximumValueBytes);

    private SubscriptionSignal(string signalId, Func<Action<SignalSample<T>>, CancellationToken, Task> acquire,
        TimeSpan freshnessThreshold, TimeProvider? timeProvider, Guid? deviceContextId, ISignalGeneration? parentAcquisition = null, int maximumValueBytes = 1_048_576)
        : this(signalId, (publish, token) => acquire(sample => publish(sample, null), token),
            freshnessThreshold, timeProvider, deviceContextId, parentAcquisition, maximumValueBytes) { ArgumentNullException.ThrowIfNull(acquire); }

    internal static SubscriptionSignal<T> FromOwnedCallback(string signalId,
        Func<Action<SignalSample<T>, long?>, CancellationToken, Task> acquire, TimeSpan freshnessThreshold,
        TimeProvider? timeProvider, Guid deviceContextId, ISignalGeneration parent, int maximumValueBytes) =>
        new(signalId, acquire, freshnessThreshold, timeProvider, deviceContextId, parent, maximumValueBytes);

    // Shared acquisition uses the existing cache/observation implementation without a task or CTS per item.
    internal static SubscriptionSignal<T> CreateOwnedCache(string signalId, TimeSpan freshnessThreshold,
        TimeProvider timeProvider, Guid deviceContextId, ISignalGeneration parent, int maximumValueBytes) =>
        new(signalId, static (Action<SignalSample<T>, long?> _, CancellationToken _) => Task.CompletedTask,
            freshnessThreshold, timeProvider, deviceContextId, parent, maximumValueBytes)
        { _external = true };

    internal void ActivateOwned()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposeRequested, this);
            _externalRunning = true;
            _parentGeneration = _parentAcquisition!.Generation;
            Interlocked.Increment(ref _generation);
        }
    }

    internal void PublishOwned(SignalSample<T> sample, long generation)
    {
        lock (_gate)
            if (_externalRunning && !_stopping && !_disposeRequested) Publish(sample, generation);
    }

    internal void InvalidateOwned(long obsoleteGeneration)
    {
        lock (_gate)
        {
            if (_disposeRequested || _stopping || _parentGeneration != obsoleteGeneration) return;
            _connectionResyncNeeded = true;
            SetQuality(SignalQuality.Disconnected);
        }
    }

    internal void CompleteOwned(Exception? error)
    {
        lock (_gate)
        {
            _externalRunning = false;
            _externalError = error;
            SetQuality(error is null ? SignalQuality.Disconnected : SignalQuality.CommunicationError);
            if (error is not null) _observations?.Complete(error);
        }
    }

    private SubscriptionSignal(string signalId, Func<Action<SignalSample<T>, long?>, CancellationToken, Task> acquire,
        TimeSpan freshnessThreshold, TimeProvider? timeProvider, Guid? deviceContextId, ISignalGeneration? parentAcquisition, int maximumValueBytes)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(signalId);
        ArgumentNullException.ThrowIfNull(acquire);
        if (freshnessThreshold <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(freshnessThreshold));
        _clock = timeProvider ?? TimeProvider.System;
        if (_clock.TimestampFrequency <= 0) throw new ArgumentException("Clock must have a positive timestamp frequency.", nameof(timeProvider));
        if (deviceContextId == Guid.Empty) throw new ArgumentException("Endpoint lifetime identity cannot be empty.", nameof(deviceContextId));
        SignalId = signalId; EndpointInstanceId = deviceContextId ?? Guid.NewGuid();
        _acquire = acquire; _freshnessThreshold = freshnessThreshold;
        _parentAcquisition = parentAcquisition;
        _maximumValueBytes = PayloadSize<T>.Bound(maximumValueBytes);
        SignalObservation.Initialize();
    }

    /// <inheritdoc />
    public string SignalId { get; }
    /// <inheritdoc />
    public Guid EndpointInstanceId { get; }
    /// <summary>Current acquisition and enumerator-cleanup completion. Observe faults here or through StopAsync; before Start this is completed.</summary>
    public Task Completion { get { lock (_gate) return _completion; } }

    /// <summary>Starts acquisition without waiting for a first value. Rejects overlapping runs, pending cleanup and restart after a fault.</summary>
    public void Start()
    {
        lock (_gate)
        {
            if (_external) throw new InvalidOperationException("The endpoint owns shared acquisition.");
            ObjectDisposedException.ThrowIf(_disposeRequested, this);
            if (!_completion.IsCompleted || _shutdown is { IsCompleted: false })
                throw new InvalidOperationException("Previous acquisition or cleanup is still active.");
            if (!_completion.IsCompletedSuccessfully || _shutdown is { IsCompletedSuccessfully: false })
                throw new InvalidOperationException("Acquisition or cleanup failed. Observe Completion/StopAsync and repair the adapter before creating a new subscription.");
            _cancellation?.Dispose();
            _cancellation = new CancellationTokenSource();
            _shutdown = null; _stopping = false;
            _parentGeneration = _parentAcquisition?.Generation ?? 0;
            Interlocked.Increment(ref _generation);
            _sample = SignalSample<T>.Unavailable(SignalQuality.Uninitialized);
            _sourceEpoch = _sourceSequence = null;
            _needsResync = false;
            _connectionResyncNeeded = _version != 0;
            _observations?.Refresh();
            _completion = AcquireAsync(_cancellation.Token);
        }
    }

    /// <summary>Invalidates qualification immediately and requests cancellation once. Caller cancellation ends only the wait; ownership and restart exclusion persist until acquisition and cleanup finish.</summary>
    public Task StopAsync(CancellationToken cancellationToken = default)
    {
        Task shutdown;
        lock (_gate)
        {
            if (!_stopping) Interlocked.Increment(ref _generation);
            _stopping = true;
            SetQuality(SignalQuality.Disconnected);
            // CancelAsync executes registered callbacks asynchronously, outside this lock.
            // Join both tasks so a failing cancellation callback cannot bypass enumerator cleanup.
            shutdown = _shutdown ??= _cancellation is null
                ? Task.CompletedTask : Task.WhenAll(_cancellation.CancelAsync(), _completion);
        }
        return cancellationToken.CanBeCanceled ? shutdown.WaitAsync(cancellationToken) : shutdown;
    }

    /// <inheritdoc />
    public bool TryRead(out SignalSample<T> sample)
    {
        lock (_gate)
        {
            if (!_sample.HasValue) { sample = _sample; return false; }
            var age = CurrentAge();
            var quality = _sample.Quality;
            if (_parentAcquisition is not null && !_parentAcquisition.IsCurrent(_parentGeneration))
                quality = SignalQuality.Disconnected;
            else if (quality == SignalQuality.Good && age >= _freshnessThreshold)
                quality = SignalQuality.Stale;
            sample = new(_sample.Value, true, quality, _sample.UpdatedAt, age, _sample.Version, _sample.OldestVersion,
                _sample.Source, _sample.SourceTimestamp, _sample.ServerTimestamp, _sample.NativeStatusCode,
                _sample.SourceEpoch, _sample.SourceSequence, _sample.UpdateKind);
            return true;
        }
    }

    private async Task AcquireAsync(CancellationToken cancellationToken)
    {
        // Never run adapter factory/callback code under the composition lock or capture a UI context.
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        bool accepting = true;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            await _acquire((sample, parentGeneration) =>
            {
                lock (_gate)
                {
                    if (!accepting || _stopping || _cancellation?.Token != cancellationToken) return;
                    Publish(sample, parentGeneration);
                }
            }, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (Exception error)
        {
            lock (_gate) { accepting = false; SetQuality(SignalQuality.CommunicationError); _observations?.Complete(error); }
            throw;
        }
        finally
        {
            lock (_gate)
            {
                accepting = false;
                if (_sample.Quality != SignalQuality.CommunicationError) SetQuality(SignalQuality.Disconnected);
            }
        }
    }

    // Caller owns _gate. Shared and independently acquired signals have identical qualification rules.
    private void Publish(SignalSample<T> sample, long? parentGeneration)
    {
        if (sample.HasValue) PayloadSize<T>.Validate(sample.Value, _maximumValueBytes);
        if (sample.HasValue && (sample.Source != SignalObservationSource.ReadBack || !sample.IsSinglePublication))
            throw new InvalidOperationException("Subscription values must be coherent readback observations.");
        if (!Enum.IsDefined(sample.Quality) || sample.Quality == SignalQuality.Good && !sample.HasValue && !sample.IsVerification)
            throw new InvalidOperationException("Subscription quality is invalid.");
        if ((sample.UpdateKind & SignalUpdateKind.VerifiedUnchanged) != 0 && !sample.IsVerification)
            throw new InvalidOperationException("Verification must not replace the cached value.");
        if (_parentAcquisition is not null && parentGeneration is long sourceGeneration)
        {
            if (!_parentAcquisition.IsCurrent(sourceGeneration)) return;
            if (_parentGeneration != sourceGeneration)
            {
                Interlocked.Increment(ref _generation);
                _connectionResyncNeeded = true;
                SetQuality(SignalQuality.Disconnected);
            }
            _parentGeneration = sourceGeneration;
        }

        var kind = sample.UpdateKind;
        bool verification = sample.IsVerification;
        bool resynchronized = sample.HasValue && sample.IsGood && (kind & SignalUpdateKind.Resynchronized) != 0;
        bool loss = (kind & (SignalUpdateKind.DataLoss | SignalUpdateKind.SchemaChanged)) != 0;
        if (verification && (_needsResync || _connectionResyncNeeded || !_sample.HasValue || _sample.Quality != SignalQuality.Good))
        { SignalObservation.RecordRejectedPublication(); return; }
        if (sample.SourceEpoch is ulong incomingEpoch && _sourceEpoch is ulong currentEpoch && incomingEpoch < currentEpoch)
        { SignalObservation.RecordRejectedPublication(); return; }
        if ((kind & SignalUpdateKind.Replay) != 0)
        {
            _needsResync = true;
            SignalObservation.RecordRejectedPublication();
            Interlocked.Increment(ref _generation);
            SetQuality(SignalQuality.Uncertain);
            _sample.TryGetValue(out var retained);
            _sample = new(retained, _sample.HasValue, SignalQuality.Uncertain, _sample.UpdatedAt, _sample.Age,
                _sample.Version, _sample.OldestVersion, _sample.Source, _sample.SourceTimestamp, _sample.ServerTimestamp,
                _sample.NativeStatusCode, _sample.SourceEpoch, _sample.SourceSequence, SignalUpdateKind.Replay);
            _observations?.Refresh();
            return; // Replay is never a new observation/verification, including on initial delivery.
        }

        if (sample.SourceEpoch is ulong epoch && sample.SourceSequence is ulong sequence)
        {
            if (_sourceEpoch is ulong previousEpoch)
            {
                if (epoch < previousEpoch) return;
                if (epoch != previousEpoch) loss = true;
                else
                {
                    ulong distance = unchecked(sequence - _sourceSequence!.Value);
                    if (distance >= (1UL << 63)) { SignalObservation.RecordRejectedPublication(); return; }
                    if (distance == 0 && !verification && !resynchronized && !loss && !_connectionResyncNeeded)
                    { SignalObservation.RecordRejectedPublication(); return; }
                    if (distance > 1) loss = true;
                }
            }
            _sourceEpoch = epoch;
            _sourceSequence = sequence;
        }
        else if (_sourceEpoch.HasValue && !loss && (sample.HasValue || verification)) return; // Do not silently abandon source ordering.

        if (loss)
        {
            SignalObservation.RecordContinuityLoss();
            kind |= SignalUpdateKind.DataLoss;
            _needsResync = true;
            Interlocked.Increment(ref _generation);
            if (verification)
            {
                _sample.TryGetValue(out var retained);
                _sample = new(retained, _sample.HasValue, SignalQuality.Uncertain, _sample.UpdatedAt, _sample.Age,
                    _sample.Version, _sample.OldestVersion, _sample.Source, _sample.SourceTimestamp, _sample.ServerTimestamp,
                    _sample.NativeStatusCode, sample.SourceEpoch, sample.SourceSequence, kind);
                _observations?.Refresh();
            }
        }
        else if (resynchronized) Interlocked.Increment(ref _generation);
        if (verification)
        {
            // A cache/session keepalive or an old retained value cannot establish a new baseline.
            if (_needsResync || _connectionResyncNeeded || !_sample.HasValue || _sample.Quality != SignalQuality.Good
                || (kind & (SignalUpdateKind.Initial | SignalUpdateKind.Resynchronized)) != 0) return;
            sample = new(_sample.Value, true, SignalQuality.Good, sample.UpdatedAt, sample.Age, sample.Version, sample.OldestVersion,
                SignalObservationSource.ReadBack, _sample.SourceTimestamp, sample.ServerTimestamp, sample.NativeStatusCode,
                sample.SourceEpoch, sample.SourceSequence, kind);
        }
        if (_sample.IsGood && CurrentAge() >= _freshnessThreshold) Interlocked.Increment(ref _generation);
        if (!_sample.HasValue && sample.HasValue && _version == 0) kind |= SignalUpdateKind.Initial;
        if (sample.HasValue && sample.IsGood && _connectionResyncNeeded)
        {
            kind |= SignalUpdateKind.Resynchronized;
            _connectionResyncNeeded = false;
        }
        if (resynchronized) _needsResync = false;
        var quality = _needsResync && sample.Quality == SignalQuality.Good ? SignalQuality.Uncertain : sample.Quality;
        if (sample.Quality == SignalQuality.Disconnected) _connectionResyncNeeded = true;
        _receivedAt = _clock.GetTimestamp();
        long version = checked(++_version);
        sample.TryGetValue(out var value);
        if (_sample.IsGood && quality != SignalQuality.Good) Interlocked.Increment(ref _generation);
        _sample = new(value, sample.HasValue, quality, sample.UpdatedAt, sample.Age,
            version, version, sample.Source, sample.SourceTimestamp, sample.ServerTimestamp, sample.NativeStatusCode,
            sample.SourceEpoch, sample.SourceSequence, kind);
        _observations?.Refresh();
    }

    private void SetQuality(SignalQuality quality)
    {
        if (_sample.IsGood && quality != SignalQuality.Good) Interlocked.Increment(ref _generation);
        _sample.TryGetValue(out var value);
        _sample = new(value, _sample.HasValue, quality, _sample.UpdatedAt, _sample.Age, _sample.Version,
            _sample.OldestVersion, _sample.Source, _sample.SourceTimestamp, _sample.ServerTimestamp, _sample.NativeStatusCode,
            _sample.SourceEpoch, _sample.SourceSequence, _sample.UpdateKind);
        _observations?.Refresh();
    }

    private TimeSpan CurrentAge()
    {
        var elapsed = _clock.GetElapsedTime(_receivedAt);
        if (elapsed < TimeSpan.Zero) elapsed = TimeSpan.Zero;
        var initialAge = _sample.Age ?? TimeSpan.Zero;
        return elapsed.Ticks > TimeSpan.MaxValue.Ticks - initialAge.Ticks ? TimeSpan.MaxValue : initialAge + elapsed;
    }

    /// <summary>Requests stop and awaits actual enumerator cleanup. Cleanup faults remain observable; no driver resource is forcibly released.</summary>
    public async ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            if (_disposed) return;
            _disposeRequested = true;
        }
        try { await StopAsync().ConfigureAwait(false); }
        finally
        {
            // StopAsync joins cancellation callbacks and enumerator cleanup even when either fails.
            // Release our own token/cache after that join; the original cleanup exception still propagates.
            lock (_gate)
            {
                if (!_disposed)
                {
                    _cancellation?.Dispose();
                    _cancellation = null;
                    _sample = SignalSample<T>.Unavailable(SignalQuality.Disconnected);
                    _observations?.Complete();
                    _disposed = true;
                }
            }
        }
    }
}
