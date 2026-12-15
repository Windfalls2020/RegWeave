using System.Runtime.CompilerServices;
using System.Diagnostics.Metrics;
using RegWeave.Core;

namespace RegWeave.Runtime;

// Process-lifetime counters own no signals/endpoints and invoke no collector on
// acquisition/subscriber drains. Standard listeners collect them on their own thread.
internal static class SignalObservation
{
    private static long _failures, _overflows, _continuityLosses, _rejectedPublications, _coalesced, _maximumDeliveryLag;
    private static readonly Meter Meter = new("RegWeave.Observation");
    static SignalObservation()
    {
        Meter.CreateObservableCounter("regweave.observation.callback_failures", () => Interlocked.Read(ref _failures));
        Meter.CreateObservableCounter("regweave.observation.overflows", () => Interlocked.Read(ref _overflows));
        Meter.CreateObservableCounter("regweave.signal.continuity_losses", () => Interlocked.Read(ref _continuityLosses));
        Meter.CreateObservableCounter("regweave.signal.rejected_publications", () => Interlocked.Read(ref _rejectedPublications));
        Meter.CreateObservableCounter("regweave.observation.coalesced", () => Interlocked.Read(ref _coalesced));
        Meter.CreateObservableGauge("regweave.observation.delivery_lag.max", () => TimeSpan.FromTicks(Interlocked.Read(ref _maximumDeliveryLag)).TotalSeconds, "s");
    }
    internal static void Initialize() { }
    internal static void RecordObserverFailure() => Interlocked.Increment(ref _failures);
    internal static void RecordObservationOverflow() => Interlocked.Increment(ref _overflows);
    internal static void RecordContinuityLoss() => Interlocked.Increment(ref _continuityLosses);
    internal static void RecordRejectedPublication() => Interlocked.Increment(ref _rejectedPublications);
    internal static void RecordCoalescing() => Interlocked.Increment(ref _coalesced);
    internal static void RecordDeliveryLag(long ticks)
    {
        long old;
        while ((old = Interlocked.Read(ref _maximumDeliveryLag)) < ticks
            && Interlocked.CompareExchange(ref _maximumDeliveryLag, ticks, old) != old) { }
    }
}

// Uses the source's publication lock. Only internal capture/enqueue runs under that lock;
// all application notifications run on serialized, bounded subscriber drains.
internal sealed class SignalObservation<T> : IThreadPoolWorkItem
{
    private readonly object _gate;
    private readonly Func<SignalSample<T>> _read;
    private readonly Func<TimeSpan> _freshness;
    private readonly TimeProvider _clock;
    private readonly Action<Action<bool>>? _attach, _detach;
    private readonly Action<bool> _changed;
    private readonly Action _expired;
    private readonly List<Listener> _listeners = new();
    private readonly PayloadBudget _bytes = new(67_108_864);
    private SignalSample<T> _current;
    private long _capturedAt;
    private bool _hasCurrent, _ended, _refreshQueued, _coalesced;
    private int _orderedListeners;
    private Exception? _error;

    internal SignalObservation(object gate, Func<SignalSample<T>> read, TimeProvider clock, Func<TimeSpan> freshness,
        Action<Action<bool>>? attach = null, Action<Action<bool>>? detach = null)
    {
        SignalObservation.Initialize();
        _gate = gate; _read = read; _clock = clock; _freshness = freshness; _attach = attach; _detach = detach;
        _changed = end => { if (end) Complete(); else Refresh(); };
        _expired = Refresh;
    }

    internal IObservable<SignalSample<T>> Observe(int? capacity, long maximumBufferedBytes = 4_194_304)
    {
        if (capacity is <= 0 or > 65536) throw new ArgumentOutOfRangeException(nameof(capacity));
        if (maximumBufferedBytes <= 0 || maximumBufferedBytes > 67_108_864) throw new ArgumentOutOfRangeException(nameof(maximumBufferedBytes));
        return new Stream(this, capacity, maximumBufferedBytes);
    }

    private sealed class Stream(SignalObservation<T> owner, int? capacity, long maximumBytes) : IObservable<SignalSample<T>>
    { public IDisposable Subscribe(IObserver<SignalSample<T>> observer) => owner.Subscribe(observer, capacity, maximumBytes); }

    private IDisposable Subscribe(IObserver<SignalSample<T>> observer, int? capacity, long maximumBytes)
    {
        ArgumentNullException.ThrowIfNull(observer);
        lock (_gate)
        {
            if (_listeners.Count >= 256) throw new InvalidOperationException("Signal observer limit reached.");
            var listener = new Listener(this, observer, capacity, maximumBytes);
            if (_ended) { listener.End(_error); return listener; }
            if (_listeners.Count == 0) _attach?.Invoke(_changed);
            // Registration and snapshot capture share the publisher lock, so updates cannot slip between them.
            RefreshCore();
            if (_ended) { listener.End(_error); return listener; }
            _listeners.Add(listener);
            if (capacity.HasValue) _orderedListeners++;
            if (!listener.Enqueue(_current, _capturedAt)) Remove(listener);
            ScheduleExpiry();
            return listener;
        }
    }

    internal void Refresh()
    {
        lock (_gate)
        {
            if (_ended || _listeners.Count == 0) return;
            if (_orderedListeners == 0 && _listeners.Count > 1)
            {
                if (!_refreshQueued)
                {
                    _refreshQueued = true;
                    ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
                }
                else { _coalesced = true; SignalObservation.RecordCoalescing(); }
                return;
            }
            RefreshCore();
            ScheduleExpiry();
        }
    }

    void IThreadPoolWorkItem.Execute()
    {
        lock (_gate)
        {
            _refreshQueued = false;
            if (_ended || _listeners.Count == 0) return;
            RefreshCore(_coalesced);
            _coalesced = false;
            ScheduleExpiry();
        }
    }

    private void RefreshCore(bool coalesced = false)
    {
        SignalSample<T> sample;
        try { sample = _read(); }
        catch (ObjectDisposedException) { Complete(); return; }
        catch (Exception error) { Complete(error); return; }
        long now = _clock.GetTimestamp();
        bool changed = !_hasCurrent || sample.Version != _current.Version || sample.OldestVersion != _current.OldestVersion
            || sample.HasValue != _current.HasValue || sample.Quality != _current.Quality || sample.Source != _current.Source
            || sample.NativeStatusCode != _current.NativeStatusCode || sample.SourceTimestamp != _current.SourceTimestamp
            || sample.ServerTimestamp != _current.ServerTimestamp || sample.SourceEpoch != _current.SourceEpoch
            || sample.SourceSequence != _current.SourceSequence || sample.UpdateKind != _current.UpdateKind;
        _current = sample; _capturedAt = now; _hasCurrent = true;
        if (changed)
            for (int i = _listeners.Count - 1; i >= 0; i--)
                if (!_listeners[i].Enqueue(coalesced ? sample.WithLocalCoalescing() : sample, now)) Remove(_listeners[i]);
    }

    private void ScheduleExpiry()
    {
        var scheduler = ObservationClock.For(_clock);
        var threshold = _freshness();
        if (_ended || _listeners.Count == 0 || !_current.IsGood || _current.Age is null || threshold == TimeSpan.MaxValue)
        { scheduler.Cancel(_expired); return; }
        var remaining = threshold - _current.Age.Value;
        // A source must qualify an expired value on Refresh; avoid a busy loop for a faulty external clock/source.
        if (remaining <= TimeSpan.Zero) { scheduler.Cancel(_expired); return; }
        scheduler.Schedule(_expired, remaining);
    }

    internal void Complete(Exception? error = null)
    {
        lock (_gate)
        {
            if (_ended) return;
            _ended = true; _error = error;
            _detach?.Invoke(_changed);
            ObservationClock.For(_clock).Cancel(_expired);
            foreach (var listener in _listeners) listener.End(error);
            _listeners.Clear();
            _current = default; _hasCurrent = false;
        }
    }

    private void Remove(Listener listener)
    {
        lock (_gate)
        {
            if (!_listeners.Remove(listener)) return;
            if (listener.Ordered) _orderedListeners--;
            if (_listeners.Count != 0) return;
            _detach?.Invoke(_changed);
            ObservationClock.For(_clock).Cancel(_expired);
            _current = default; _hasCurrent = false;
        }
    }

    private SignalSample<T> ForDelivery(SignalSample<T> sample, long capturedAt)
    {
        var age = sample.Age;
        if (age is not null)
        {
            var elapsed = _clock.GetElapsedTime(capturedAt);
            if (elapsed < TimeSpan.Zero) elapsed = TimeSpan.Zero;
            SignalObservation.RecordDeliveryLag(elapsed.Ticks);
            age = elapsed.Ticks > TimeSpan.MaxValue.Ticks - age.Value.Ticks ? TimeSpan.MaxValue : age.Value + elapsed;
        }
        var quality = sample.IsGood && age >= _freshness() ? SignalQuality.Stale : sample.Quality;
        sample.TryGetValue(out var value);
        // Built-in binary values must not let one observer mutate another observer's publication.
        if (PayloadSize<T>.PrimitiveArray && value is Array bytes) value = (T)(object)bytes.Clone();
        return new(value, sample.HasValue, quality, sample.UpdatedAt, age, sample.Version, sample.OldestVersion,
            sample.Source, sample.SourceTimestamp, sample.ServerTimestamp, sample.NativeStatusCode, sample.SourceEpoch, sample.SourceSequence, sample.UpdateKind);
    }

    private sealed class Listener : IDisposable, IThreadPoolWorkItem
    {
        private readonly SignalObservation<T> _owner;
        private readonly IObserver<SignalSample<T>> _observer;
        private readonly object _deliveryGate = new();
        private readonly Queue<(SignalSample<T> Sample, long At, long Bytes)> _queue;
        private readonly int? _capacity;
        private readonly long _maximumBytes;
        private long _heldBytes, _metadataBytes;
        private bool _running, _disposed, _terminal;
        private Exception? _error;
        internal Listener(SignalObservation<T> owner, IObserver<SignalSample<T>> observer, int? capacity, long maximumBytes)
        {
            _owner = owner; _observer = observer; _capacity = capacity; _maximumBytes = maximumBytes;
            // Reserve maximum queue backing storage up front; draining does not free a Queue's array.
            _metadataBytes = checked((long)((capacity ?? 1) + 1) * (Unsafe.SizeOf<SignalSample<T>>() + 16));
            if (_metadataBytes > maximumBytes || !owner._bytes.TryReserve(_metadataBytes))
                throw new InvalidOperationException("Observation metadata exceeds the bounded buffer budget.");
            _heldBytes = _metadataBytes;
            try { _queue = new(Math.Min(capacity ?? 1, 16)); }
            catch { owner._bytes.Release(_metadataBytes); throw; }
        }

        internal bool Ordered => _capacity.HasValue;

        internal bool Enqueue(SignalSample<T> sample, long at)
        {
            lock (_deliveryGate)
            {
                if (_disposed || _terminal) return false;
                long bytes;
                try { bytes = sample.HasValue ? checked(PayloadSize<T>.Measure(sample.Value) * (PayloadSize<T>.PrimitiveArray ? 2 : 1)) : 0; }
                catch (Exception error) { Fail(error); return false; }
                if (_capacity is null)
                {
                    if (_queue.Count != 0) { sample = sample.WithLocalCoalescing(); SignalObservation.RecordCoalescing(); }
                    ClearPending();
                }
                else if (_queue.Count >= _capacity.Value)
                {
                    Fail(new InvalidOperationException("Ordered signal observation overflowed; updates were not delivered.")); return false;
                }
                if (bytes > _maximumBytes - _heldBytes || !_owner._bytes.TryReserve(bytes))
                { Fail(new InvalidOperationException("Signal observation payload budget reached; updates were not delivered.")); return false; }
                _heldBytes += bytes;
                _queue.Enqueue((sample, at, bytes)); Schedule(); return true;
            }
        }
        private void ClearPending()
        {
            while (_queue.TryDequeue(out var pending)) { _heldBytes -= pending.Bytes; _owner._bytes.Release(pending.Bytes); }
        }
        private void ReleaseMetadata()
        {
            if (_metadataBytes == 0) return;
            _queue.TrimExcess();
            _heldBytes -= _metadataBytes; _owner._bytes.Release(_metadataBytes); _metadataBytes = 0;
        }
        private void Fail(Exception error)
        {
            ClearPending(); _terminal = true; _error = error;
            SignalObservation.RecordObservationOverflow(); Schedule();
        }
        internal void End(Exception? error)
        { lock (_deliveryGate) { if (_disposed || _terminal) return; _terminal = true; _error = error; Schedule(); } }
        private void Schedule()
        {
            if (_running) return;
            _running = true;
            ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
        }
        void IThreadPoolWorkItem.Execute()
        {
            for (int budget = 0; budget < 32; budget++)
            {
                (SignalSample<T> Sample, long At, long Bytes) next = default;
                bool hasNext; Exception? error;
                lock (_deliveryGate)
                {
                    if (_disposed) { _running = false; return; }
                    hasNext = _queue.TryDequeue(out next);
                    if (!hasNext && !_terminal) { _running = false; return; }
                    error = _error;
                    if (!hasNext) { _disposed = true; ReleaseMetadata(); }
                }
                try
                {
                    if (hasNext) _observer.OnNext(_owner.ForDelivery(next.Sample, next.At));
                    else { if (error is null) _observer.OnCompleted(); else _observer.OnError(error); return; }
                }
                catch
                {
                    SignalObservation.RecordObserverFailure();
                    Dispose(); return;
                }
                finally
                {
                    if (hasNext) lock (_deliveryGate) { _heldBytes -= next.Bytes; _owner._bytes.Release(next.Bytes); }
                }
            }
            // Yield a bounded quantum. No task/thread is created for each update.
            ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
        }
        public void Dispose()
        {
            lock (_deliveryGate) { _disposed = true; ClearPending(); ReleaseMetadata(); }
            _owner.Remove(this);
        }
    }
}

// One lazy timer per TimeProvider; deadlines use monotonic timestamps and are removed on last unsubscribe.
internal sealed class ObservationClock
{
    private static readonly ConditionalWeakTable<TimeProvider, ObservationClock> Clocks = new();
    internal static ObservationClock For(TimeProvider clock) => Clocks.GetValue(clock, static key => new(key));
    private readonly object _gate = new();
    private readonly TimeProvider _clock;
    private readonly SortedSet<(long At, long Id, Action Action)> _queue = new(Comparer<(long At, long Id, Action Action)>.Create(
        static (a, b) => a.At != b.At ? a.At.CompareTo(b.At) : a.Id.CompareTo(b.Id)));
    private readonly Dictionary<Action, (long At, long Id, Action Action)> _entries = new();
    private ITimer? _timer;
    private long _id, _armedAt = long.MaxValue;
    private ObservationClock(TimeProvider clock) => _clock = clock;
    internal void Schedule(Action callback, TimeSpan remaining)
    {
        lock (_gate)
        {
            if (_entries.Remove(callback, out var old)) _queue.Remove(old);
            long now = _clock.GetTimestamp();
            double ticks = Math.Ceiling(remaining.TotalSeconds * _clock.TimestampFrequency);
            long due = ticks >= long.MaxValue - (double)now ? long.MaxValue : now + (long)ticks;
            var entry = (due, ++_id, callback); _entries.Add(callback, entry); _queue.Add(entry);
            Arm();
        }
    }
    internal void Cancel(Action callback)
    { lock (_gate) { if (_entries.Remove(callback, out var old)) _queue.Remove(old); Arm(); } }
    private void Arm()
    {
        if (_queue.Count == 0) { _timer?.Dispose(); _timer = null; _armedAt = long.MaxValue; return; }
        long at = _queue.Min.At;
        if (_timer is not null && at == _armedAt) return;
        _timer ??= _clock.CreateTimer(static state => ((ObservationClock)state!).Tick(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        _armedAt = at;
        long now = _clock.GetTimestamp();
        var delay = at <= now ? TimeSpan.Zero : _clock.GetElapsedTime(now, at);
        if (delay.TotalMilliseconds > int.MaxValue) delay = TimeSpan.FromMilliseconds(int.MaxValue);
        _timer.Change(delay, Timeout.InfiniteTimeSpan);
    }
    private void Tick()
    {
        List<Action> ready = new();
        lock (_gate)
        {
            _armedAt = long.MaxValue;
            long now = _clock.GetTimestamp();
            while (_queue.Count != 0 && _queue.Min.At <= now)
            {
                var entry = _queue.Min; _queue.Remove(entry); _entries.Remove(entry.Action); ready.Add(entry.Action);
            }
            Arm();
        }
        foreach (var callback in ready) callback();
    }
}
