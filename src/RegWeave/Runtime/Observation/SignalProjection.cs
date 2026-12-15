using System.Buffers;
using RegWeave.Codecs;
using RegWeave.Core;

namespace RegWeave.Runtime;

// One conversion/cache implementation for both scalar selectors and payload codecs.
// Only the observable variant implements observation; cache-only inputs stay cache-only.
internal class SignalProjection<TSource, TResult>(ICachedSignal<TSource> input,
    Func<TSource, TResult>? selector, IPayloadCodec<TResult>? codec = null, int maximumValueBytes = 1_048_576) : ICachedSignal<TResult>
{
    private readonly int _payloadBound = PayloadSize<TResult>.Bound(maximumValueBytes);
    private readonly object _gate = new();
    private long _version;
    private bool _cached, _valid;
    private TResult _value = default!;
    public string SignalId => input.SignalId;
    public Guid EndpointInstanceId => input.EndpointInstanceId;
    public ISignalGeneration? Acquisition => input.Acquisition;

    public bool TryRead(out SignalSample<TResult> sample)
    {
        if (codec is not null && input is InputSignal<byte[]> frame)
        {
            var buffer = ArrayPool<byte>.Shared.Rent(codec.ByteCount);
            try
            {
                var raw = frame.ReadSnapshot(buffer.AsMemory(0, codec.ByteCount));
                sample = Convert(new((TSource)(object)buffer, raw.HasValue, raw.Quality, raw.UpdatedAt,
                    raw.Age, raw.Version, raw.OldestVersion, raw.Source, raw.SourceTimestamp, raw.ServerTimestamp, raw.NativeStatusCode, raw.SourceEpoch, raw.SourceSequence, raw.UpdateKind), true);
            }
            finally { ArrayPool<byte>.Shared.Return(buffer); }
        }
        else sample = Convert(input.ReadSnapshot(), true);
        return sample.HasValue;
    }

    internal SignalSample<TResult> Convert(SignalSample<TSource> sample, bool recheck = false)
    {
        if (!sample.IsReadable) return Wrap(default!, false, sample.ReadabilityQuality, sample);
        lock (_gate)
            if (_cached && _version == sample.Version)
                return Wrap(_value, _valid, _valid ? sample.Quality : SignalQuality.InvalidData, sample);

        // User code runs outside both source publication and projection cache locks.
        TResult value = default!; bool valid = true;
        try
        {
            if (codec is null) value = selector!(sample.Value);
            else
            {
                if (sample.Value is not byte[] bytes || bytes.Length < codec.ByteCount
                    || input is not InputSignal<byte[]> && bytes.Length != codec.ByteCount)
                    throw new FormatException("Payload and codec capacities differ.");
                value = codec.Decode(bytes.AsSpan(0, codec.ByteCount));
            }
            PayloadSize<TResult>.Validate(value, _payloadBound);
        }
        catch (Exception error) when (error is ArgumentException or FormatException or OverflowException or InvalidDataException)
        { valid = false; }
        if (recheck)
        {
            SignalSample<TSource> current;
            if (codec is not null && input is InputSignal<byte[]> frame)
            {
                // Decode has returned a detached value. The caller still owns this
                // pooled buffer, so reuse it to recheck publication/age without allocation.
                var bytes = (byte[])(object)sample.Value!;
                var raw = frame.ReadSnapshot(bytes.AsMemory(0, codec.ByteCount));
                current = new((TSource)(object)bytes, raw.HasValue, raw.Quality, raw.UpdatedAt,
                    raw.Age, raw.Version, raw.OldestVersion, raw.Source, raw.SourceTimestamp, raw.ServerTimestamp, raw.NativeStatusCode, raw.SourceEpoch, raw.SourceSequence, raw.UpdateKind);
            }
            else current = input.ReadSnapshot();
            if (current.Version != sample.Version || !current.IsReadable)
                return Wrap(default!, false, current.IsReadable ? SignalQuality.Stale : current.ReadabilityQuality, current);
            sample = current;
        }
        lock (_gate)
        {
            // An older queued observation must not regress the shared conversion cache.
            if (!_cached || sample.Version > _version)
            { _value = value; _valid = valid; _version = sample.Version; _cached = true; }
        }
        return Wrap(value, valid, valid ? sample.Quality : SignalQuality.InvalidData, sample);
    }

    private static SignalSample<TResult> Wrap(TResult value, bool valid, SignalQuality quality, SignalSample<TSource> source)
        => new(value, valid, quality, source.UpdatedAt, source.Age, source.Version, source.OldestVersion,
            source.Source, source.SourceTimestamp, source.ServerTimestamp, source.NativeStatusCode, source.SourceEpoch, source.SourceSequence, source.UpdateKind);
}

internal sealed class ObservableSignalProjection<TSource, TResult>(IObservableSignal<TSource> input,
    Func<TSource, TResult>? selector, IPayloadCodec<TResult>? codec = null, int maximumValueBytes = 1_048_576)
    : SignalProjection<TSource, TResult>(input, selector, codec, maximumValueBytes), IObservableSignal<TResult>, IObservable<SignalSample<TResult>>
{
    public IObservable<SignalSample<TResult>> Observe(int? capacity = null, long maximumBufferedBytes = 4_194_304) => new Stream(this, input.Observe(capacity, maximumBufferedBytes));
    public IDisposable Subscribe(IObserver<SignalSample<TResult>> observer) => Observe().Subscribe(observer);

    private sealed class Stream(ObservableSignalProjection<TSource, TResult> projection,
        IObservable<SignalSample<TSource>> source) : IObservable<SignalSample<TResult>>
    {
        public IDisposable Subscribe(IObserver<SignalSample<TResult>> observer)
        {
            ArgumentNullException.ThrowIfNull(observer);
            var forwarding = new Forward(projection, observer);
            forwarding.Attach(source.Subscribe(forwarding));
            return forwarding;
        }
    }
    private sealed class Forward(ObservableSignalProjection<TSource, TResult> projection,
        IObserver<SignalSample<TResult>> observer) : IObserver<SignalSample<TSource>>, IDisposable
    {
        private IDisposable? _subscription;
        private int _ended;
        internal void Attach(IDisposable subscription)
        { _subscription = subscription; if (Volatile.Read(ref _ended) != 0) subscription.Dispose(); }
        public void OnNext(SignalSample<TSource> sample)
        {
            if (Volatile.Read(ref _ended) != 0) return;
            SignalSample<TResult> result;
            try { result = projection.Convert(sample); }
            catch (Exception error) { OnError(error); return; }
            observer.OnNext(result);
        }
        public void OnCompleted() { if (Interlocked.Exchange(ref _ended, 1) == 0) { try { observer.OnCompleted(); } finally { _subscription?.Dispose(); } } }
        public void OnError(Exception error) { if (Interlocked.Exchange(ref _ended, 1) == 0) { try { observer.OnError(error); } finally { _subscription?.Dispose(); } } }
        public void Dispose() { Interlocked.Exchange(ref _ended, 1); _subscription?.Dispose(); }
    }
}
