using System.Diagnostics.CodeAnalysis;
using RegWeave.Runtime;

namespace RegWeave.Core;

/// <summary>Cached value access and composition shared by range and native signals.
/// These operations add no controller acquisition, connection or command delivery.</summary>
public static partial class SignalExtensions
{
    /// <summary>Reads the current local snapshot, including unavailable or retained
    /// diagnostic values. Quality and age describe this read, not a future use.</summary>
    public static SignalSample<T> ReadSnapshot<T>(this ICachedSignal<T> signal)
    {
        ArgumentNullException.ThrowIfNull(signal);
        signal.TryRead(out var sample);
        return sample;
    }

    /// <summary>Returns a Good, coherent readback value. False leaves value unusable;
    /// inspect ReadSnapshot for diagnostic data. Supports nullable/reference payloads.
    /// Does not establish process safety or replace guarded task/output admission.</summary>
    public static bool TryGetValue<T>(this ICachedSignal<T> signal, [MaybeNullWhen(false)] out T value)
    {
        var sample = signal.ReadSnapshot();
        value = sample.IsReadable ? sample.Value : default!;
        return sample.IsReadable;
    }

    /// <summary>Nullable scalar convenience for presentation. Missing required
    /// bindings are argument errors; use ?. for an explicitly optional signal.</summary>
    public static T? GetValueOrNull<T>(this ICachedSignal<T> signal) where T : struct
        => signal.TryGetValue(out var value) ? value : null;

    /// <summary>Requires a Good, coherent readback or throws SignalUnavailableException.
    /// Use at an intentional exceptional boundary, not routine UI/offline polling.</summary>
    public static T GetValueOrThrow<T>(this ICachedSignal<T> signal)
    {
        var sample = signal.ReadSnapshot();
        if (!sample.IsReadable)
            throw new SignalUnavailableException(signal.SignalId, sample.ReadabilityQuality,
                sample.Source, sample.Age, sample.NativeStatusCode,
                sample.IsGood ? "A coherent readback publication is required." : null);
        return sample.Value;
    }

    /// <summary>Composes a cached view once. Selectors must be pure, thread-safe,
    /// bounded and return detached/read-only results. Concurrent cold readers may
    /// compute the same publication; no user conversion runs under a shared lock.</summary>
    public static ICachedSignal<TResult> Map<TSource, TResult>(this ICachedSignal<TSource> signal,
        Func<TSource, TResult> selector, int maximumValueBytes = 1_048_576)
    {
        ArgumentNullException.ThrowIfNull(signal); ArgumentNullException.ThrowIfNull(selector);
        return signal is IObservableSignal<TSource> observable
            ? new ObservableSignalProjection<TSource, TResult>(observable, selector, maximumValueBytes: maximumValueBytes)
            : new SignalProjection<TSource, TResult>(signal, selector, maximumValueBytes: maximumValueBytes);
    }

    /// <summary>Composes a cached view retaining the source's observable capability.
    /// Observation consumes the same acquisition; Map is distinct from Rx Select.</summary>
    public static IObservableSignal<TResult> Map<TSource, TResult>(this IObservableSignal<TSource> signal,
        Func<TSource, TResult> selector, int maximumValueBytes = 1_048_576)
    {
        ArgumentNullException.ThrowIfNull(signal); ArgumentNullException.ThrowIfNull(selector);
        return new ObservableSignalProjection<TSource, TResult>(signal, selector, maximumValueBytes: maximumValueBytes);
    }

    /// <summary>Observes latest state with coalescing, without acquiring hardware.
    /// The required capability is explicit in the receiver type.</summary>
    public static IObservable<SignalSample<T>> Observe<T>(this IObservableSignal<T> signal, long maximumBufferedBytes = 4_194_304)
    { ArgumentNullException.ThrowIfNull(signal); return signal.Observe(null, maximumBufferedBytes); }

    /// <summary>Observes ordered committed publications with bounded capacity
    /// (1..65536). Overflow terminates this observer; unsampled pulses cannot be recovered.</summary>
    public static IObservable<SignalSample<T>> ObserveUpdates<T>(this IObservableSignal<T> signal, int capacity, long maximumBufferedBytes = 4_194_304)
    {
        ArgumentNullException.ThrowIfNull(signal);
        if (capacity is <= 0 or > 65536) throw new ArgumentOutOfRangeException(nameof(capacity));
        return signal.Observe(capacity, maximumBufferedBytes);
    }

    /// <summary>Reads local Boolean intent, false before any request. This is not
    /// physical feedback, transport success or peer acknowledgement.</summary>
    public static bool IsRequested(this IOutputSignal<bool> output)
    { ArgumentNullException.ThrowIfNull(output); return output.TryReadDesired(out var desired) && desired.Value; }
}
