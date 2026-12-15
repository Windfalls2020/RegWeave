namespace RegWeave.Core;

/// <summary>A cached signal with publication notifications. Observation shares the signal's
/// acquisition and never opens another controller connection. Implementations support concurrent
/// subscribers and serialize each subscriber's callbacks outside cache publication locks.</summary>
public interface IObservableSignal<T> : ICachedSignal<T>
{
    /// <summary>Observe the current state and subsequent publications. A null capacity retains
    /// the latest pending state and permits coalescing. A capacity from 1 to 65536 requests ordered
    /// bounded delivery; overflow terminates that subscription with OnError. Requalify sample age
    /// before delivery. Dispose detaches the subscriber without stopping shared acquisition.</summary>
    IObservable<SignalSample<T>> Observe(int? capacity = null, long maximumBufferedBytes = 4_194_304);
}
