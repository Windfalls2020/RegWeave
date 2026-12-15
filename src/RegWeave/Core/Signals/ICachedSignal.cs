namespace RegWeave.Core;

/// <summary>Provider-independent observed signal. Reads inspect local published state only:
/// no transport I/O, address parsing, desired-state fallback, or per-read task allocation.
/// Inspect HasValue, quality/source and publication consistency before using a value for control.
/// Versions belong to the provider publication domain; never compare unrelated areas/nodes/endpoints.
/// Within a signal lifetime, changed values require a new increasing publication version, including after reconnect.
/// Published reference values must be detached and immutable/read-only for consumers. Implementations must support concurrent reads.
/// EndpointInstanceId identifies bound lifetime, not permission to start another owner.</summary>
public interface ICachedSignal<T>
{
    /// <summary>Stable semantic identity of the bound signal.</summary>
    string SignalId { get; }
    /// <summary>Unique endpoint lifetime identity; never compare revisions from unrelated devices.</summary>
    Guid EndpointInstanceId { get; }
    /// <summary>Optional stable acquisition lifetime for guarded decisions. Providers without
    /// generation tracking support ordinary cached capture. Projections forward this capability.</summary>
    ISignalGeneration? Acquisition => null;
    /// <summary>Returns HasValue; absence/communication failure is represented by the sample.
    /// Stopped/disposed acquisition reports unavailable quality on existing cache
    /// handles. Invalid configuration or a broken provider contract may throw.</summary>
    bool TryRead(out SignalSample<T> sample);
}
