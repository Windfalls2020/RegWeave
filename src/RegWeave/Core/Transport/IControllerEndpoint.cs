namespace RegWeave.Core;

/// <summary>Common lifetime of a range or native-node endpoint. Readiness describes
/// endpoint access, not the quality of every signal or controller-process readiness.</summary>
public interface IControllerEndpoint : IAsyncDisposable
{
    /// <summary>Unique endpoint lifetime shared by its signals and receipts.</summary>
    Guid EndpointInstanceId { get; }
    /// <summary>Current connection/lifetime state, without performing I/O.</summary>
    ConnectionState State { get; }
    /// <summary>Admit startup without waiting for a native connection.</summary>
    Task StartAsync(CancellationToken cancellationToken = default);
    /// <summary>Await endpoint access after startup. Cancellation ends only this
    /// caller's wait. Signal quality and process readiness must be checked separately.</summary>
    Task WaitForReadyAsync(CancellationToken cancellationToken = default);
    /// <summary>Close admission and await actual cleanup. A canceled wait never
    /// revokes native ownership. Providers retain their documented deadline policy.</summary>
    Task StopAsync(CancellationToken cancellationToken = default);
}
