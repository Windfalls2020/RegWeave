namespace RegWeave.Core;

/// <summary>Optional shared, heterogeneous acquisition implemented by a native transport.
/// The endpoint partitions inputs by sampling interval and current service limits.</summary>
public interface INodeSubscriptionTransport<TNode> where TNode : notnull
{
    /// <summary>Create one owned subscription, outside SDK/endpoint locks. Zero requests the provider default interval.
    /// Creation and Add only compose bindings; RunAsync performs native registration/acquisition.</summary>
    INodeSubscription<TNode> CreateSubscription(TimeSpan samplingInterval);
}

/// <summary>One shared native acquisition lifetime with strongly typed callbacks. No callback owns the connection.</summary>
/// <remarks>RunAsync must remain active until cancellation/failure, and use bounded native buffers and finite SDK deadlines.
/// Publish detached immutable values with source age/status; an endpoint keepalive is not process-data freshness.
/// DisposeAsync joins registration cleanup even when RunAsync failed/canceled. Report cleanup failures through
/// DisposeAsync. Once a connection generation is superseded, the runtime discards failures from its acquisition run.
/// Do not retain callbacks after cleanup.
/// Per-item failures are bad/unavailable samples; a failed group must fail RunAsync. No atomic sampling is implied.</remarks>
public interface INodeSubscription<TNode> : IAsyncDisposable where TNode : notnull
{
    /// <summary>Enroll a typed item once, before RunAsync. Preserve this association even if the native service reorders results.</summary>
    void Add<T>(TNode node, Action<SignalSample<T>> publish);
    /// <summary>Acquire all enrolled items. Callbacks may be concurrent; cancellation does not release native ownership.</summary>
    /// <param name="reportSamplingInterval">Report a positive server-revised sampling interval after registration or revision.
    /// Omit reports when the protocol cannot establish it; do not substitute a keepalive or UI interval.</param>
    /// <param name="cancellationToken">Cancellation request; ownership ends only after RunAsync and DisposeAsync finish.</param>
    Task RunAsync(Action<TimeSpan> reportSamplingInterval, CancellationToken cancellationToken);
}
