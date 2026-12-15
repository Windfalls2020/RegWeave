namespace RegWeave.Core;

/// <summary>Optional connection events from an adapter that owns recovery within one transport lifetime.</summary>
/// <remarks>Report Connecting/Reconnecting/Offline before replacing or losing session access; report Online
/// only after the new access is usable. Degraded retains access with independently qualified item status.
/// Events must be serialized by the adapter and raised outside its SDK/ownership locks. Reporting does not
/// transfer native cleanup ownership. An adapter without this capability must not silently replace its session.</remarks>
public interface INodeConnectionSource
{
    /// <summary>Connection access changed. This is not first-input or machine/process readiness.</summary>
    event Action<ConnectionState> ConnectionStateChanged;
}

/// <summary>Native services actually implemented by a node transport.</summary>
[Flags]
public enum NodeCapabilities
{
    /// <summary>No data services.</summary>
    None = 0,
    /// <summary>Typed batch reads.</summary>
    Read = 1,
    /// <summary>Typed batch writes with per-node outcomes.</summary>
    Write = 2,
    /// <summary>Native typed observation streams.</summary>
    Subscribe = 4
}

/// <summary>
/// Application-owned native node/symbol client. Identifiers must be immutable and normalized;
/// equal identifiers must identify the same physical node. No register address is required.
/// </summary>
/// <remarks>
/// Open is called once; DisposeAsync must release the session and be retryable after cleanup failure.
/// The runtime joins all requests and subscription enumerators before disposal. Requests must be truly
/// asynchronous and use finite protocol deadlines. Subscriptions can coexist with requests; serialize
/// SDK access internally if needed. Never retain borrowed request memory after operation completion.
/// Returned arrays and reference values transfer immutable/detached ownership to the caller.
/// All batches are homogeneous in CLR type; heterogeneous native services may be represented by an
/// explicitly typed application record. Batch completion never implies controller atomicity.
/// </remarks>
public interface INodeTransport<TNode> : IAsyncDisposable where TNode : notnull
{
    /// <summary>Supported native services, fixed for the lifetime of this transport.</summary>
    NodeCapabilities Capabilities { get; }
    /// <summary>Maximum nodes accepted in one native request. Must be positive.</summary>
    int MaxBatchSize { get; }
    /// <summary>Cached limits, read after OpenAsync and before accepting an Online/Degraded event.
    /// Update before reporting recovered access; never perform I/O in this getter. Read/write/group counts
    /// must be positive and no greater than MaxBatchSize for supported services. Unsupported service counts
    /// may be zero; the session exposes them as zero. The owner caps supported limits by its configuration.</summary>
    NodeOperationLimits Limits => new(
        (Capabilities & NodeCapabilities.Read) != 0 ? MaxBatchSize : 0,
        (Capabilities & NodeCapabilities.Write) != 0 ? MaxBatchSize : 0,
        (Capabilities & NodeCapabilities.Subscribe) != 0 ? MaxBatchSize : 0);
    /// <summary>Safe concurrent native requests, including optional operations. Defaults to serialization.</summary>
    int MaxConcurrentRequests => 1;
    /// <summary>Open the session. Cancellation must not free resources still used by an active SDK operation.</summary>
    ValueTask OpenAsync(CancellationToken cancellationToken);
    /// <summary>Return exactly one qualified result for each node, in order. Per-node failures are unavailable/bad samples, not healthy defaults.</summary>
    ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<TNode> nodes, CancellationToken cancellationToken)
        => ValueTask.FromException<SignalSample<T>[]>(new NotSupportedException("Native reads are not supported."));
    /// <summary>Return exactly one final outcome per node, in order. Report DeliveryUncertain whenever the physical effect cannot be established.</summary>
    ValueTask<NodeWriteResult[]> WriteAsync<T>(ReadOnlyMemory<TNode> nodes, ReadOnlyMemory<T> values, CancellationToken cancellationToken)
        => ValueTask.FromException<NodeWriteResult[]>(new NotSupportedException("Native writes are not supported."));
    /// <summary>Bound callback buffers, preserve source freshness/status and release subscription handles in enumerator disposal.</summary>
    IAsyncEnumerable<SignalSample<T>> ObserveAsync<T>(TNode node, CancellationToken cancellationToken)
        => throw new NotSupportedException("Native subscriptions are not supported.");
}
