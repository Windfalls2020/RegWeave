namespace RegWeave.Core;

/// <summary>Optional typed operations on the same transport owned by a native node session.</summary>
/// <remarks>A call owns its physical exchange until the returned task completes. Respect cancellation
/// and use finite wire deadlines. Correlate replies in the adapter and transfer detached reply ownership.
/// Report uncertainty if the peer may have received the request but its outcome cannot be established.</remarks>
public interface INodeOperationTransport<TNode> where TNode : notnull
{
    /// <summary>Send one operation and return its correlated reply or a final exchange failure.</summary>
    /// <param name="operation">Immutable, normalized operation identifier.</param>
    /// <param name="request">Detached typed request with ownership retained by the caller until completion.</param>
    /// <param name="operationId">Local submission identity for tracing. Protocol correlation and deduplication are adapter concerns.</param>
    /// <param name="maximumReplyBytes">Retained reply budget. Bound wire bytes and decoded storage before allocating a reply.</param>
    /// <param name="cancellationToken">Session stop or response deadline. Complete the task after actual exchange ownership ends.</param>
    ValueTask<NodeOperationResult<TReply>> InvokeAsync<TRequest, TReply>(TNode operation, TRequest request,
        Guid operationId, int maximumReplyBytes, CancellationToken cancellationToken);
}

/// <summary>Evidence established by a single operation exchange.</summary>
public enum NodeOperationOutcome
{
    /// <summary>The operation did not reach the peer.</summary>
    NotDispatched,
    /// <summary>The correlated reply explicitly rejected the request.</summary>
    Rejected,
    /// <summary>The peer accepted work whose business outcome is still pending.</summary>
    Accepted,
    /// <summary>The correlated reply establishes completion under the operation's protocol contract.</summary>
    Completed,
    /// <summary>The request may have had an effect and a definitive reply was unavailable.</summary>
    DeliveryUncertain
}

/// <summary>Outcome, protocol diagnostics and optional typed reply from one operation exchange.</summary>
/// <param name="Outcome">Evidence about dispatch and the peer's response.</param>
/// <param name="Result">Successful for Accepted or Completed. Failures preserve available protocol diagnostics.</param>
/// <param name="Reply">Detached reply for an accepted or completed operation.</param>
public readonly record struct NodeOperationResult<TReply>(NodeOperationOutcome Outcome, IoResult Result, TReply? Reply = default)
{
    /// <summary>Whether the peer supplied a reply for accepted or completed work. The reply type may admit null.</summary>
    public bool HasReply => Outcome is NodeOperationOutcome.Accepted or NodeOperationOutcome.Completed;
}

/// <summary>Tracks one operation exchange, including its outcome after a caller stops waiting.</summary>
public sealed class NodeOperationReceipt<TReply>
{
    private int _dispatchStarted;

    internal NodeOperationReceipt(Guid endpointInstanceId, long generation)
    {
        EndpointInstanceId = endpointInstanceId;
        SessionGeneration = generation;
    }

    /// <summary>Unique submission identity within the originating endpoint lifetime.</summary>
    public Guid OperationId { get; } = Guid.NewGuid();
    /// <summary>Owning session lifetime.</summary>
    public Guid EndpointInstanceId { get; }
    /// <summary>Access generation captured at admission. A late reply still describes this generation.</summary>
    public long SessionGeneration { get; }
    /// <summary>Whether the session admitted entry to the provider. Inspect Completion for delivery evidence.</summary>
    public bool DispatchStarted => Volatile.Read(ref _dispatchStarted) != 0;
    /// <summary>Final exchange outcome. Accepted work may have a separate application-level completion query.</summary>
    public Task<NodeOperationResult<TReply>> Completion { get; internal set; } = null!;

    internal void MarkDispatched() => Volatile.Write(ref _dispatchStarted, 1);
}
