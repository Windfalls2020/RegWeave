namespace RegWeave.Core;

/// <summary>Final outcome for one native node. Transport success is not machine acknowledgement.</summary>
/// <param name="Outcome">Definite transport success, definite non-delivery, or uncertain delivery.</param>
/// <param name="Result">Protocol status and diagnostics; UnitsTransferred is adapter-defined.</param>
public readonly record struct NodeWriteResult(OutputTransferOutcome Outcome, IoResult Result);

/// <summary>A submitted native write, including independently awaitable final results after a caller stops waiting.</summary>
public sealed class NodeWriteReceipt<TNode> where TNode : notnull
{
    private int _dispatchStarted;
    internal NodeWriteReceipt(Guid context, TNode[] nodes, long sessionGeneration)
    { EndpointInstanceId = context; OperationId = Guid.NewGuid(); Nodes = Array.AsReadOnly(nodes); SessionGeneration = sessionGeneration; }
    /// <summary>Access generation captured at admission. A replacement connection cannot authorize this submission.</summary>
    public long SessionGeneration { get; }
    /// <summary>Owning session lifetime.</summary>
    public Guid EndpointInstanceId { get; }
    /// <summary>Unique submission identity; not a controller acknowledgement or deduplication token.</summary>
    public Guid OperationId { get; }
    /// <summary>Immutable ordered node snapshot corresponding to Completion results.</summary>
    public IReadOnlyList<TNode> Nodes { get; }
    /// <summary>True once provider dispatch was admitted; a canceled caller wait then cannot prove non-delivery.</summary>
    public bool DispatchStarted => Volatile.Read(ref _dispatchStarted) != 0;
    /// <summary>Final ordered per-node results. Retains the operation after caller wait cancellation. The session never automatically retries it.</summary>
    public Task<IReadOnlyList<NodeWriteResult>> Completion { get; internal set; } = null!;
    internal void MarkDispatched() => Volatile.Write(ref _dispatchStarted, 1);
}
