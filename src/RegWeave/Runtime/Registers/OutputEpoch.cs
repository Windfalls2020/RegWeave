namespace RegWeave.Runtime;

/// <summary>Immutable eligibility fence for ordered output steps; not a peer transaction or acknowledgement.</summary>
public readonly struct OutputEpoch
{
    internal OutputEpoch(Guid deviceContextId, long value) { EndpointInstanceId = deviceContextId; Value = value; }
    /// <summary>Unique endpoint lifetime identity; never compare revisions from unrelated devices.</summary>
    public Guid EndpointInstanceId { get; }
    /// <summary>Published value; an unavailable sample throws rather than fabricating a default.</summary>
    public long Value { get; }
}
