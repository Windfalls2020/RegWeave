namespace RegWeave.Core;

/// <summary>One explicit native read operation; complete data is separate from cached sampling.</summary>
public readonly struct RegisterDirectReadResult<T>
{
    private readonly T _value;
    internal RegisterDirectReadResult(Guid deviceContextId, Guid operationId, string signalId, IoResult result,
        int requestedUnits, int confirmedUnits, bool isFinal, T value, bool hasValue, SignalQuality quality,
        DateTimeOffset? completedAt)
    {
        EndpointInstanceId = deviceContextId; OperationId = operationId; SignalId = signalId; Result = result;
        RequestedUnits = requestedUnits; ConfirmedUnits = confirmedUnits; IsFinal = isFinal;
        _value = value; HasValue = hasValue; Quality = quality; CompletedAt = completedAt;
    }
    /// <summary>Unique endpoint lifetime identity; never compare revisions from unrelated devices.</summary>
    public Guid EndpointInstanceId { get; }
    /// <summary>Operation Id value within the owning register, layout or provider contract.</summary>
    public Guid OperationId { get; }
    /// <summary>Stable semantic identity of the bound signal.</summary>
    public string SignalId { get; }
    /// <summary>Transfer status with native diagnostic details; inspect finality and confirmed extent.</summary>
    public IoResult Result { get; }
    /// <summary>Requested Units value within the owning register, layout or provider contract.</summary>
    public int RequestedUnits { get; }
    /// <summary>Confirmed Units value within the owning register, layout or provider contract.</summary>
    public int ConfirmedUnits { get; }
    /// <summary>Is Final value within the owning register, layout or provider contract.</summary>
    public bool IsFinal { get; }
    /// <summary>Whether any value is available; this alone does not imply qualified quality.</summary>
    public bool HasValue { get; }
    /// <summary>Published value; an unavailable sample throws rather than fabricating a default.</summary>
    public T Value => HasValue ? _value : throw new InvalidOperationException("This direct read has no complete typed value.");
    /// <summary>Qualification of the observation, including uninitialized, stale and communication failures.</summary>
    public SignalQuality Quality { get; }
    /// <summary>Completed At value within the owning register, layout or provider contract.</summary>
    public DateTimeOffset? CompletedAt { get; }
}

/// <summary>Caller-wait result plus independently awaitable final native completion.</summary>
public sealed class RegisterDirectReadReceipt<T>
{
    internal RegisterDirectReadReceipt(RegisterDirectReadResult<T> result, Task<RegisterDirectReadResult<T>> completion)
    { Result = result; Completion = completion; }
    /// <summary>Transfer status with native diagnostic details; inspect finality and confirmed extent.</summary>
    public RegisterDirectReadResult<T> Result { get; }
    /// <summary>Independently awaitable final transport result after caller timeout or cancellation.</summary>
    public Task<RegisterDirectReadResult<T>> Completion { get; }
}
