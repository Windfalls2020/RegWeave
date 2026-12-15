namespace RegWeave.Core;

/// <summary>Output Delivery Mode contract for typed register definition, transfer or endpoint composition.</summary>
public enum OutputDeliveryMode
{
    /// <summary>Schedules changed held-state intent for transfer.</summary>
    OnChange,
    /// <summary>Schedules eligible held-state intent at its configured interval.</summary>
    Cyclic,
    /// <summary>Desired revisions execute only after an explicit commit.</summary>
    ExplicitCommit,
}
/// <summary>Output Recovery Policy contract for typed register definition, transfer or endpoint composition.</summary>
public enum OutputRecoveryPolicy
{
    /// <summary>Recovery requires an explicit new owner intent; no automatic replay.</summary>
    RequireRestage,
    /// <summary>Allows configured held-state replay after recovery; never use for non-idempotent commands.</summary>
    ReplayLatest,
}
/// <summary>Ownership policy shared by range-backed and native node outputs.</summary>
public enum OutputOwnership
{
    /// <summary>Exclusive value within the owning register, layout or provider contract.</summary>
    Exclusive,
    /// <summary>Shared value within the owning register, layout or provider contract.</summary>
    Shared,
}
/// <summary>Output Semantics contract for typed register definition, transfer or endpoint composition.</summary>
public enum OutputSemantics
{
    /// <summary>Held State value within the owning register, layout or provider contract.</summary>
    HeldState,
    /// <summary>Non Idempotent Command value within the owning register, layout or provider contract.</summary>
    NonIdempotentCommand,
}

/// <summary>Explicit scheduling/recovery. Commands require explicit commits without replay; shared ownership is unsupported.</summary>
public sealed record OutputDeliveryPolicy(OutputDeliveryMode Mode, TimeSpan Interval,
    OutputRecoveryPolicy Recovery, OutputOwnership Ownership, OutputSemantics Semantics)
{
    /// <summary>Change-driven held IO; reconnect requires the owner to restage its intent.</summary>
    public static OutputDeliveryPolicy HeldState { get; } = new(OutputDeliveryMode.OnChange, TimeSpan.FromMilliseconds(10),
        OutputRecoveryPolicy.RequireRestage, OutputOwnership.Exclusive, OutputSemantics.HeldState);

    /// <summary>One-shot command: explicit commit, exclusive ownership and new intent
    /// required after any rejected/uncertain attempt or recovery. Never automatically replayed.</summary>
    public static OutputDeliveryPolicy Command { get; } = new(OutputDeliveryMode.ExplicitCommit, TimeSpan.Zero,
        OutputRecoveryPolicy.RequireRestage, OutputOwnership.Exclusive, OutputSemantics.NonIdempotentCommand);

    internal void Validate(TimeProvider clock)
    {
        if (!Enum.IsDefined(Mode) || !Enum.IsDefined(Recovery) || !Enum.IsDefined(Ownership) || !Enum.IsDefined(Semantics))
            throw new ArgumentException("Invalid output policy enumeration.");
        if (Mode == OutputDeliveryMode.ExplicitCommit ? Interval != TimeSpan.Zero
            : Interval <= TimeSpan.Zero || Interval.TotalSeconds * clock.TimestampFrequency >= long.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(Interval));
        if (Ownership != OutputOwnership.Exclusive)
            throw new NotSupportedException("Shared output ownership requires a verified atomic provider or peer protocol.");
        if (Semantics == OutputSemantics.NonIdempotentCommand && Mode != OutputDeliveryMode.ExplicitCommit)
            throw new NotSupportedException("Non-idempotent commands require ExplicitCommit; they cannot use automatic held-state delivery.");
        if (Mode == OutputDeliveryMode.ExplicitCommit && Recovery != OutputRecoveryPolicy.RequireRestage)
            throw new NotSupportedException("Explicit commits require restaging; automatic replay is forbidden.");
    }
}

/// <summary>Stage Acceptance contract for typed register definition, transfer or endpoint composition.</summary>
public enum StageAcceptance
{
    /// <summary>Staged value within the owning register, layout or provider contract.</summary>
    Staged,
    /// <summary>Unchanged value within the owning register, layout or provider contract.</summary>
    Unchanged,
}
/// <summary>Acceptance contract for typed register definition, transfer or endpoint composition.</summary>
public readonly record struct SignalStageResult(Guid EndpointInstanceId, string SignalId, long Revision, StageAcceptance Acceptance);
/// <summary>Output Transfer Outcome contract for typed register definition, transfer or endpoint composition.</summary>
public enum OutputTransferOutcome
{
    /// <summary>Not Attempted value within the owning register, layout or provider contract.</summary>
    NotAttempted,
    /// <summary>The complete provider transfer succeeded; peer acknowledgement is separate.</summary>
    TransportSucceeded,
    /// <summary>Failed Before Write value within the owning register, layout or provider contract.</summary>
    FailedBeforeWrite,
    /// <summary>A transfer may have affected the device; reconcile before retrying a command.</summary>
    DeliveryUncertain,
    /// <summary>The dispatched request was rejected and the provider proved it applied no units.</summary>
    Rejected,
}
/// <summary>Desired intent revision or committed transaction revision in its owning domain.</summary>
/// <param name="Outcome">Completed At value within the owning register, layout or provider contract.</param>
/// <param name="SignalId">Signal Id in the declared register contract.</param>
/// <param name="Revision">Revision in the declared register contract.</param>
/// <param name="Result">Result in the declared register contract.</param>
/// <param name="EndpointInstanceId">Device Context Id in the declared register contract.</param>
/// <param name="CompletedAt">Completed At in the declared register contract.</param>
public readonly record struct SignalWriteResult(Guid EndpointInstanceId, string SignalId, long Revision,
    OutputTransferOutcome Outcome, IoResult Result, DateTimeOffset? CompletedAt);

/// <summary>Caller-wait result and independently awaitable final transport result; neither is peer acknowledgement.</summary>
public sealed class RegisterWriteReceipt
{
    internal RegisterWriteReceipt(RegisterCommitResult result, Task<RegisterCommitResult> completion)
    { Result = result; Completion = completion; }
    /// <summary>Transfer status with native diagnostic details; inspect finality and confirmed extent.</summary>
    public RegisterCommitResult Result { get; }
    /// <summary>Independently awaitable final transport result after caller timeout or cancellation.</summary>
    public Task<RegisterCommitResult> Completion { get; }
}
/// <summary>Output Delivery State contract for typed register definition, transfer or endpoint composition.</summary>
public enum OutputDeliveryState
{
    /// <summary>No qualified observation or desired state has been established.</summary>
    Uninitialized,
    /// <summary>Pending value within the owning register, layout or provider contract.</summary>
    Pending,
    /// <summary>Transferring value within the owning register, layout or provider contract.</summary>
    Transferring,
    /// <summary>Transferred value within the owning register, layout or provider contract.</summary>
    Transferred,
    /// <summary>The owner must explicitly restage before the output is eligible again.</summary>
    AwaitingRestage,
}

/// <summary>Local desired-state snapshot; transport success is not machine protocol acknowledgement.</summary>
public readonly struct DesiredSignalSample<T>
{
    /// <summary>Create a provider's detached desired-state snapshot after staging intent.
    /// Return default when no intent exists. Revision and transferred revision belong to this output.</summary>
    public static DesiredSignalSample<T> FromIntent(T value, long revision, long transferredRevision,
        bool hasPending, OutputDeliveryState state, DateTimeOffset? stagedAt, SignalWriteResult lastTransfer)
    {
        if (revision <= 0) throw new ArgumentOutOfRangeException(nameof(revision));
        if (transferredRevision < 0 || transferredRevision > revision) throw new ArgumentOutOfRangeException(nameof(transferredRevision));
        if (!Enum.IsDefined(state) || state == OutputDeliveryState.Uninitialized) throw new ArgumentOutOfRangeException(nameof(state));
        return new(value, true, revision, transferredRevision, hasPending, state, stagedAt, lastTransfer);
    }
    private readonly T _value;
    internal DesiredSignalSample(T value, bool hasValue, long revision, long transferredRevision,
        bool pending, OutputDeliveryState state, DateTimeOffset? stagedAt, SignalWriteResult lastTransfer)
    {
        _value = value; HasValue = hasValue; Revision = revision; TransferredRevision = transferredRevision;
        HasPending = pending; State = state; StagedAt = stagedAt; LastTransfer = lastTransfer;
    }
    /// <summary>Whether any value is available; this alone does not imply qualified quality.</summary>
    public bool HasValue { get; }
    /// <summary>Published value; an unavailable sample throws rather than fabricating a default.</summary>
    public T Value => HasValue ? _value : throw new InvalidOperationException("No desired value has been staged.");
    /// <summary>Desired intent revision or committed transaction revision in its owning domain.</summary>
    public long Revision { get; }
    /// <summary>Most recent desired revision confirmed transferred by the provider; not a peer ACK.</summary>
    public long TransferredRevision { get; }
    /// <summary>Has Pending value within the owning register, layout or provider contract.</summary>
    public bool HasPending { get; }
    /// <summary>State value within the owning register, layout or provider contract.</summary>
    public OutputDeliveryState State { get; }
    /// <summary>Staged At value within the owning register, layout or provider contract.</summary>
    public DateTimeOffset? StagedAt { get; }
    /// <summary>Last Transfer value within the owning register, layout or provider contract.</summary>
    public SignalWriteResult LastTransfer { get; }
}
