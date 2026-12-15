namespace RegWeave.Core;

/// <summary>Register Commit Outcome contract for typed register definition, transfer or endpoint composition.</summary>
public enum RegisterCommitOutcome
{
    /// <summary>Not Attempted value within the owning register, layout or provider contract.</summary>
    NotAttempted,
    /// <summary>The complete provider transfer succeeded; peer acknowledgement is separate.</summary>
    TransportSucceeded,
    /// <summary>Partial value within the owning register, layout or provider contract.</summary>
    Partial,
    /// <summary>A transfer may have affected the device; reconcile before retrying a command.</summary>
    DeliveryUncertain,
    /// <summary>The provider rejected the request and proved that no units in this commit were applied.</summary>
    Rejected,
}

/// <summary>Verified prefix only; success does not imply peer acknowledgement or an atomic block update.</summary>
public readonly record struct RegisterCommitResult(Guid EndpointInstanceId, string SignalId, long Revision,
    RegisterRange Range, RegisterCommitOutcome Outcome, int ConfirmedUnits, IoResult Result,
    bool IsFinal, DateTimeOffset? CompletedAt);

/// <summary>Most recent desired revision confirmed transferred by the provider; not a peer ACK.</summary>
/// <param name="HasPending">Last Transfer value within the owning register, layout or provider contract.</param>
/// <param name="TransferredRevision">Transferred Revision in the declared register contract.</param>
/// <param name="Revision">Revision in the declared register contract.</param>
/// <param name="LastTransfer">Last Transfer in the declared register contract.</param>
/// <param name="HasValue">Has Value in the declared register contract.</param>
/// <param name="CommitInProgress">Commit In Progress in the declared register contract.</param>
public readonly record struct RegisterBlockDesired(bool HasValue, long Revision, long TransferredRevision,
    bool HasPending, bool CommitInProgress, RegisterCommitResult LastTransfer);
