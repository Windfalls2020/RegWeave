namespace RegWeave.Core;

/// <summary>Evidence accompanying a source publication, distinct from quality and local publication version.</summary>
[Flags]
public enum SignalUpdateKind
{
    /// <summary>A normal observed value; no continuity claim is made without a source position.</summary>
    Value = 0,
    /// <summary>First current value of an acquisition.</summary>
    Initial = 1,
    /// <summary>A fresh complete value establishes current state after loss/recovery/schema change.</summary>
    Resynchronized = 2,
    /// <summary>Source updates were lost, including native queue overflow. A fresh resynchronization is required.</summary>
    DataLoss = 4,
    /// <summary>Historical/replayed data; cannot establish current control eligibility or refresh freshness.</summary>
    Replay = 8,
    /// <summary>Source type/layout/meaning changed. Revalidate the binding and explicitly resynchronize.</summary>
    SchemaChanged = 16,
    /// <summary>Provider verified that this item's previously observed value is still current; not a transport heartbeat.</summary>
    VerifiedUnchanged = 32,
    /// <summary>Local latest-state observation combined notifications. Does not describe producer loss or a complete history.</summary>
    Coalesced = 64
}
