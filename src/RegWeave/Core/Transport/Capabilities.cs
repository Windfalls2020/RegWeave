namespace RegWeave.Core;

/// <summary>Register Transport Capabilities contract for typed register definition, transfer or endpoint composition.</summary>
/// <param name="SupportsUnitRead">Supports Unit Read value within the owning register, layout or provider contract.</param>
/// <param name="SupportsUnitWrite">Supports Unit Write value within the owning register, layout or provider contract.</param>
/// <param name="SupportsBitRead">Supports Bit Read value within the owning register, layout or provider contract.</param>
/// <param name="SupportsBitWrite">Supports Bit Write value within the owning register, layout or provider contract.</param>
/// <param name="SupportsNativeMaskWrite">Supports Native Mask Write value within the owning register, layout or provider contract.</param>
/// <param name="RequiresSingleThreadNativeAccess">Provider metadata for native thread affinity. A provider that requires affinity
/// must keep all relevant native calls, including close and disposal, on its owner thread. The runtime does not marshal these calls.</param>
/// <param name="RecommendedMaxReadUnits">Recommended Max Read Units value within the owning register, layout or provider contract.</param>
/// <param name="RecommendedMaxWriteUnits">Recommended Max Write Units value within the owning register, layout or provider contract.</param>
/// <param name="AutomaticRecoveryAfterFailures">Automatic Recovery After Failures value within the owning register, layout or provider contract.</param>
public sealed record RegisterTransportCapabilities(
    bool SupportsUnitRead = true,
    bool SupportsUnitWrite = true,
    bool SupportsBitRead = false,
    bool SupportsBitWrite = false,
    bool SupportsNativeMaskWrite = false,
    bool RequiresSingleThreadNativeAccess = false,
    int RecommendedMaxReadUnits = 125,
    int RecommendedMaxWriteUnits = 123,
    // Number of failures before automatic recovery; zero disables recovery.
    int AutomaticRecoveryAfterFailures = 0)
{
    /// <summary>Whether a successful Open verifies the remote peer. Set false for a local resource open.</summary>
    public bool OpenVerifiesPeer { get; init; } = true;

    /// <summary>Whether a successful Probe verifies the remote peer. Set false for a local-only check.</summary>
    public bool ProbeVerifiesPeer { get; init; } = true;
}

/// <summary>Connection State contract for typed register definition, transfer or endpoint composition.</summary>
public enum ConnectionState
{
    /// <summary>Stopped value within the owning register, layout or provider contract.</summary>
    Stopped,
    /// <summary>Starting value within the owning register, layout or provider contract.</summary>
    Starting,
    /// <summary>Connecting value within the owning register, layout or provider contract.</summary>
    Connecting,
    /// <summary>Online value within the owning register, layout or provider contract.</summary>
    Online,
    /// <summary>Degraded value within the owning register, layout or provider contract.</summary>
    Degraded,
    /// <summary>Offline value within the owning register, layout or provider contract.</summary>
    Offline,
    /// <summary>Reconnecting value within the owning register, layout or provider contract.</summary>
    Reconnecting,
    /// <summary>Stopping value within the owning register, layout or provider contract.</summary>
    Stopping,
    /// <summary>Disposed value within the owning register, layout or provider contract.</summary>
    Disposed
}

/// <summary>Connection Health Snapshot contract for typed register definition, transfer or endpoint composition.</summary>
/// <param name="State">State value within the owning register, layout or provider contract.</param>
/// <param name="LastSuccess">Last Success value within the owning register, layout or provider contract.</param>
/// <param name="LastFailure">Last Failure value within the owning register, layout or provider contract.</param>
/// <param name="ConsecutiveFailures">Consecutive Failures value within the owning register, layout or provider contract.</param>
/// <param name="RetryCount">Retry Count value within the owning register, layout or provider contract.</param>
/// <param name="NativeErrorCode">Native Error Code value within the owning register, layout or provider contract.</param>
/// <param name="LastErrorClass">Last Error Class value within the owning register, layout or provider contract.</param>
/// <param name="LastError">Last Error value within the owning register, layout or provider contract.</param>
/// <param name="NextRetryAt">Next Retry At value within the owning register, layout or provider contract.</param>
public sealed record ConnectionHealthSnapshot(
    ConnectionState State,
    DateTimeOffset? LastSuccess,
    DateTimeOffset? LastFailure,
    int ConsecutiveFailures,
    int RetryCount,
    long? NativeErrorCode,
    ErrorClass LastErrorClass,
    string? LastError,
    DateTimeOffset? NextRetryAt)
{
    /// <summary>Whether the current connection has completed a peer-verifying operation.</summary>
    public bool IsPeerVerified { get; init; }
}
