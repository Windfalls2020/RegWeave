namespace RegWeave.Core;

/// <summary>Extent of a failed request. Endpoint is the conservative default.
/// Address may be asserted only when connection/framing remains usable and the
/// failure is isolated to the requested address, station or slave.</summary>
public enum IoFailureScope
{
    /// <summary>Connection/session validity may be affected; retain recovery fences.</summary>
    Endpoint,
    /// <summary>Only the requested process-data range is affected.</summary>
    Address
}

/// <summary>Io Status contract for typed register definition, transfer or endpoint composition.</summary>
public enum IoStatus
{
    /// <summary>Success value within the owning register, layout or provider contract.</summary>
    Success,
    /// <summary>Offline value within the owning register, layout or provider contract.</summary>
    Offline,
    /// <summary>Timeout value within the owning register, layout or provider contract.</summary>
    Timeout,
    /// <summary>Cancelled value within the owning register, layout or provider contract.</summary>
    Cancelled,
    /// <summary>Invalid Address value within the owning register, layout or provider contract.</summary>
    InvalidAddress,
    /// <summary>Access Denied value within the owning register, layout or provider contract.</summary>
    AccessDenied,
    /// <summary>Unsupported value within the owning register, layout or provider contract.</summary>
    Unsupported,
    /// <summary>Admission was rejected before dispatch because a bounded resource is occupied.</summary>
    Busy,
    /// <summary>Protocol Error value within the owning register, layout or provider contract.</summary>
    ProtocolError,
    /// <summary>Native Error value within the owning register, layout or provider contract.</summary>
    NativeError,
    /// <summary>Configuration Error value within the owning register, layout or provider contract.</summary>
    ConfigurationError,
    /// <summary>Failed value within the owning register, layout or provider contract.</summary>
    Failed
}

/// <summary>Error Class contract for typed register definition, transfer or endpoint composition.</summary>
public enum ErrorClass
{
    /// <summary>None value within the owning register, layout or provider contract.</summary>
    None,
    /// <summary>Transport Unavailable value within the owning register, layout or provider contract.</summary>
    TransportUnavailable,
    /// <summary>Timeout value within the owning register, layout or provider contract.</summary>
    Timeout,
    /// <summary>Protocol value within the owning register, layout or provider contract.</summary>
    Protocol,
    /// <summary>Invalid Configuration value within the owning register, layout or provider contract.</summary>
    InvalidConfiguration,
    /// <summary>Invalid Address value within the owning register, layout or provider contract.</summary>
    InvalidAddress,
    /// <summary>Native Environment value within the owning register, layout or provider contract.</summary>
    NativeEnvironment,
    /// <summary>Cancelled value within the owning register, layout or provider contract.</summary>
    Cancelled,
    /// <summary>Unknown value within the owning register, layout or provider contract.</summary>
    Unknown
}

/// <summary>Io Result contract for typed register definition, transfer or endpoint composition.</summary>
/// <param name="Status">Status value within the owning register, layout or provider contract.</param>
/// <param name="NativeCode">Native Code value within the owning register, layout or provider contract.</param>
/// <param name="UnitsTransferred">Units Transferred value within the owning register, layout or provider contract.</param>
/// <param name="ErrorClass">Error Class value within the owning register, layout or provider contract.</param>
/// <param name="Message">Message value within the owning register, layout or provider contract.</param>
public readonly record struct IoResult(
    IoStatus Status,
    long NativeCode = 0,
    int UnitsTransferred = 0,
    ErrorClass ErrorClass = ErrorClass.None,
    string? Message = null)
{
    /// <summary>Provider-declared failure extent; ignored on success. Unknown
    /// driver failures must remain Endpoint. This never proves write non-delivery.</summary>
    public IoFailureScope FailureScope { get; init; }
    /// <summary>Provider evidence that a failed write request applied no units. Leave false for ambiguous
    /// native errors, missing replies, partial writes and failures that may have changed a local device image.</summary>
    public bool WriteNotApplied { get; init; }
    /// <summary>Optional provider retry hint for connection acquisition only. Runtime caps it by configured recovery limits;
    /// it never authorizes retrying a write or overriding permanent-failure classification.</summary>
    public TimeSpan? RetryAfter { get; init; }
    /// <summary>Is Success value within the owning register, layout or provider contract.</summary>
    public bool IsSuccess => Status == IoStatus.Success;

    /// <summary>Ok operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static IoResult Ok(int units = 0) => new(IoStatus.Success, 0, units);
    /// <summary>Offline operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static IoResult Offline(string? message = null) => new(IoStatus.Offline, 0, 0, ErrorClass.TransportUnavailable, message);
    /// <summary>Timeout operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static IoResult Timeout(string? message = null) => new(IoStatus.Timeout, 0, 0, ErrorClass.Timeout, message);
    /// <summary>Cancelled operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static IoResult Cancelled(string? message = null) => new(IoStatus.Cancelled, 0, 0, ErrorClass.Cancelled, message);
    /// <summary>Invalid operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static IoResult Invalid(string? message = null) => new(IoStatus.InvalidAddress, 0, 0, ErrorClass.InvalidAddress, message) { FailureScope = IoFailureScope.Address };
    /// <summary>Unsupported operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static IoResult Unsupported(string? message = null) => new(IoStatus.Unsupported, 0, 0, ErrorClass.InvalidConfiguration, message) { FailureScope = IoFailureScope.Address };
    /// <summary>Protocol Error operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static IoResult ProtocolError(long code = 0, string? message = null) => new(IoStatus.ProtocolError, code, 0, ErrorClass.Protocol, message);
    /// <summary>Native operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static IoResult Native(long code, string? message = null) => new(IoStatus.NativeError, code, 0, ErrorClass.Unknown, message);
    /// <summary>Failed operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static IoResult Failed(string? message = null) => new(IoStatus.Failed, 0, 0, ErrorClass.Unknown, message);
}
