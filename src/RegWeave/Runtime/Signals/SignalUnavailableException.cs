using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>An explicitly required signal value/operation is unavailable.
/// Expected offline polling should use snapshots or nonthrowing value access.</summary>
public sealed class SignalUnavailableException : InvalidOperationException
{
    /// <summary>Describes the observed condition without including payloads or credentials.</summary>
    public SignalUnavailableException(string signalId, SignalQuality quality,
        SignalObservationSource observationSource, TimeSpan? age = null, long? nativeStatusCode = null,
        string? reason = null)
        : base($"Signal '{signalId}' is unavailable for this operation: {quality}/{observationSource}. {reason}".TrimEnd())
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(signalId);
        SignalId = signalId; Quality = quality; ObservationSource = observationSource;
        Age = age; NativeStatusCode = nativeStatusCode;
    }
    /// <summary>Bound application identity.</summary>
    public string SignalId { get; }
    /// <summary>Observation or value-eligibility failure quality.</summary>
    public SignalQuality Quality { get; }
    /// <summary>Observation origin; distinct from Exception.Source.</summary>
    public SignalObservationSource ObservationSource { get; }
    /// <summary>Monotonic observation age at the failed read, when available.</summary>
    public TimeSpan? Age { get; }
    /// <summary>Provider diagnostic status, when available.</summary>
    public long? NativeStatusCode { get; }
}
