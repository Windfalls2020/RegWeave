namespace RegWeave.Runtime;

/// <summary>Immutable native admission limits. Byte limits account owned payload storage;
/// fixed framework overhead is additionally bounded by request/item counts. No limit blocks a control cycle.</summary>
public sealed record NodeSessionOptions
{
    /// <summary>Queued/executing explicit native requests, including optional operations.</summary>
    public int MaximumOutstandingRequests { get; init; } = 64;
    /// <summary>Configured service batch ceiling, capped by provider limits.</summary>
    public int MaximumBatchSize { get; init; } = 256;
    /// <summary>Simultaneous explicit and polled native requests, capped by provider limits.</summary>
    public int MaximumConcurrentRequests { get; init; } = 1;
    /// <summary>Native input/stream items; independent of request admission.</summary>
    public int MaximumSubscriptionItems { get; init; } = 4096;
    /// <summary>Maximum size of one payload. Narrow variable-size read/input bounds at binding/submission when possible.</summary>
    public int MaximumValueBytes { get; init; } = 1_048_576;
    /// <summary>Payload/array storage reserved by queued/executing requests and polled reads. Returned caller-owned results are not retained here.</summary>
    public long MaximumOutstandingBytes { get; init; } = 67_108_864;
    /// <summary>Aggregate declared payload bounds for composed input caches. Reservation lasts until cache disposal.</summary>
    public long MaximumCachedInputBytes { get; init; } = 67_108_864;
    /// <summary>Aggregate staged output payloads, including a new snapshot being prepared before replacing old intent.</summary>
    public long MaximumStagedOutputBytes { get; init; } = 16_777_216;
    /// <summary>Optional stable .NET Meter label (at most 128 characters). Never use credentials, signal IDs or request IDs.</summary>
    public string? MetricsEndpointName { get; init; }
    /// <summary>Monotonic clock for native recovery diagnostics.</summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    internal void Validate()
    {
        ArgumentNullException.ThrowIfNull(TimeProvider);
        if (TimeProvider.TimestampFrequency <= 0 || MaximumOutstandingRequests <= 0 || MaximumBatchSize <= 0
            || MaximumConcurrentRequests <= 0 || MaximumSubscriptionItems <= 0 || MaximumValueBytes <= 0
            || MaximumOutstandingBytes <= 0 || MaximumCachedInputBytes <= 0 || MaximumStagedOutputBytes <= 0)
            throw new ArgumentOutOfRangeException(nameof(NodeSessionOptions), "Native counts, byte limits and clock frequency must be positive.");
        if (MetricsEndpointName is not null && (string.IsNullOrWhiteSpace(MetricsEndpointName) || MetricsEndpointName.Length > 128))
            throw new ArgumentException("Use a stable nonempty metrics label of at most 128 characters.", nameof(MetricsEndpointName));
    }
}
