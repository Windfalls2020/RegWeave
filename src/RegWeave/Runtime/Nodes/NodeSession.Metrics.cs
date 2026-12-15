using System.Diagnostics.Metrics;
using RegWeave.Core;

namespace RegWeave.Runtime;

public sealed partial class NodeSession<TNode>
{
    private Meter? _metrics;
    private long _operationCancellationCallbackFailures;
    private long _rejectedRequests, _recoveries, _recoveryAt, _maximumRecoveryTicks;

    /// <summary>Reserved storage for queued/executing native request payloads/results; caller-owned completed results are excluded.</summary>
    public long OutstandingPayloadBytes => _requestBytes.Used;
    /// <summary>Aggregate declared payload envelopes reserved by composed native inputs.</summary>
    public long CachedInputPayloadBytes => _inputBytes.Used;
    /// <summary>Retained output intent and snapshots being prepared.</summary>
    public long StagedOutputPayloadBytes => _outputBytes.Used;
    /// <summary>Peak native request payload reservation, not total process heap.</summary>
    public long PeakOutstandingPayloadBytes => _requestBytes.Peak;
    /// <summary>Request count/byte saturation rejections.</summary>
    public long RejectedRequestCount => Interlocked.Read(ref _rejectedRequests) + _requestBytes.Rejected;
    /// <summary>Connection-generation invalidations, independent of tag changes.</summary>
    public long RecoveryCount => Interlocked.Read(ref _recoveries);
    /// <summary>Longest completed access recovery, not time until process readiness.</summary>
    public TimeSpan MaximumRecoveryDuration => TimeSpan.FromTicks(Interlocked.Read(ref _maximumRecoveryTicks));

    private int ResolvePayloadBound<T>(int? requested)
    {
        int maximum = EffectiveLimits.ValueBytes;
        int bound = requested ?? maximum;
        if (bound <= 0 || bound > maximum) throw new ArgumentOutOfRangeException(nameof(requested), "Payload bound exceeds the current value limit.");
        return PayloadSize<T>.Bound(bound);
    }

    private long ReserveRequestBytes(long bytes)
    {
        if (!_requestBytes.TryReserve(bytes)) throw new InvalidOperationException("Native request payload budget reached; nothing was dispatched.");
        return bytes;
    }

    private void InitializeMetrics()
    {
        if (_options.MetricsEndpointName is not { } name) return;
        _metrics = new Meter("RegWeave.NodeSession");
        var tag = new KeyValuePair<string, object?>("controller", name);
        _metrics.CreateObservableGauge("regweave.native.requests", () => new Measurement<int>(OutstandingRequestCount, tag));
        _metrics.CreateObservableGauge("regweave.native.items", () => new Measurement<int>(ActiveSubscriptionCount, tag));
        _metrics.CreateObservableGauge("regweave.native.groups", () => new Measurement<int>(ActiveAcquisitionGroupCount, tag));
        _metrics.CreateObservableGauge("regweave.native.request_bytes", () => new Measurement<long>(OutstandingPayloadBytes, tag), "By");
        _metrics.CreateObservableGauge("regweave.native.input_bytes", () => new Measurement<long>(CachedInputPayloadBytes, tag), "By");
        _metrics.CreateObservableGauge("regweave.native.output_bytes", () => new Measurement<long>(StagedOutputPayloadBytes, tag), "By");
        _metrics.CreateObservableGauge("regweave.native.request_bytes.peak", () => new Measurement<long>(PeakOutstandingPayloadBytes, tag), "By");
        _metrics.CreateObservableCounter("regweave.native.requests.rejected", () => new Measurement<long>(RejectedRequestCount, tag));
        _metrics.CreateObservableCounter("regweave.native.recoveries", () => new Measurement<long>(RecoveryCount, tag));
        _metrics.CreateObservableCounter("regweave.native.operations.cancellation_callback_failures",
            () => new Measurement<long>(Interlocked.Read(ref _operationCancellationCallbackFailures), tag));
        _metrics.CreateObservableGauge("regweave.native.recovery_duration.max", () => new Measurement<double>(MaximumRecoveryDuration.TotalSeconds, tag), "s");
        _metrics.CreateObservableGauge("regweave.native.limit.read", () => new Measurement<int>(EffectiveLimits.ReadNodes, tag));
        _metrics.CreateObservableGauge("regweave.native.limit.write", () => new Measurement<int>(EffectiveLimits.WriteNodes, tag));
        _metrics.CreateObservableGauge("regweave.native.limit.subscription", () => new Measurement<int>(EffectiveLimits.SubscriptionItems, tag));
        _metrics.CreateObservableGauge("regweave.native.limit.value_bytes", () => new Measurement<int>(EffectiveLimits.ValueBytes, tag), "By");
        _metrics.CreateObservableGauge("regweave.native.generation", () => new Measurement<long>(Interlocked.Read(ref _generation), tag));
        _metrics.CreateObservableGauge("regweave.native.input_age.max", () => new Measurement<double>(ReadMaximumInputAgeSeconds(), tag), "s");
    }

    private double ReadMaximumInputAgeSeconds()
    {
        double age = 0;
        foreach (var input in Volatile.Read(ref _inputSnapshot))
            if (input.ReadAge() is { } current) age = Math.Max(age, current.TotalSeconds);
        return age;
    }
}
