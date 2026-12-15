namespace RegWeave.Runtime;

/// <summary>Scheduling and caller-wait limits. Deadlines do not interrupt native transport calls.</summary>
public sealed record ControllerRuntimeOptions
{
    /// <summary>Time Provider value within the owning register, layout or provider contract.</summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
    /// <summary>Opt-in stable endpoint label for .NET Meter collection. Null disables
    /// metrics. Use a bounded configured name, never a signal ID or changing request ID.
    /// Collection reads counters off the acquisition path; no exporter is required.</summary>
    public string? MetricsEndpointName { get; init; }
    /// <summary>Maximum queued direct commands; outstanding admission is bounded separately.</summary>
    public int CommandQueueCapacity { get; init; } = 128;
    /// <summary>Total admitted direct operations, including queued, waiting and executing work. Excess work is rejected.</summary>
    public int MaxOutstandingCommands { get; init; } = 256;
    /// <summary>Upper bound for max output transfers per cycle in the declared native units or bytes.</summary>
    public int MaxOutputTransfersPerCycle { get; init; } = 16;
    /// <summary>Maximum bytes retained for one direct read or coherent cyclic read image.</summary>
    public int MaxDirectReadBytes { get; init; } = 65536;
    /// <summary>Maximum native requests in one direct read or coherent cyclic read image.</summary>
    public int MaxDirectReadRequests { get; init; } = 16;
    /// <summary>Upper bound for max commit bytes in the declared native units or bytes.</summary>
    public int MaxCommitBytes { get; init; } = 65536;
    /// <summary>Upper bound for max commit requests in the declared native units or bytes.</summary>
    public int MaxCommitRequests { get; init; } = 16;
    /// <summary>Upper bound for max commands per cycle in the declared native units or bytes.</summary>
    public int MaxCommandsPerCycle { get; init; } = 16;
    /// <summary>Maximum time servicing direct commands before returning to cyclic work.
    /// One active provider operation retains ownership until it completes.</summary>
    public TimeSpan CommandProcessingBudget { get; init; } = TimeSpan.FromMilliseconds(2);
    /// <summary>Minimum retry interval for a cyclic read image after an isolated address failure.
    /// Zero keeps the normal scan interval. No writes are retried by this option.</summary>
    public TimeSpan CyclicReadAddressRetryInterval { get; init; }
    /// <summary>Minimum delay before rescheduling a timed-out cyclic read, including provider-isolated timeouts.
    /// Its samples remain unqualified. Zero disables the delay. Other reads and direct requests keep their normal scheduling.</summary>
    public TimeSpan CyclicReadTimeoutRetryInterval { get; init; }
    /// <summary>Ceiling for exponential backoff of a repeatedly timed-out cyclic read or retry group.
    /// Zero keeps a fixed retry interval.</summary>
    public TimeSpan CyclicReadTimeoutRetryMaximumInterval { get; init; }
    /// <summary>Maximum distinct provider failure signatures retained per endpoint. Zero disables collection.</summary>
    public int RangeFailureDiagnosticsCapacity { get; init; }
    /// <summary>Minimum delay before another automatic transfer of a typed output after an isolated address failure.
    /// Zero preserves the delivery policy interval. This never rearms a command or delays explicit commits.</summary>
    public TimeSpan AutomaticOutputAddressRetryInterval { get; init; }

    /// <summary>Maximum caller wait for a direct operation, independent of actual provider completion.</summary>
    public TimeSpan DirectOperationTimeout { get; init; } = TimeSpan.FromSeconds(5);
    /// <summary>Maximum caller wait for shutdown; it cannot forcibly terminate a native frame.</summary>
    public TimeSpan ShutdownTimeout { get; init; } = TimeSpan.FromSeconds(5);
    /// <summary>Initial exponential connection-retry delay. Does not schedule command retries.</summary>
    public TimeSpan ReconnectInitialDelay { get; init; } = TimeSpan.FromSeconds(1);
    /// <summary>Upper bound for retry delay, provider hints and recovery jitter.</summary>
    public TimeSpan ReconnectMaximumDelay { get; init; } = TimeSpan.FromSeconds(30);
    /// <summary>Optional symmetric bounded recovery jitter (0..1). Zero keeps deterministic retry scheduling.</summary>
    public double ReconnectJitterRatio { get; init; }
    /// <summary>Optional pure, bounded connection-failure classifier, run off-cycle by the owner.
    /// Default rejects access/configuration/address/unsupported and native-environment failures.
    /// False requires repair and an explicit Stop/Start. Never used to replay writes.</summary>
    public Func<RegWeave.Core.IoResult, bool>? ShouldRetryConnection { get; init; }

    internal void Validate()
    {
        ArgumentNullException.ThrowIfNull(TimeProvider);
        if (MetricsEndpointName is not null && (string.IsNullOrWhiteSpace(MetricsEndpointName) || MetricsEndpointName.Length > 128))
            throw new ArgumentException("Metrics endpoint names must be stable, nonempty and at most 128 characters.", nameof(MetricsEndpointName));
        if (TimeProvider.TimestampFrequency <= 0) throw new ArgumentException("TimeProvider must have a positive monotonic timestamp frequency.", nameof(TimeProvider));
        if (CommandQueueCapacity <= 0) throw new ArgumentOutOfRangeException(nameof(CommandQueueCapacity));
        if (MaxOutstandingCommands <= 0) throw new ArgumentOutOfRangeException(nameof(MaxOutstandingCommands));
        if (MaxOutputTransfersPerCycle <= 0) throw new ArgumentOutOfRangeException(nameof(MaxOutputTransfersPerCycle));
        if (MaxDirectReadBytes <= 0) throw new ArgumentOutOfRangeException(nameof(MaxDirectReadBytes));
        if (MaxDirectReadRequests <= 0) throw new ArgumentOutOfRangeException(nameof(MaxDirectReadRequests));
        if (MaxCommitBytes <= 0) throw new ArgumentOutOfRangeException(nameof(MaxCommitBytes));
        if (MaxCommitRequests <= 0) throw new ArgumentOutOfRangeException(nameof(MaxCommitRequests));
        if (MaxCommandsPerCycle <= 0) throw new ArgumentOutOfRangeException(nameof(MaxCommandsPerCycle));
        ValidateTimeout(CommandProcessingBudget, nameof(CommandProcessingBudget));
        if (CyclicReadAddressRetryInterval != TimeSpan.Zero)
            ValidateTimeout(CyclicReadAddressRetryInterval, nameof(CyclicReadAddressRetryInterval));
        if (CyclicReadTimeoutRetryInterval != TimeSpan.Zero)
            ValidateTimeout(CyclicReadTimeoutRetryInterval, nameof(CyclicReadTimeoutRetryInterval));
        if (CyclicReadTimeoutRetryMaximumInterval != TimeSpan.Zero)
        {
            ValidateTimeout(CyclicReadTimeoutRetryMaximumInterval, nameof(CyclicReadTimeoutRetryMaximumInterval));
            if (CyclicReadTimeoutRetryInterval == TimeSpan.Zero || CyclicReadTimeoutRetryMaximumInterval < CyclicReadTimeoutRetryInterval)
                throw new ArgumentOutOfRangeException(nameof(CyclicReadTimeoutRetryMaximumInterval));
        }
        if (RangeFailureDiagnosticsCapacity is < 0 or > 4096)
            throw new ArgumentOutOfRangeException(nameof(RangeFailureDiagnosticsCapacity));
        if (AutomaticOutputAddressRetryInterval != TimeSpan.Zero)
            ValidateTimeout(AutomaticOutputAddressRetryInterval, nameof(AutomaticOutputAddressRetryInterval));
        ValidateTimeout(DirectOperationTimeout, nameof(DirectOperationTimeout));
        ValidateTimeout(ShutdownTimeout, nameof(ShutdownTimeout));
        ValidateTimeout(ReconnectInitialDelay, nameof(ReconnectInitialDelay));
        ValidateTimeout(ReconnectMaximumDelay, nameof(ReconnectMaximumDelay));
        if (ReconnectMaximumDelay < ReconnectInitialDelay || !double.IsFinite(ReconnectJitterRatio) || ReconnectJitterRatio < 0 || ReconnectJitterRatio > 1)
            throw new ArgumentOutOfRangeException(nameof(ReconnectJitterRatio));
    }

    private static void ValidateTimeout(TimeSpan value, string name)
    {
        if (value <= TimeSpan.Zero || value.TotalMilliseconds > int.MaxValue)
            throw new ArgumentOutOfRangeException(name);
    }
}

/// <summary>A caller deadline expired. An already dispatched operation may still complete.</summary>
public sealed class ControllerOperationTimeoutException : TimeoutException
{
    /// <summary>Whether provider dispatch began; an active timed-out write may still complete.</summary>
    public bool ExecutionStarted { get; }
    /// <summary>Register Operation Timeout Exception operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public ControllerOperationTimeoutException(bool executionStarted)
        : base(executionStarted
            ? "The caller deadline expired after dispatch; the transport operation may still complete. Do not assume that a write was not delivered."
            : "The caller deadline expired before dispatch; the operation will not execute.")
        => ExecutionStarted = executionStarted;
}

/// <summary>Shutdown ended a caller wait; dispatched operations may still complete.</summary>
public sealed class ControllerOperationCanceledException : OperationCanceledException
{
    /// <summary>Whether provider dispatch began; an active timed-out write may still complete.</summary>
    public bool ExecutionStarted { get; }
    /// <summary>Register Operation Canceled Exception operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public ControllerOperationCanceledException(bool executionStarted, CancellationToken token)
        : base(executionStarted
            ? "Shutdown ended the caller wait after dispatch; delivery may still occur."
            : "Shutdown canceled the operation before dispatch.", token)
        => ExecutionStarted = executionStarted;
}
