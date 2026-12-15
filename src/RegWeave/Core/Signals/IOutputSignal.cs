namespace RegWeave.Core;

/// <summary>Owned typed output intent independent of controller addressing. Bind once during
/// composition. Cached desired values describe local intent; Completion describes transport delivery.</summary>
public interface IOutputSignal<T>
{
    /// <summary>Stable application identity of this output.</summary>
    string SignalId { get; }
    /// <summary>Owning endpoint lifetime.</summary>
    Guid EndpointInstanceId { get; }
    /// <summary>Configured automatic or explicit delivery behavior.</summary>
    OutputDeliveryMode DeliveryMode { get; }
    /// <summary>Stable output eligibility domain, including session and diagnostic transitions.</summary>
    ISignalGeneration Acquisition { get; }
    /// <summary>Stage detached intent. Performs no controller I/O.</summary>
    SignalStageResult Stage(T value);
    /// <summary>Stage a captured decision for this owner. Verify the guard before mutating intent
    /// and retain it for a second check immediately before provider dispatch.</summary>
    SignalStageResult Stage(T value, SignalWriteGuard guard);
    /// <summary>Read local desired state. Reference payloads must be detached or immutable.</summary>
    bool TryReadDesired(out DesiredSignalSample<T> sample);
    /// <summary>Commit one explicit revision and retain ownership until its final transport outcome.
    /// Keep the returned task when bounding a caller wait with WaitAsync. Repeated attempts require
    /// a new Stage, including after rejected or uncertain delivery. Automatic outputs reject this call.</summary>
    Task<SignalWriteResult> CommitAsync(CancellationToken cancellationToken = default);
}
