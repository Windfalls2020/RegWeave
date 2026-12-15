using RegWeave.Core;

namespace RegWeave.Runtime;

public sealed partial class ControllerRuntime
{
    private readonly object _readinessGate = new();
    private TaskCompletionSource _readiness = NewReadiness();
    private static TaskCompletionSource NewReadiness() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Waits for a provider operation that verifies the peer after Start.
    /// No polling timer is created. Use qualified signals for control decisions.</summary>
    public Task WaitForReadyAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (!HasStarted) throw new InvalidOperationException("Start the endpoint before awaiting readiness.");
        lock (_readinessGate) return _readiness.Task.WaitAsync(cancellationToken);
    }

    private void UpdateReadiness(ConnectionState state, bool peerVerified = false)
    {
        bool ready = state == ConnectionState.Online && peerVerified;
        if (ready && Volatile.Read(ref _stopRequested) == 0
            && Volatile.Read(ref _readiness).Task.IsCompletedSuccessfully) return;
        lock (_readinessGate)
        {
            if (Volatile.Read(ref _stopRequested) != 0 || state is ConnectionState.Stopping or ConnectionState.Stopped or ConnectionState.Disposed)
                _readiness.TrySetCanceled();
            else if (ready) _readiness.TrySetResult();
            else if (_readiness.Task.IsCompleted) _readiness = NewReadiness();
        }
    }
}
