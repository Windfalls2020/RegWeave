using System.Buffers;
using RegWeave.Codecs;
using RegWeave.Core;

namespace RegWeave.Runtime;

internal readonly record struct OutputWriteCapture(IOutputDelivery Owner, byte[] Values, byte[] Mask,
    long Revision, long Epoch, long Connection, SignalWriteGuard? Guard = null, bool IsCyclicRefresh = false);
internal interface IOutputDelivery
{
    RegisterBinding Binding { get; }
    RegisterAreaDescriptor Descriptor { get; }
    ReadOnlyMemory<byte> Mask { get; }
    long? NextAutomaticDeadline => null;
    bool TryCapture(out OutputWriteCapture capture);
    void Complete(OutputWriteCapture capture, OutputTransferOutcome outcome, IoResult result);
}

/// <summary>Owned typed output with separate desired state and explicit automatic/commit delivery policy.</summary>
public sealed class OutputSignal<T> : IOutputDelivery, IOutputSignal<T>, ISignalGeneration
{
    ISignalGeneration IOutputSignal<T>.Acquisition => this;
    long ISignalGeneration.Generation => _runtime.OutputEpoch;
    bool ISignalGeneration.IsCurrent(long generation) => _runtime.OutputEpoch == generation
        && !_runtime.IsDisposed && !_runtime.IsDiagnosticMode && _runtime.Health.State != ConnectionState.Stopping;
    SignalStageResult IOutputSignal<T>.Stage(T value, SignalWriteGuard guard)
    {
        ArgumentNullException.ThrowIfNull(guard);
        if (!guard.IsFor(this)) throw new ArgumentException("Decision belongs to another output.", nameof(guard));
        return StageCore(value, true, new OutputEpoch(EndpointInstanceId, guard.OutputGeneration), guard);
    }
    string IOutputSignal<T>.SignalId => Definition.Id;
    OutputDeliveryMode IOutputSignal<T>.DeliveryMode => Policy.Mode;
    SignalStageResult IOutputSignal<T>.Stage(T value) => Stage(value);
    async Task<SignalWriteResult> IOutputSignal<T>.CommitAsync(CancellationToken cancellationToken)
    {
        var receipt = await CommitAsync(cancellationToken).ConfigureAwait(false);
        var final = await receipt.Completion.ConfigureAwait(false);
        var outcome = final.Outcome == RegisterCommitOutcome.TransportSucceeded ? OutputTransferOutcome.TransportSucceeded
            : final.Outcome == RegisterCommitOutcome.Rejected ? OutputTransferOutcome.Rejected
            : final.Outcome is RegisterCommitOutcome.DeliveryUncertain or RegisterCommitOutcome.Partial
                ? OutputTransferOutcome.DeliveryUncertain : OutputTransferOutcome.NotAttempted;
        return new(EndpointInstanceId, Definition.Id, final.Revision, outcome, final.Result, final.CompletedAt);
    }
    private SignalWriteGuard? _decisionGuard;
    private readonly object _gate = new();
    private readonly ControllerRuntime _runtime;
    private readonly TimeProvider _clock;
    private readonly RegisterAreaDescriptor _descriptor;
    private readonly byte[] _mask, _desired, _flight;
    private readonly int _encodeBytes;
    private readonly long _intervalTicks;
    private long _revision, _transferredRevision, _stagedEpoch, _lastConnection, _lastAttemptConnection, _nextDue;
    private long _attemptedRevision;
    private long _addressRetryDue = long.MinValue;
    private bool _paused, _inFlight;
    private DateTimeOffset? _stagedAt;
    private SignalWriteResult _lastTransfer;

    internal OutputSignal(ControllerRuntime runtime, RegisterDefinition<T> definition, OutputDeliveryPolicy policy,
        RegisterAreaDescriptor descriptor, byte[] mask, int encodeBytes, TimeProvider clock, InputSignal<T>? observed)
    {
        _runtime = runtime; Definition = definition; Policy = policy; _descriptor = descriptor; _mask = mask;
        _encodeBytes = encodeBytes; _clock = clock; Observed = observed;
        _desired = new byte[mask.Length]; _flight = new byte[mask.Length];
        _intervalTicks = Math.Max(1, checked((long)(policy.Interval.TotalSeconds * clock.TimestampFrequency)));
        _lastTransfer = new(runtime.EndpointInstanceId, definition.Id, 0, OutputTransferOutcome.NotAttempted,
            new(IoStatus.Busy, Message: "No transport attempt has occurred."), null);
    }

    /// <summary>Waits for confirmed transport delivery before a protocol owner asserts its request or acknowledgement.</summary>
    public void CommitConfirmed(CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();
        if (!TryReadDesired(out var desired)) return;
        if (desired.State == OutputDeliveryState.AwaitingRestage)
            throw new InvalidOperationException("Payload eligibility changed; explicit restaging is required.");
        if (desired.State == OutputDeliveryState.Transferred && desired.TransferredRevision == desired.Revision) return;
        var receipt = CommitAsync(token).GetAwaiter().GetResult();
        if (!receipt.Result.IsFinal || receipt.Result.Outcome != RegisterCommitOutcome.TransportSucceeded)
            throw new InvalidOperationException("Payload was not confirmed transferred; its request/ACK must not be asserted.");
    }

    /// <summary>Immutable semantic identity, wire binding and access permissions.</summary>
    public RegisterDefinition<T> Definition { get; }
    /// <summary>Unique endpoint lifetime identity; never compare revisions from unrelated devices.</summary>
    public Guid EndpointInstanceId => _runtime.EndpointInstanceId;
    /// <summary>Policy value within the owning register, layout or provider contract.</summary>
    public OutputDeliveryPolicy Policy { get; }
    /// <summary>Observed value within the owning register, layout or provider contract.</summary>
    public InputSignal<T>? Observed { get; }
    RegisterBinding IOutputDelivery.Binding => Definition.Binding;
    RegisterAreaDescriptor IOutputDelivery.Descriptor => _descriptor;
    ReadOnlyMemory<byte> IOutputDelivery.Mask => _mask;

    /// <summary>Accepts desired intent and returns its revision; staging does not confirm transport or controller acknowledgement.</summary>
    public SignalStageResult Stage(T value) => Stage(value, restage: false);

    /// <summary>Explicit restage creates a new revision even when an eligible held value is unchanged.</summary>
    public SignalStageResult Stage(T value, bool restage) => StageCore(value, restage, null);

    /// <summary>Captures this device's output eligibility for an ordered multi-output protocol.</summary>
    public OutputEpoch CaptureStageEpoch() => new(EndpointInstanceId, _runtime.BeginOutputStage());

    /// <summary>Stages only in the captured device epoch. Reconnect/Stop cannot silently rearm a later step.</summary>
    public SignalStageResult Stage(T value, bool restage, OutputEpoch expectedEpoch)
        => StageCore(value, restage, expectedEpoch);

    internal SignalStageResult StageCore(T value, bool restage, OutputEpoch? expectedEpoch, SignalWriteGuard? guard = null)
    {
        long epoch = _runtime.BeginOutputStage();
        if (expectedEpoch is { } expected && (expected.EndpointInstanceId != EndpointInstanceId || expected.Value != epoch))
            throw new InvalidOperationException("Output eligibility changed or belongs to another device; abort the protocol and restage explicitly.");
        ArgumentNullException.ThrowIfNull(value);
        var binding = Definition.Binding;
        if (value is byte[] bytes && bytes.Length != binding.LogicalByteCount)
            throw new ArgumentException("Binary output requires the exact declared payload length.", nameof(value));
        if (value is string text && (text.Length > binding.LogicalByteCount || text.Any(static c => c > 127)))
            throw new ArgumentException("ASCII output must fit its declared length and contain only ASCII characters.", nameof(value));
        byte[]? rented = null;
        Span<byte> encoded = _desired.Length <= 256 ? stackalloc byte[256] : (rented = ArrayPool<byte>.Shared.Rent(_desired.Length));
        try
        {
            long acceptedRevision;
            encoded = encoded[.._desired.Length]; encoded.Clear();
            if (binding.IsBitBinding)
            {
                if ((bool)(object)value) _mask.CopyTo(encoded);
            }
            else RegisterCodec.Encode(binding, value, encoded.Slice(binding.ValueByteOffset, _encodeBytes));
            lock (_gate)
            {
                if (guard is not null && !guard.IsCurrent()) throw new InvalidOperationException("Decision eligibility expired during staging.");
                if (!restage && Policy.Mode != OutputDeliveryMode.ExplicitCommit && _revision != 0 && !_paused
                    && _stagedEpoch == epoch && _desired.AsSpan().SequenceEqual(encoded)
                    && (_inFlight || _revision != _transferredRevision
                        || _lastTransfer.Outcome == OutputTransferOutcome.TransportSucceeded && _lastConnection == _runtime.OutputConnection))
                    return new(_runtime.EndpointInstanceId, Definition.Id, _revision, StageAcceptance.Unchanged);
                _decisionGuard = guard;
                bool first = _revision == 0;
                encoded.CopyTo(_desired);
                _revision = checked(_revision + 1); _stagedEpoch = epoch; _paused = false;
                acceptedRevision = _revision;
                _stagedAt = _clock.GetUtcNow().ToUniversalTime();
                if (first || Policy.Mode == OutputDeliveryMode.OnChange) _nextDue = 0;
            }
            if (Policy.Mode != OutputDeliveryMode.ExplicitCommit) _runtime.NotifyOutputStaged();
            return new(_runtime.EndpointInstanceId, Definition.Id, acceptedRevision, StageAcceptance.Staged);
        }
        finally { if (rented is not null) ArrayPool<byte>.Shared.Return(rented); }
    }

    /// <summary>Submits an ExplicitCommit revision once; repeat attempts require an explicit Stage.</summary>
    public Task<RegisterWriteReceipt> CommitAsync(CancellationToken cancellationToken = default)
        => CommitStagedAsync(null, cancellationToken);

    /// <summary>Commits exactly the specified staged revision. Replaced or foreign intent is rejected before dispatch.</summary>
    public Task<RegisterWriteReceipt> CommitStagedAsync(SignalStageResult staged, CancellationToken cancellationToken = default)
        => CommitStagedAsync((SignalStageResult?)staged, cancellationToken);

    private Task<RegisterWriteReceipt> CommitStagedAsync(SignalStageResult? staged, CancellationToken cancellationToken)
    {
        _runtime.EnsureOutputLifetime();
        OutputWriteCapture capture;
        lock (_gate)
        {
            if (Policy.Mode != OutputDeliveryMode.ExplicitCommit)
                throw new InvalidOperationException("CommitAsync requires ExplicitCommit output delivery.");
            if (_revision == 0) throw new InvalidOperationException("Stage an explicit value before committing.");
            if (staged is { } expected) ValidateStagedRevision(expected);
            if (_inFlight) throw new InvalidOperationException("This output still owns an in-flight write; wait for final completion.");
            if (_attemptedRevision == _revision) throw new InvalidOperationException("Revision already submitted; restage explicitly before another attempt.");
            if (_paused || _stagedEpoch != _runtime.OutputEpoch)
                throw new InvalidOperationException("Output eligibility changed; restage explicitly before committing.");
            _desired.CopyTo(_flight, 0); _inFlight = true; _attemptedRevision = _revision;
            capture = new(this, _flight, _mask, _revision, _stagedEpoch, _runtime.OutputConnection, _decisionGuard);
        }
        return _runtime.CommitOutputAsync(capture, Definition.Id, cancellationToken);
    }

    /// <summary>
    /// Returns the last transfer outcome for the current staged revision without decoding the desired value.
    /// Returns false until a transfer completes. Throws for foreign or superseded intent, or an invalidated output epoch.
    /// </summary>
    public bool TryGetTransfer(SignalStageResult staged, out SignalWriteResult transfer)
    {
        _runtime.EnsureOutputLifetime();
        lock (_gate)
        {
            ValidateStagedRevision(staged);
            if (Policy.Recovery == OutputRecoveryPolicy.RequireRestage && _stagedEpoch != _runtime.OutputEpoch)
                throw new InvalidOperationException("Output eligibility changed; restage before checking delivery.");
            transfer = _lastTransfer.Revision == staged.Revision ? _lastTransfer : default;
            return transfer.Revision != 0;
        }
    }

    private void ValidateStagedRevision(SignalStageResult staged)
    {
        if (_revision == 0 || staged.EndpointInstanceId != EndpointInstanceId
            || !string.Equals(staged.SignalId, Definition.Id, StringComparison.Ordinal) || staged.Revision != _revision)
            throw new InvalidOperationException("The staged revision belongs to another signal or was superseded.");
    }

    /// <summary>Attempts Read Desired without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryReadDesired(out DesiredSignalSample<T> sample)
    {
        _runtime.EnsureOutputLifetime();
        lock (_gate)
        {
            bool hasValue = _revision != 0;
            T value = hasValue ? RegisterCodec.Decode<T>(Definition.Binding,
                _desired.AsSpan(Definition.Binding.ValueByteOffset, _encodeBytes)) : default!;
            bool paused = hasValue && Policy.Recovery == OutputRecoveryPolicy.RequireRestage
                && (_paused || _stagedEpoch != _runtime.OutputEpoch);
            bool pending = hasValue && (_revision != _transferredRevision
                || _lastTransfer.Outcome is OutputTransferOutcome.FailedBeforeWrite or OutputTransferOutcome.DeliveryUncertain or OutputTransferOutcome.Rejected
                || Policy.Recovery == OutputRecoveryPolicy.ReplayLatest && _lastConnection != _runtime.OutputConnection);
            var state = !hasValue ? OutputDeliveryState.Uninitialized : _inFlight ? OutputDeliveryState.Transferring
                : paused ? OutputDeliveryState.AwaitingRestage : pending ? OutputDeliveryState.Pending : OutputDeliveryState.Transferred;
            sample = new(value, hasValue, _revision, _transferredRevision, pending, state, _stagedAt, _lastTransfer);
            return hasValue;
        }
    }

    private bool HasAutomaticWork()
        => Policy.Mode != OutputDeliveryMode.ExplicitCommit && _revision != 0 && !_inFlight
            && (Policy.Recovery != OutputRecoveryPolicy.RequireRestage || !_paused && _stagedEpoch == _runtime.OutputEpoch)
            && (Policy.Mode != OutputDeliveryMode.OnChange || _revision != _transferredRevision || _lastConnection != _runtime.OutputConnection);

    long? IOutputDelivery.NextAutomaticDeadline
    {
        get
        {
            lock (_gate)
            {
                if (!HasAutomaticWork()) return null;
                long nextDue = _runtime.OutputConnection == _lastAttemptConnection ? _nextDue : long.MinValue;
                return Math.Max(nextDue, _addressRetryDue);
            }
        }
    }

    bool IOutputDelivery.TryCapture(out OutputWriteCapture capture)
    {
        lock (_gate)
        {
            capture = default;
            if (!HasAutomaticWork()) return false;
            long connection = _runtime.OutputConnection;
            bool reconnect = connection != _lastAttemptConnection;
            long now = _clock.GetTimestamp();
            if (now < _addressRetryDue || !reconnect && now < _nextDue) return false;
            long nextDue = checked(now + _intervalTicks);
            _desired.CopyTo(_flight, 0); _inFlight = true;
            _lastAttemptConnection = connection;
            _nextDue = nextDue;
            bool isCyclicRefresh = Policy.Mode == OutputDeliveryMode.Cyclic && _transferredRevision == _revision
                && _lastConnection == connection && _lastTransfer.Outcome == OutputTransferOutcome.TransportSucceeded;
            capture = new(this, _flight, _mask, _revision, _stagedEpoch, connection, _decisionGuard, isCyclicRefresh);
            return true;
        }
    }

    void IOutputDelivery.Complete(OutputWriteCapture capture, OutputTransferOutcome outcome, IoResult result)
    {
        lock (_gate)
        {
            _inFlight = false;
            _lastTransfer = new(_runtime.EndpointInstanceId, Definition.Id, capture.Revision, outcome, result,
                _clock.GetUtcNow().ToUniversalTime());
            if (outcome == OutputTransferOutcome.TransportSucceeded)
            {
                _addressRetryDue = long.MinValue;
                _transferredRevision = capture.Revision;
                _lastConnection = capture.Connection;
            }
            else
            {
                if (result.FailureScope == IoFailureScope.Address)
                    _addressRetryDue = _runtime.AutomaticAddressRetryDeadline(_clock.GetTimestamp());
                if (Policy.Recovery == OutputRecoveryPolicy.RequireRestage && capture.Revision == _revision)
                    _paused = true;
            }
        }
    }
}
