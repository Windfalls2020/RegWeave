using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>
/// Four-phase request/acknowledgement handshake over one register endpoint.
/// The output/input constructor creates a requester; input/output creates a responder.
/// The transaction owner must serialize calls, including Abort. No polling thread is created.
/// Transport completion is distinct from peer acknowledgement.
/// </summary>
public sealed class SignalHandshake
{
    private readonly OutputSignal<bool> _local;
    private readonly InputSignal<bool> _peer;
    private readonly Func<OutputEpoch>? _prepare;
    private readonly bool _responding;
    private OutputEpoch? _epoch;
    private long _revision, _baseline, _clearingRevision;
    private bool _asserted, _ignoreUntilClear;

    /// <summary>Creates a requester. Preparation must finish payload delivery before request assertion.</summary>
    public SignalHandshake(OutputSignal<bool> request, InputSignal<bool> acknowledgement,
        Func<OutputEpoch>? prepare = null)
        : this(request, acknowledgement, prepare, false) { }

    /// <summary>Creates a responder. Preparation must finish response delivery before acknowledgement assertion.</summary>
    public SignalHandshake(InputSignal<bool> request, OutputSignal<bool> acknowledgement,
        Func<OutputEpoch> prepare)
        : this(acknowledgement, request, prepare ?? throw new ArgumentNullException(nameof(prepare)), true) { }

    private SignalHandshake(OutputSignal<bool> local, InputSignal<bool> peer,
        Func<OutputEpoch>? prepare, bool responding)
    {
        _local = local ?? throw new ArgumentNullException(nameof(local));
        _peer = peer ?? throw new ArgumentNullException(nameof(peer));
        if (local.EndpointInstanceId != peer.EndpointInstanceId)
            throw new ArgumentException("A handshake belongs to one endpoint.");
        if (local.Policy.Recovery != OutputRecoveryPolicy.RequireRestage || local.Policy.Mode != OutputDeliveryMode.OnChange)
            throw new ArgumentException("Handshake outputs require OnChange delivery and explicit restaging after recovery.");
        _prepare = prepare;
        _responding = responding;
    }

    /// <summary>Requester eligibility: qualified cleared peer and a confirmed cleared local request.</summary>
    public bool CanStart => !_responding && _peer.GetValueOrNull() == false
        && _local.TryReadDesired(out var desired) && !desired.Value
        && desired.State == OutputDeliveryState.Transferred;

    /// <summary>Gets the active endpoint epoch, rejecting stopped or reconnected transactions.</summary>
    public OutputEpoch CurrentEpoch { get { VerifyEpoch(); return _epoch!.Value; } }

    /// <summary>Reads local request intent for a requester, or qualified peer request progress for a responder.</summary>
    public bool ReadRequest() => _responding ? ReadPeer() : _local.IsRequested();

    /// <summary>Reads qualified peer acknowledgement progress for a requester, or local acknowledgement intent for a responder.</summary>
    public bool ReadAck() => _responding ? _local.IsRequested() : ReadPeer();

    /// <summary>Stages the request. Valid only for the requester role.</summary>
    public void WriteRequest(bool value)
    {
        if (_responding) throw new InvalidOperationException("A responder cannot write the peer request.");
        WriteLocal(value);
    }

    /// <summary>Stages the acknowledgement. Valid only for the responder role.</summary>
    public void WriteAck(bool value)
    {
        if (!_responding) throw new InvalidOperationException("A requester cannot write the peer acknowledgement.");
        WriteLocal(value);
    }

    private SignalSample<bool> ReadQualifiedPeer()
    {
        _peer.TryRead(out var sample);
        if (!sample.IsGood || sample.Source != SignalObservationSource.ReadBack)
            throw new SignalUnavailableException(_peer.SignalId, sample.Quality, sample.Source, sample.Age, sample.NativeStatusCode,
                "Handshake peer observation is unavailable.");
        return sample;
    }

    private bool ReadPeer()
    {
        var sample = ReadQualifiedPeer();
        if (_responding)
        {
            if (_ignoreUntilClear)
            {
                if (!sample.Value) _ignoreUntilClear = false;
                return false;
            }
            if (_clearingRevision != 0 && (!_local.TryReadDesired(out var clear)
                || clear.TransferredRevision != _clearingRevision)) return false;
        }
        if (!_epoch.HasValue) return sample.Value;
        VerifyEpoch();
        if (!_local.TryReadDesired(out var desired) || desired.Revision != _revision
            || desired.State == OutputDeliveryState.AwaitingRestage)
            throw new InvalidOperationException("Handshake output was superseded or delivery failed.");
        bool transferred = desired.TransferredRevision == _revision && desired.State == OutputDeliveryState.Transferred;
        bool fresh = sample.Version > _baseline;
        if (_responding) return !transferred || !fresh || sample.Value;
        if (_asserted) return transferred && fresh && sample.Value;
        if (!transferred || !fresh) return true;
        if (!sample.Value) _epoch = null;
        return sample.Value;
    }

    private void WriteLocal(bool value)
    {
        if (value)
        {
            if (!_responding && !CanStart)
                throw new InvalidOperationException("A transferred cleared request and qualified cleared acknowledgement are required.");
            if (!_responding)
            {
                var before = ReadQualifiedPeer();
                if (before.Value)
                    throw new SignalUnavailableException(_peer.SignalId, before.Quality, before.Source, before.Age, before.NativeStatusCode,
                        "Acknowledgement is already asserted.");
            }
            var epoch = _prepare?.Invoke() ?? _local.CaptureStageEpoch();
            // Payload delivery may wait. Requalify the peer after preparation.
            var sample = ReadQualifiedPeer();
            if (sample.Value != _responding)
                throw new SignalUnavailableException(_peer.SignalId, sample.Quality, sample.Source, sample.Age, sample.NativeStatusCode,
                    "Peer changed during payload preparation.");
            var revision = _local.Stage(true, true, epoch).Revision;
            _epoch = epoch;
            _revision = revision;
            _baseline = sample.Version;
            _asserted = true;
            _clearingRevision = 0;
        }
        else if (_responding)
        {
            if (!_epoch.HasValue && _local.TryReadDesired(out var desired)
                && !desired.Value && desired.State == OutputDeliveryState.Transferred)
                _clearingRevision = desired.Revision;
            else
                _clearingRevision = _epoch.HasValue
                    ? _local.Stage(false, false, _epoch.Value).Revision : _local.Stage(false).Revision;
            _asserted = false;
            _epoch = null;
        }
        else if (_epoch.HasValue)
        {
            VerifyEpoch();
            _peer.TryRead(out var sample);
            _revision = _local.Stage(false, true, _epoch.Value).Revision;
            _baseline = sample.Version;
            _asserted = false;
        }
        else if (!_local.TryReadDesired(out var desired) || desired.Value || desired.State != OutputDeliveryState.Transferred)
            _local.Stage(false);
    }

    private void VerifyEpoch()
    {
        var current = _local.CaptureStageEpoch();
        if (!_epoch.HasValue || current.EndpointInstanceId != _epoch.Value.EndpointInstanceId || current.Value != _epoch.Value.Value)
            throw new InvalidOperationException("Handshake endpoint eligibility changed; a new explicit transaction is required.");
    }

    /// <summary>Discards local progress without asserting/replaying outputs. A responder waits for the peer to clear.</summary>
    public void Abort()
    {
        _epoch = null;
        _revision = 0;
        _asserted = false;
        _ignoreUntilClear = _responding;
    }
}

