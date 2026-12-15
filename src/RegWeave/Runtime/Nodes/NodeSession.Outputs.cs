using System.Runtime.CompilerServices;
using RegWeave.Core;

namespace RegWeave.Runtime;

public sealed partial class NodeSession<TNode>
{
    private readonly Dictionary<TNode, object> _boundOutputs = new();
    private readonly Dictionary<string, object> _outputIds = new(StringComparer.Ordinal);

    /// <summary>Bind one exclusive explicit-commit output before StartAsync. Reference-bearing values
    /// require a bounded, thread-safe snapshot function producing detached or immutable values. Node identities
    /// must be normalized by the adapter so aliases cannot acquire different owners.</summary>
    public IOutputSignal<T> Output<T>(string signalId, TNode node, Func<T, T>? snapshot = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(signalId);
        ArgumentNullException.ThrowIfNull(node);
        if (snapshot is null && typeof(T) != typeof(string) && RuntimeHelpers.IsReferenceOrContainsReferences<T>())
            throw new ArgumentException("Reference-bearing values require a detached snapshot function.", nameof(snapshot));
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_stopping, this);
            if ((_capabilities & NodeCapabilities.Write) == 0) throw new NotSupportedException("Native writes are not supported.");
            if (_outputIds.TryGetValue(signalId, out var existing))
            {
                if (existing is BoundOutput<T> bound && EqualityComparer<TNode>.Default.Equals(bound.Node, node)
                    && Equals(bound.Snapshot, snapshot)) return bound;
                throw new InvalidOperationException("Output identity already has another node, type or snapshot function.");
            }
            if (_opening is not null) throw new InvalidOperationException("Bind outputs before starting the native session.");
            if (_boundOutputs.ContainsKey(node)) throw new InvalidOperationException("Another bound output owns this node.");
            var output = new BoundOutput<T>(this, signalId, node, snapshot);
            _boundOutputs.Add(node, output);
            _outputIds.Add(signalId, output);
            return output;
        }
    }

    private long OutputGeneration()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_stopping, this);
            if (!_open) throw new InvalidOperationException("Start and await the native session before staging output intent.");
            return _generation;
        }
    }

    private interface IBoundOutput { void ClearIntent(); }
    private sealed class BoundOutput<T>(NodeSession<TNode> owner, string signalId, TNode node, Func<T, T>? snapshot) : IOutputSignal<T>, IBoundOutput
    {
        private readonly object _outputGate = new();
        private T _desired = default!;
        private long _revision, _attempted, _transferred, _stagedGeneration;
        private bool _inFlight;
        private DateTimeOffset? _stagedAt;
        private SignalWriteResult _last;
        private SignalWriteGuard? _guard;
        private long _retainedBytes;
        internal TNode Node => node;
        internal Func<T, T>? Snapshot => snapshot;
        public string SignalId => signalId;
        public Guid EndpointInstanceId => owner.EndpointInstanceId;
        public OutputDeliveryMode DeliveryMode => OutputDeliveryMode.ExplicitCommit;
        public ISignalGeneration Acquisition => owner;

        public SignalStageResult Stage(T value) => StageCore(value, null);

        public SignalStageResult Stage(T value, SignalWriteGuard guard)
        {
            ArgumentNullException.ThrowIfNull(guard);
            if (!guard.IsFor(this)) throw new ArgumentException("Decision belongs to another output.", nameof(guard));
            return StageCore(value, guard);
        }

        private SignalStageResult StageCore(T value, SignalWriteGuard? guard)
        {
            ArgumentNullException.ThrowIfNull(value);
            long generation = owner.OutputGeneration();
            int valueLimit = owner.EffectiveLimits.ValueBytes;
            long bytes = PayloadSize<T>.Validate(value, valueLimit);
            if (!owner._outputBytes.TryReserve(bytes)) throw new InvalidOperationException("Staged output payload budget reached.");
            try
            {
                T detached = snapshot is null ? value : snapshot(value);
                ArgumentNullException.ThrowIfNull(detached);
                ValidateValueSize(detached, valueLimit);
                if (PayloadSize<T>.Measure(detached) > bytes) throw new InvalidDataException("Snapshot must not increase retained payload storage.");
                lock (_outputGate)
                {
                    if (!((ISignalGeneration)owner).IsCurrent(generation))
                        throw new InvalidOperationException("Native output eligibility changed during staging.");
                    if (guard is not null && !guard.IsCurrent()) throw new InvalidOperationException("Decision eligibility expired during staging.");
                    long revision = checked(_revision + 1);
                    _desired = detached;
                    _revision = revision;
                    _stagedGeneration = generation;
                    _stagedAt = DateTimeOffset.UtcNow;
                    _guard = guard;
                    owner._outputBytes.Release(_retainedBytes);
                    _retainedBytes = bytes;
                    bytes = 0;
                    return new(EndpointInstanceId, SignalId, revision, StageAcceptance.Staged);
                }
            }
            finally { owner._outputBytes.Release(bytes); }
        }

        public void ClearIntent()
        {
            lock (_outputGate)
            {
                _desired = default!; _guard = null;
                owner._outputBytes.Release(_retainedBytes); _retainedBytes = 0;
            }
        }

        public bool TryReadDesired(out DesiredSignalSample<T> sample)
        {
            long currentGeneration;
            bool accessible;
            lock (owner._gate) { ObjectDisposedException.ThrowIf(owner._stopping, owner); currentGeneration = owner._generation; accessible = owner._open; }
            T value;
            long revision, transferred;
            bool pending;
            OutputDeliveryState state;
            DateTimeOffset? stagedAt;
            SignalWriteResult last;
            lock (_outputGate)
            {
                if (_revision == 0) { sample = default; return false; }
                value = _desired;
                revision = _revision; transferred = _transferred;
                pending = revision != transferred;
                state = _inFlight ? OutputDeliveryState.Transferring
                    : !accessible || _stagedGeneration != currentGeneration ? OutputDeliveryState.AwaitingRestage
                    : _attempted == revision && pending ? OutputDeliveryState.AwaitingRestage
                    : pending ? OutputDeliveryState.Pending : OutputDeliveryState.Transferred;
                stagedAt = _stagedAt; last = _last;
            }
            // User snapshot code executes outside both ownership locks.
            T detached = snapshot is null ? value : snapshot(value);
            sample = DesiredSignalSample<T>.FromIntent(detached, revision, transferred, pending, state, stagedAt, last);
            return true;
        }

        public Task<SignalWriteResult> CommitAsync(CancellationToken cancellationToken = default)
        {
            owner.OutputGeneration();
            T value;
            long revision, generation;
            SignalWriteGuard? guard;
            lock (_outputGate)
            {
                if (_revision == 0) throw new InvalidOperationException("Stage output intent before committing.");
                if (_inFlight) throw new InvalidOperationException("This output still owns an in-flight write.");
                if (_attempted == _revision) throw new InvalidOperationException("Revision already submitted. Stage a new revision before another attempt.");
                if (!((ISignalGeneration)owner).IsCurrent(_stagedGeneration))
                    throw new InvalidOperationException("Output eligibility changed. Stage a new revision.");
                value = _desired; revision = _revision; generation = _stagedGeneration;
                guard = _guard;
                _attempted = revision; _inFlight = true;
            }
            return CommitCoreAsync(value, revision, generation, guard, cancellationToken);
        }

        private async Task<SignalWriteResult> CommitCoreAsync(T value, long revision, long generation, SignalWriteGuard? guard, CancellationToken token)
        {
            NodeWriteResult result;
            NodeWriteReceipt<TNode>? receipt = null;
            try
            {
                receipt = owner.SubmitWriteCore(new[] { node }, new[] { value }, snapshot, token, this, guard, generation);
                result = (await receipt.Completion.ConfigureAwait(false))[0];
            }
            catch (OperationCanceledException)
            {
                var outcome = receipt?.DispatchStarted == true ? OutputTransferOutcome.DeliveryUncertain : OutputTransferOutcome.NotAttempted;
                result = new(outcome, IoResult.Cancelled("Native write canceled; inspect its delivery outcome."));
            }
            catch (Exception error)
            {
                var outcome = receipt?.DispatchStarted == true ? OutputTransferOutcome.DeliveryUncertain : OutputTransferOutcome.NotAttempted;
                result = new(outcome, IoResult.Failed($"Native write failed ({error.GetType().Name})."));
            }
            var final = new SignalWriteResult(EndpointInstanceId, SignalId, revision, result.Outcome, result.Result, DateTimeOffset.UtcNow);
            lock (_outputGate)
            {
                _inFlight = false;
                _last = final;
                if (result.Outcome == OutputTransferOutcome.TransportSucceeded) _transferred = revision;
            }
            return final;
        }
    }
}
