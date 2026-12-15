using RegWeave.Core;

namespace RegWeave.Runtime;

public sealed partial class ControllerRuntime
{
    /// <summary>Full physical-unit wire block; layout conversion belongs to its reviewed payload producer.</summary>
    public RegisterOutputBlock BindOutputBlock(RegisterDefinition<byte[]> definition)
    {
        lock (_lifecycleGate)
        {
            ThrowIfDisposed(); ArgumentNullException.ThrowIfNull(definition);
            if (_outputsById.TryGetValue(definition.Id, out var existing))
            {
                if (existing is RegisterOutputBlock block && ReferenceEquals(block.Definition, definition)) return block;
                throw new InvalidOperationException("Output ID already has another definition or delivery owner.");
            }
            if (_startedOnce || _bindingsComplete) throw new InvalidOperationException("Bind blocks before the first Start.");
            if (definition.Access == RegisterAccess.ReadOnly) throw new InvalidOperationException("Block is read-only.");
            definition.ValidateAgainst(_catalog);
            var binding = definition.Binding; var descriptor = GetDescriptor(binding.Address.Area);
            if (descriptor.Addressing != RegisterAddressingMode.Unit || !_transport.Capabilities.SupportsUnitWrite)
                throw new NotSupportedException("Explicit wire blocks require unit-write support.");
            int bytes = binding.GetPhysicalByteCount(descriptor);
            if (binding.ValueByteOffset != 0 || binding.LogicalByteCount != bytes || binding.IsBitBinding)
                throw new ArgumentException("Block must cover its full physical units without slicing.", nameof(definition));
            // Bound both retained payload memory and native requests within one worker command.
            if (bytes > _options.MaxCommitBytes || (binding.PhysicalUnitCount - 1) / descriptor.MaxWriteUnits + 1 > _options.MaxCommitRequests)
                throw new NotSupportedException("Commit block exceeds the configured byte or request admission bound.");
            EnsureNoTypedOutputOverlap(binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount);
            foreach (var write in _scanPlan.Snapshot().Writes)
                if (PhysicalOverlap(binding, write.Area, write.StartUnit, write.UnitCount))
                    throw new InvalidOperationException("Block overlaps legacy monitored output ownership.");
            if (_store.HasDirtyUnits(binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount))
                throw new InvalidOperationException("Resolve legacy pending writes before binding a block.");
            byte[] mask = new byte[bytes]; Array.Fill(mask, (byte)255);
            var result = new RegisterOutputBlock(this, definition, descriptor, mask);
            _outputsById.Add(definition.Id, result);
            Volatile.Write(ref _outputs, _outputsById.Values.ToArray());
            return result;
        }
    }

    internal async Task<RegisterCommitResult> CommitBlockAsync(RegisterOutputBlock block, byte[] payload,
        long revision, long epoch, CancellationToken callerToken)
    {
        var command = new BlockCommitCommand(block, payload, revision, epoch, this);
        IoResult waitResult;
        try { waitResult = await SubmitAsync(command, callerToken, t => command.Token = t).ConfigureAwait(false); }
        catch { block.Record(command.Snapshot(command.Result)); throw; }
        var result = command.Snapshot(waitResult); block.Record(result); return result;
    }

    private sealed class BlockCommitCommand(RegisterOutputBlock block, byte[] payload, long revision, long epoch,
        ControllerRuntime owner) : RuntimeCommandBase
    {
        public override bool IsWrite => true;
        private readonly object _progressGate = new();
        private int _confirmed;
        private bool _writing, _final;
        private IoResult _result;
        private DateTimeOffset? _completedAt;
        public CancellationToken Token { get; set; }
        public RegisterCommitResult Snapshot(IoResult waitingResult)
        {
            lock (_progressGate)
            {
                bool final = _final || !ExecutionStarted;
                IoResult result = _final ? _result : waitingResult;
                var outcome = _confirmed == block.Range.UnitCount ? RegisterCommitOutcome.TransportSucceeded
                    : _writing ? RegisterCommitOutcome.DeliveryUncertain
                    : _confirmed > 0 ? RegisterCommitOutcome.Partial
                    : _final && result.WriteNotApplied ? RegisterCommitOutcome.Rejected : RegisterCommitOutcome.NotAttempted;
                return new(owner.EndpointInstanceId, block.Definition.Id, revision, block.Range, outcome, _confirmed,
                    result, final, _completedAt ?? (final ? owner._options.TimeProvider.GetUtcNow() : null));
            }
        }
        public override void Fail(IoResult result)
        {
            lock (_progressGate) { _result = result; _final = true; _completedAt = owner._options.TimeProvider.GetUtcNow(); }
            block.Record(Snapshot(result));
            base.Fail(result);
        }
        public override void Execute(ControllerRuntime runtime)
        {
            var range = block.Range; var descriptor = runtime.GetDescriptor(range.Area);
            IoResult result = IoResult.Cancelled();
            try
            {
                for (int offset = 0; offset < range.UnitCount;)
                {
                    if(epoch!=runtime.OutputEpoch) {result=new(IoStatus.Busy,Message:"Block eligibility changed; restage explicitly.");break;}
                    if (Token.IsCancellationRequested || Volatile.Read(ref runtime._stopRequested) != 0) break;
                    int count = Math.Min(descriptor.MaxWriteUnits, range.UnitCount - offset);
                    var bytes = payload.AsSpan(offset * descriptor.UnitBytes, count * descriptor.UnitBytes);
                    lock (_progressGate) _writing = true;
                    result = VerifyTransferCount(runtime.WriteProvider(new(range.Area, range.StartUnit + offset, count), bytes), count);
                    if (!result.IsSuccess)
                    {
                        if (result.Status == IoStatus.Busy || result.WriteNotApplied && result.UnitsTransferred == 0)
                            lock (_progressGate) _writing = false;
                        runtime.RegisterIoFailure(result);
                        break;
                    }
                    runtime.PublishWriteEcho(range.Area, range.StartUnit + offset, bytes);
                    offset += count;
                    lock (_progressGate) { _confirmed = offset; _writing = false; }
                    runtime.RegisterSuccess();
                    result = offset == range.UnitCount ? IoResult.Ok(offset) : IoResult.Cancelled("Commit stopped between requests.");
                }
            }
            catch (Exception ex)
            { result = IoResult.Failed($"Block provider failed ({ex.GetType().Name})."); runtime.RegisterIoFailure(result); }
            finally
            {
                lock (_progressGate) { _result = result; _final = true; _completedAt = owner._options.TimeProvider.GetUtcNow(); }
                block.Record(Snapshot(result));
                Complete(result);
            }
        }
    }
}
