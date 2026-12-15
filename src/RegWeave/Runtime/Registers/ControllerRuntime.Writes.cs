using RegWeave.Core;

namespace RegWeave.Runtime;

public sealed partial class ControllerRuntime
{
    internal async Task<RegisterWriteReceipt> CommitOutputAsync(OutputWriteCapture capture, string signalId, CancellationToken token)
    {
        var command = new ExplicitWriteCommand(this, capture, signalId);
        IoResult waiting = await SubmitAsync(command, token, t => command.Token = t).ConfigureAwait(false);
        var result = command.Completion.IsCompleted
            ? await command.FinalCompletion.ConfigureAwait(false) : command.Snapshot(waiting);
        return new(result, command.FinalCompletion);
    }

    // Proxy completion preserves this submission's result even if a newer revision starts immediately.
    private sealed class ExplicitWriteCommand(ControllerRuntime runtime, OutputWriteCapture captured, string signalId)
        : RuntimeCommandBase, IOutputDelivery
    {
        public override bool IsWrite => true;
        private readonly TaskCompletionSource<RegisterCommitResult> _final = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _finished;
        public CancellationToken Token { get; set; }
        public Task<RegisterCommitResult> FinalCompletion => _final.Task;
        RegisterBinding IOutputDelivery.Binding => captured.Owner.Binding;
        RegisterAreaDescriptor IOutputDelivery.Descriptor => captured.Owner.Descriptor;
        ReadOnlyMemory<byte> IOutputDelivery.Mask => captured.Mask;
        bool IOutputDelivery.TryCapture(out OutputWriteCapture capture) { capture = default; return false; }
        void IOutputDelivery.Complete(OutputWriteCapture capture, OutputTransferOutcome outcome, IoResult result)
            => Finish(outcome, result);
        public RegisterCommitResult Snapshot(IoResult result)
            => _final.Task.IsCompletedSuccessfully ? _final.Task.Result : Build(RegisterCommitOutcome.DeliveryUncertain, result, false);
        private RegisterCommitResult Build(RegisterCommitOutcome outcome, IoResult result, bool final)
        {
            var binding = captured.Owner.Binding;
            return new(runtime.EndpointInstanceId, signalId, captured.Revision,
                new(binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount), outcome,
                outcome == RegisterCommitOutcome.TransportSucceeded ? binding.PhysicalUnitCount : 0,
                result, final, final ? runtime._options.TimeProvider.GetUtcNow() : null);
        }
        private void Finish(OutputTransferOutcome outcome, IoResult result)
        {
            if (Interlocked.Exchange(ref _finished, 1) != 0) return;
            var mapped = outcome == OutputTransferOutcome.TransportSucceeded ? RegisterCommitOutcome.TransportSucceeded
                : outcome == OutputTransferOutcome.DeliveryUncertain ? RegisterCommitOutcome.DeliveryUncertain
                : outcome == OutputTransferOutcome.Rejected ? RegisterCommitOutcome.Rejected : RegisterCommitOutcome.NotAttempted;
            var final = Build(mapped, result, true);
            captured.Owner.Complete(captured, outcome, result);
            _final.TrySetResult(final);
            if (!Completion.IsCompleted) Complete(result);
        }
        public override bool TryCancelPending(IoResult result)
        {
            if (!base.TryCancelPending(result)) return false;
            Finish(OutputTransferOutcome.FailedBeforeWrite, result); return true;
        }
        public override void Fail(IoResult result) => Finish(OutputTransferOutcome.FailedBeforeWrite, result);
        public override void Execute(ControllerRuntime owner)
        {
            if (captured.Epoch != owner.OutputEpoch)
            { Finish(OutputTransferOutcome.FailedBeforeWrite, IoResult.Cancelled("Output epoch changed; restage before another commit.")); return; }
            owner.TransferOutput(captured with { Owner = this }, Token, captured.Epoch);
        }
    }
}
