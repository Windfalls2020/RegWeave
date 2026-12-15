using System.Buffers;
using RegWeave.Core;

namespace RegWeave.Runtime;

public sealed partial class ControllerRuntime
{
    internal long AutomaticAddressRetryDeadline(long timestamp)
        => _options.AutomaticOutputAddressRetryInterval == TimeSpan.Zero ? long.MinValue
            : AddTimestamp(timestamp, _options.AutomaticOutputAddressRetryInterval);

    private void ExecuteOutputDeliveries(CancellationToken token)
    {
        if (IsDiagnosticMode) return;
        var outputs = Volatile.Read(ref _outputs);
        int attempted = 0;
        for (int visited = 0; visited < outputs.Length && attempted < _options.MaxOutputTransfersPerCycle; visited++)
        {
            if (token.IsCancellationRequested || !IsConnected) return;
            var output = outputs[_nextOutput++ % outputs.Length];
            if (_nextOutput == int.MaxValue) _nextOutput = 0;
            long dispatchEpoch = OutputEpoch;
            if (!output.TryCapture(out var capture)) continue;
            attempted++;
            TransferOutput(capture, token, dispatchEpoch);
        }
    }

    private void TransferOutput(OutputWriteCapture capture, CancellationToken token, long dispatchEpoch)
    {
        var binding = capture.Owner.Binding; var descriptor = capture.Owner.Descriptor;
        byte[]? rented = null;
        Span<byte> payload = capture.Values.Length <= 256 ? stackalloc byte[256]
            : (rented = ArrayPool<byte>.Shared.Rent(capture.Values.Length));
        payload = payload[..capture.Values.Length];
        bool writeStarted = false;
        bool retainMatchingReadBack = capture.IsCyclicRefresh;
        IoResult result = IoResult.Cancelled();
        var outcome = OutputTransferOutcome.FailedBeforeWrite;
        try
        {
            bool Eligible() => !token.IsCancellationRequested && Volatile.Read(ref _stopRequested) == 0
                && dispatchEpoch == OutputEpoch && IsDiagnosticMode == (capture.Owner is DiagnosticWriteCommand);
            if (!Eligible()) return;
            if (descriptor.Addressing == RegisterAddressingMode.Bit)
            {
                payload[0] = (byte)(capture.Values[0] & 1);

            }
            else
            {
                bool partial = false;
                foreach (byte mask in capture.Mask) if (mask != 0xFF) { partial = true; break; }
                if (partial)
                {
                    for (int offset = 0; offset < binding.PhysicalUnitCount;)
                    {
                        if (!Eligible()) { result = IoResult.Cancelled(); return; }
                        int count = Math.Min(descriptor.MaxReadUnits, binding.PhysicalUnitCount - offset);
                        result = ReadObservedTransport(new(binding.Address.Area, binding.Address.UnitIndex + offset, count),
                            payload.Slice(offset * descriptor.UnitBytes, count * descriptor.UnitBytes));
                        result = VerifyTransferCount(result, count);
                        if (!result.IsSuccess)
                        {
                            _store.MarkObservedError(new RegisterRange(binding.Address.Area, binding.Address.UnitIndex + offset, count));
                            RegisterIoFailure(result); return;
                        }
                        offset += count;
                    }
                }
                else payload.Clear();
                for (int i = 0; i < payload.Length; i++)
                {
                    byte value = (byte)((payload[i] & ~capture.Mask[i]) | (capture.Values[i] & capture.Mask[i]));
                    if (retainMatchingReadBack && partial && payload[i] != value)
                        retainMatchingReadBack = false;
                    payload[i] = value;
                }
            }
            if (!Eligible() || capture.Guard is { } guard && !guard.IsCurrent())
            {
                result = IoResult.Cancelled("Output eligibility changed or decision expired before dispatch.");
                return;
            }
            writeStarted = true;
            if (capture.Owner is DiagnosticWriteCommand) result = WriteProviderDiagnostic(binding, payload);
            else if (descriptor.Addressing == RegisterAddressingMode.Bit)
                result = WriteProviderBits(new(binding.Address.Area, binding.Address.UnitIndex, 1), payload);
            else result = WriteProvider(new(binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount), payload);
            result = VerifyTransferCount(result, binding.PhysicalUnitCount);
            if (!result.IsSuccess)
            {
                if (result.WriteNotApplied && result.UnitsTransferred == 0)
                    outcome = OutputTransferOutcome.Rejected;
                else if (result.Status != IoStatus.Busy)
                    outcome = OutputTransferOutcome.DeliveryUncertain;
                RegisterIoFailure(result);
                return;
            }
            PublishWriteEcho(binding.Address.Area, binding.Address.UnitIndex, payload,
                descriptor.Addressing == RegisterAddressingMode.Bit ? 1 : 0, retainMatchingReadBack);
            outcome = OutputTransferOutcome.TransportSucceeded;
            RegisterSuccess();
        }
        catch (Exception ex)
        {
            result = IoResult.Failed($"Output provider failed ({ex.GetType().Name}).");
            outcome = writeStarted ? OutputTransferOutcome.DeliveryUncertain : OutputTransferOutcome.FailedBeforeWrite;
            RegisterIoFailure(result);
        }
        finally
        {
            if (rented is not null) ArrayPool<byte>.Shared.Return(rented);
            if (outcome == OutputTransferOutcome.DeliveryUncertain) Interlocked.Increment(ref _uncertainSignalWrites);
            else if (outcome == OutputTransferOutcome.Rejected) Interlocked.Increment(ref _rejectedSignalWrites);
            capture.Owner.Complete(capture, outcome, result);
        }
    }

    private static IoResult VerifyTransferCount(IoResult result, int expected)
        => !result.IsSuccess || result.UnitsTransferred == expected ? result
            : new(IoStatus.ProtocolError, result.NativeCode, result.UnitsTransferred, ErrorClass.Protocol,
                "Provider reported success without transferring the complete requested output range.");
}
