using RegWeave.Codecs;
using RegWeave.Core;

namespace RegWeave.Runtime;

public sealed partial class ControllerRuntime
{
    internal Task<RegisterDirectReadReceipt<T>> ReadInputAsync<T>(InputSignal<T> signal, CancellationToken token)
        => ReadDefinitionAsync(signal.Definition, signal.Descriptor, signal.DecodeByteCount, token);

    internal Task<RegisterDirectReadReceipt<T>> ReadDefinitionAsync<T>(RegisterDefinition<T> definition, CancellationToken token)
    {
        ThrowIfDisposed();
        var (descriptor, decodeBytes) = ValidateReadableDefinition(definition);
        return ReadDefinitionAsync(definition, descriptor, decodeBytes, token);
    }

    private async Task<RegisterDirectReadReceipt<T>> ReadDefinitionAsync<T>(RegisterDefinition<T> definition,
        RegisterAreaDescriptor descriptor, int decodeBytes, CancellationToken token)
    {
        ThrowIfDisposed();
        var binding = definition.Binding;
        int bytes = binding.GetPhysicalByteCount(descriptor);
        if (bytes > _options.MaxDirectReadBytes || (binding.PhysicalUnitCount - 1) / descriptor.MaxReadUnits + 1 > _options.MaxDirectReadRequests)
            throw new NotSupportedException("Direct read exceeds the configured byte or request admission bound.");
        var command = new InputReadCommand<T>(this, definition, descriptor, decodeBytes, bytes);
        IoResult waitResult = await SubmitAsync(command, token, t => command.Token = t).ConfigureAwait(false);
        // Pending cancellation may complete the base command before its typed result is published.
        var result = command.Completion.IsCompleted
            ? await command.FinalCompletion.ConfigureAwait(false) : command.Snapshot(waitResult);
        return new(result, command.FinalCompletion);
    }

    private void MarkReadError(long epoch, RegisterBinding binding, bool nativeBits)
    {
        lock (_lifecycleGate)
        {
            if (_stopRequested != 0 || _store.ObservationEpoch != epoch) return;
            if (nativeBits) _store.MarkObservedError(new RegisterBitRange(binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount));
            else _store.MarkObservedError(new RegisterRange(binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount));
        }
    }

    private sealed class InputReadCommand<T>(ControllerRuntime owner, RegisterDefinition<T> definition,
        RegisterAreaDescriptor descriptor, int decodeBytes, int byteCount) : RuntimeCommandBase
    {
        private byte[] bytes = Array.Empty<byte>();
        public override void Prepare() => bytes = new byte[byteCount];
        private readonly object _progressGate = new();
        private readonly Guid _operationId = Guid.NewGuid();
        private readonly TaskCompletionSource<RegisterDirectReadResult<T>> _final = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _confirmed;
        public CancellationToken Token { get; set; }
        public Task<RegisterDirectReadResult<T>> FinalCompletion => _final.Task;
        public RegisterDirectReadResult<T> Snapshot(IoResult result)
        {
            lock (_progressGate)
            {
                if (_final.Task.IsCompletedSuccessfully) return _final.Task.Result;
                return Build(result, false, default!, false, SignalQuality.Uninitialized, null);
            }
        }
        private RegisterDirectReadResult<T> Build(IoResult result, bool final, T value, bool hasValue,
            SignalQuality quality, DateTimeOffset? completedAt)
            => new(owner.EndpointInstanceId, _operationId, definition.Id, result,
                definition.Binding.PhysicalUnitCount, _confirmed, final, value, hasValue, quality, completedAt);
        private void Finish(IoResult result, T value = default!, bool hasValue = false, SignalQuality quality = SignalQuality.CommunicationError)
        {
            lock (_progressGate) _final.TrySetResult(Build(result, true, value, hasValue, quality, owner._options.TimeProvider.GetUtcNow()));
        }
        public override bool TryCancelPending(IoResult result)
        {
            if (!base.TryCancelPending(result)) return false;
            Finish(result); return true;
        }
        public override void Fail(IoResult result) { Finish(result); base.Fail(result); }
        public override void Execute(ControllerRuntime runtime)
        {
            var binding = definition.Binding;
            bool nativeBits = descriptor.Addressing == RegisterAddressingMode.Bit;
            long epoch = runtime._store.ObservationEpoch;
            IoResult result = IoResult.Cancelled();
            T value = default!; bool hasValue = false;
            var quality = SignalQuality.CommunicationError;
            try
            {
                for (int offset = 0; offset < binding.PhysicalUnitCount;)
                {
                    if (Token.IsCancellationRequested || Volatile.Read(ref runtime._stopRequested) != 0) break;
                    int count = Math.Min(descriptor.MaxReadUnits, binding.PhysicalUnitCount - offset);
                    result = nativeBits
                        ? runtime.ReadObservedTransportBits(new(binding.Address.Area, binding.Address.UnitIndex + offset, count), bytes)
                        : runtime.ReadObservedTransport(new(binding.Address.Area, binding.Address.UnitIndex + offset, count),
                            bytes.AsSpan(offset * descriptor.UnitBytes, count * descriptor.UnitBytes));
                    result = VerifyReadCount(result, count);
                    if (!result.IsSuccess) { runtime.RegisterIoFailure(result); break; }
                    offset += count;
                    lock (_progressGate) _confirmed = offset;
                    runtime.RegisterSuccess();
                    result = offset == binding.PhysicalUnitCount ? IoResult.Ok(offset) : IoResult.Cancelled("Read stopped between requests.");
                }
                if (_confirmed == binding.PhysicalUnitCount)
                {
                    // Publish only complete captured data, never a short/partial typed payload.
                    bool current = runtime.TryPublishRead(epoch, binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount, bytes, nativeBits);
                    try
                    {
                        value = nativeBits ? (T)(object)((bytes[0] & 1) != 0)
                            : RegisterCodec.Decode<T>(binding, bytes.AsSpan(binding.ValueByteOffset, decodeBytes));
                        hasValue = true; quality = current ? SignalQuality.Good : SignalQuality.Disconnected;
                    }
                    catch (Exception error) when (error is ArgumentException or OverflowException or FormatException)
                    { quality = SignalQuality.InvalidData; }
                }
                else runtime.MarkReadError(epoch, binding, nativeBits);
            }
            catch (Exception ex)
            {
                result = IoResult.Failed($"Read provider failed ({ex.GetType().Name}).");
                runtime.MarkReadError(epoch, binding, nativeBits); runtime.RegisterIoFailure(result);
            }
            finally { Finish(result, value, hasValue, quality); Complete(result); }
        }
        private static IoResult VerifyReadCount(IoResult result, int expected)
            => !result.IsSuccess || result.UnitsTransferred == expected ? result
                : new(IoStatus.ProtocolError, result.NativeCode, result.UnitsTransferred, ErrorClass.Protocol,
                    "Provider reported success without transferring the complete requested input range.");
    }
}
