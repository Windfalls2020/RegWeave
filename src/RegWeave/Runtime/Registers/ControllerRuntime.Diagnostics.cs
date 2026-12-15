using RegWeave.Codecs;
using RegWeave.Core;

namespace RegWeave.Runtime;

public sealed partial class ControllerRuntime
{
    private bool _diagnosticMode;
    /// <summary>Is Diagnostic Mode operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public bool IsDiagnosticMode => Volatile.Read(ref _diagnosticMode);

    /// <summary>Suspends automatic writes while keeping observations active. Transitions fence existing output intents.</summary>
    public void SetDiagnosticMode(bool enabled)
    {
        lock (_lifecycleGate)
        {
            ThrowIfDisposed();
            if (_diagnosticMode == enabled) return;
            Interlocked.Increment(ref _outputEpoch);
            Volatile.Write(ref _diagnosticMode, enabled);
            NotifyOutputStaged();
        }
    }
    /// <summary>Can Write Diagnostic operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public bool CanWriteDiagnostic(IRegisterDefinition definition)
    {
        if (!IsDiagnosticMode || IsDisposed || definition is null) return false;
        if (!_catalog.TryGet(definition.Binding.Address.Area, out var area)) return false;
        return IsSimulation || IsConnected && (area.Access != RegisterAccess.ReadOnly || _transport.SupportsDiagnosticWrite(area.Id));
    }
    /// <summary>One-shot manual write. Logical input definitions may be forced only when the provider area is writable.
    /// Simulated inputs are injected into memory. No value is queued for replay after reconnect or test-mode exit.</summary>
    public Task<IoResult> WriteDiagnosticAsync(IRegisterDefinition definition, object value, CancellationToken token = default)
    {
        lock (_lifecycleGate)
        {
            ThrowIfDisposed();
            ArgumentNullException.ThrowIfNull(definition);
            ArgumentNullException.ThrowIfNull(value);
            token.ThrowIfCancellationRequested();
            if (!CanWriteDiagnostic(definition)) throw new InvalidOperationException("IO Test Mode and a writable endpoint are required.");
            if (value.GetType() != definition.ClrType) throw new ArgumentException("Diagnostic value type does not match the definition.", nameof(value));
            if (_transport is RegWeave.Transports.InMemoryRegisterTransport simulation)
            {
                simulation.SetValueObject(definition, value, _store);
                return Task.FromResult(IoResult.Ok(definition.Binding.PhysicalUnitCount));
            }
            var binding = definition.Binding;
            var descriptor = GetDescriptor(binding.Address.Area);
            binding.ValidateAgainst(descriptor.Access==RegisterAccess.ReadOnly ? descriptor with {Access=RegisterAccess.ReadWrite} : descriptor, forWrite:true);
            int bytes = binding.GetPhysicalByteCount(descriptor);
            if (binding.PhysicalUnitCount > descriptor.MaxWriteUnits || binding.PhysicalUnitCount > descriptor.MaxReadUnits)
                throw new NotSupportedException("This definition exceeds a single diagnostic transfer; use its individual fields.");
            if (bytes > _options.MaxCommitBytes) throw new NotSupportedException("Diagnostic write exceeds the configured byte bound.");
            var command = new DiagnosticWriteCommand(binding, descriptor, value, bytes, OutputEpoch);
            return SubmitAsync(command, token, t => command.Token=t);
        }
    }
    private sealed class DiagnosticWriteCommand(RegisterBinding binding, RegisterAreaDescriptor descriptor,
        object value, int byteCount, long epoch) : RuntimeCommandBase, IOutputDelivery
    {
        private byte[] values = Array.Empty<byte>(), mask = Array.Empty<byte>();
        public override void Prepare()
        {
            values = new byte[byteCount]; mask = new byte[byteCount];
            if (descriptor.Addressing == RegisterAddressingMode.Bit)
            { values[0] = (bool)value ? (byte)1 : (byte)0; mask[0] = 1; }
            else
            {
                if (binding.IsBitBinding) RegisterCodec.SetBitValue(binding, values.AsSpan(binding.ValueByteOffset), (bool)value);
                else RegisterCodec.EncodeObject(binding, value, values.AsSpan(binding.ValueByteOffset));
                RegisterCodec.CreatePhysicalValueMask(binding, mask);
            }
        }
        private IoResult _result;
        public CancellationToken Token {get;set;}
        public RegisterBinding Binding => binding;
        public RegisterAreaDescriptor Descriptor => descriptor;
        public ReadOnlyMemory<byte> Mask => mask;
        public bool TryCapture(out OutputWriteCapture capture) { capture=default;return false; }
        public void Complete(OutputWriteCapture capture, OutputTransferOutcome outcome, IoResult result) => _result=result;
        public override void Execute(ControllerRuntime runtime)
        {
            if (!runtime.IsDiagnosticMode || epoch!=runtime.OutputEpoch)
            { Complete(IoResult.Cancelled("Diagnostic eligibility changed; request the edit again."));return; }
            runtime.TransferOutput(new(this,values,mask,0,epoch,0),Token,epoch);
            if (_result.IsSuccess && descriptor.Access != RegisterAccess.WriteOnly && Volatile.Read(ref runtime._stopRequested) == 0)
            {
                long readEpoch = runtime._store.ObservationEpoch;
                var observed=new byte[values.Length];
                if (descriptor.Addressing == RegisterAddressingMode.Bit)
                {
                    var read=runtime.ReadObservedTransportBits(new(binding.Address.Area,binding.Address.UnitIndex,1),observed);
                    if (VerifyTransferCount(read,1).IsSuccess) runtime.TryPublishRead(readEpoch, binding.Address.Area, binding.Address.UnitIndex, 1, observed, true);
                    else runtime.MarkReadError(readEpoch, binding, true);
                }
                else
                {
                    var read=runtime.ReadObservedTransport(new(binding.Address.Area,binding.Address.UnitIndex,binding.PhysicalUnitCount),observed);
                    if (VerifyTransferCount(read,binding.PhysicalUnitCount).IsSuccess) runtime.TryPublishRead(readEpoch, binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount, observed, false);
                    else runtime.MarkReadError(readEpoch, binding, false);
                }
            }
            Complete(_result);
        }
    }
}
