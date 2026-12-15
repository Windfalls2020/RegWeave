using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>Owned wire bytes with explicit single-attempt commits; no automatic delivery or replay.</summary>
public sealed class RegisterOutputBlock : IOutputDelivery
{
    /// <summary>A typed view into this block's local payload. It never owns a second device writer.</summary>
    public sealed class Field<T>
    {
        private readonly int _offset;
        internal Field(RegisterOutputBlock owner, RegisterDefinition<T> definition)
        {
            ArgumentNullException.ThrowIfNull(definition);
            var frame = owner.Definition.Binding;
            var binding = definition.Binding;
            binding.ValidateAgainst(owner._descriptor, forWrite: true);
            if (definition.Access == RegisterAccess.ReadOnly || binding.Address.Area != frame.Address.Area
                || binding.Layout.NativeUnitBits != frame.Layout.NativeUnitBits || binding.IsBitBinding
                || binding.ValueByteOffset != 0 || binding.PhysicalUnitCountOverride != 0
                || binding.ValueByteCountOverride != 0 || binding.Address.UnitIndex < frame.Address.UnitIndex
                || checked(binding.Address.UnitIndex + binding.PhysicalUnitCount)
                    > checked(frame.Address.UnitIndex + frame.PhysicalUnitCount))
                throw new ArgumentException("Field must be a writable unit view contained in its owning block.", nameof(definition));
            int scalarBytes = binding.FixedScalarBytes;
            if (scalarBytes != 0 && (binding.LogicalByteCount != scalarBytes || binding.Layout.PhysicalByteCount != scalarBytes))
                throw new ArgumentException("Scalar field extent does not match its CLR value.", nameof(definition));
            Owner = owner; Definition = definition;
            _offset = checked((int)(binding.Address.UnitIndex - frame.Address.UnitIndex)
                * (frame.Layout.NativeUnitBits / 8));
        }
        /// <summary>Owner value within the owning register, layout or provider contract.</summary>
        public RegisterOutputBlock Owner { get; }
        /// <summary>Immutable semantic identity, wire binding and access permissions.</summary>
        public RegisterDefinition<T> Definition { get; }

        /// <summary>Encodes into an exact local frame, preserving adjacent numeric slices. No staging or I/O occurs.</summary>
        public void Write(Span<byte> payload, T value)
        {
            if (payload.Length != Owner.ByteCount) throw new ArgumentException("Field requires its exact owner frame.", nameof(payload));
            ArgumentNullException.ThrowIfNull(value);
            var binding = Definition.Binding;
            if (value is string text && (text.Length > binding.LogicalByteCount || text.Any(c => c > 127)))
                throw new ArgumentException("ASCII field requires bounded ASCII text.", nameof(value));
            if (value is byte[] bytes && bytes.Length != binding.LogicalByteCount)
                throw new ArgumentException("Binary field requires exact bytes.", nameof(value));
            if (value is float real && !float.IsFinite(real) || value is double wide && !double.IsFinite(wide))
                throw new ArgumentException("Non-finite field values cannot be published.", nameof(value));
            // Encode before touching the caller's frame, so a rejected value cannot corrupt its baseline.
            int count = binding.Layout.PhysicalByteCount;
            Span<byte> encoded = count <= 256 ? stackalloc byte[count] : new byte[count];
            encoded.Clear();
            RegWeave.Codecs.RegisterCodec.Encode(binding, value, encoded);
            var target = payload.Slice(_offset, count);
            if (!binding.IsUInt16Slice) encoded.CopyTo(target);
            else
            {
                Span<byte> mask = stackalloc byte[2];
                RegWeave.Codecs.RegisterCodec.Encode(binding with { ValueBitOffset = -1, ValueBitCount = 0 },
                    checked((ushort)(((1u << binding.ValueBitCount) - 1) << binding.ValueBitOffset)), mask);
                for (int i = 0; i < 2; i++) target[i] = (byte)((target[i] & ~mask[i]) | (encoded[i] & mask[i]));
            }
        }
    }

    /// <summary>Creates a typed local field view; exclusive transport ownership stays with this block.</summary>
    /// <summary>Waits for confirmed transport delivery before a protocol owner asserts its request or acknowledgement.</summary>
    public void CommitConfirmed(CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();
        var desired=ReadDesired();
        if(!desired.HasValue) throw new InvalidOperationException("Stage a block payload before committing.");
        var receipt=CommitAsync(token).GetAwaiter().GetResult();
        if(!receipt.IsFinal || receipt.Outcome!=RegisterCommitOutcome.TransportSucceeded)
            throw new InvalidOperationException("Payload was not confirmed transferred; its request/ACK must not be asserted.");
    }

    /// <summary>Creates  Field using validated native addressing and explicit value representation.</summary>
    public Field<T> CreateField<T>(RegisterDefinition<T> definition) => new(this, definition);

    /// <summary>Creates an exact local payload, optionally preserving a previously confirmed frame.</summary>
    public byte[] CreatePayload(ReadOnlySpan<byte> baseline = default)
    {
        if (!baseline.IsEmpty && baseline.Length != ByteCount)
            throw new ArgumentException("Baseline requires the exact owner frame.", nameof(baseline));
        return baseline.IsEmpty ? new byte[ByteCount] : baseline.ToArray();
    }
    private readonly object _gate = new();
    private readonly ControllerRuntime _runtime;
    private readonly RegisterAreaDescriptor _descriptor;
    private readonly byte[] _mask;
    private byte[]? _desired;
    private long _revision, _transferred, _attempted, _stagedEpoch;
    private bool _inFlight;
    private RegisterCommitResult _last;

    internal RegisterOutputBlock(ControllerRuntime runtime, RegisterDefinition<byte[]> definition,
        RegisterAreaDescriptor descriptor, byte[] mask)
    {
        _runtime = runtime; Definition = definition; _descriptor = descriptor; _mask = mask;
        _last = new(runtime.EndpointInstanceId, definition.Id, 0, Range, RegisterCommitOutcome.NotAttempted, 0,
            new(IoStatus.Busy, Message: "No block commit submitted."), true, null);
    }
    /// <summary>Immutable semantic identity, wire binding and access permissions.</summary>
    public RegisterDefinition<byte[]> Definition { get; }
    /// <summary>Byte Count value within the owning register, layout or provider contract.</summary>
    public int ByteCount => _mask.Length;
    /// <summary>Range operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public RegisterRange Range => new(Definition.Binding.Address.Area, Definition.Binding.Address.UnitIndex,
        Definition.Binding.PhysicalUnitCount);
    RegisterBinding IOutputDelivery.Binding => Definition.Binding;
    RegisterAreaDescriptor IOutputDelivery.Descriptor => _descriptor;
    ReadOnlyMemory<byte> IOutputDelivery.Mask => _mask;
    bool IOutputDelivery.TryCapture(out OutputWriteCapture capture) { capture = default; return false; }
    void IOutputDelivery.Complete(OutputWriteCapture capture, OutputTransferOutcome outcome, IoResult result)
        => throw new InvalidOperationException("Blocks require explicit commits.");

    /// <summary>Capture Stage Epoch operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public OutputEpoch CaptureStageEpoch() => new(_runtime.EndpointInstanceId,_runtime.BeginOutputStage());
    /// <summary>Accepts desired intent and returns its revision; staging does not confirm transport or controller acknowledgement.</summary>
    public SignalStageResult Stage(ReadOnlySpan<byte> wireBytes) => StageCore(wireBytes,null);
    /// <summary>Accepts desired intent and returns its revision; staging does not confirm transport or controller acknowledgement.</summary>
    public SignalStageResult Stage(ReadOnlySpan<byte> wireBytes,OutputEpoch expectedEpoch) => StageCore(wireBytes,expectedEpoch);
    private SignalStageResult StageCore(ReadOnlySpan<byte> wireBytes,OutputEpoch? expectedEpoch)
    {
        long epoch=_runtime.BeginOutputStage();
        if(expectedEpoch is { } expected && (expected.EndpointInstanceId!=_runtime.EndpointInstanceId || expected.Value!=epoch))
            throw new InvalidOperationException("Block staging eligibility changed.");
        if (wireBytes.Length != ByteCount) throw new ArgumentException("Block payload must have its exact physical wire length.", nameof(wireBytes));
        byte[] owned = wireBytes.ToArray();
        lock (_gate)
        {
            long revision = checked(_revision + 1);
            _desired = owned; _revision = revision; _stagedEpoch=epoch;
            return new(_runtime.EndpointInstanceId, Definition.Id, revision, StageAcceptance.Staged);
        }
    }
    /// <summary>Reads or copies read desired within the declared range and owning publication domain.</summary>
    public RegisterBlockDesired ReadDesired()
    {
        _runtime.EnsureOutputLifetime();
        lock (_gate) return new(_desired is not null, _revision, _transferred,
            _desired is not null && _revision != _transferred, _inFlight, _last);
    }
    /// <summary>Reads or copies copy desired bytes within the declared range and owning publication domain.</summary>
    public byte[]? CopyDesiredBytes()
    { _runtime.EnsureOutputLifetime(); lock (_gate) return _desired?.ToArray(); }

    /// <summary>Captures this revision once. Restage explicitly before any repeat, including after uncertainty.</summary>
    public Task<RegisterCommitResult> CommitAsync(CancellationToken cancellationToken = default)
    {
        _runtime.EnsureOutputLifetime();
        long currentEpoch=_runtime.BeginOutputStage();
        byte[] captured; long revision,epoch;
        lock (_gate)
        {
            if (_desired is null) throw new InvalidOperationException("Stage an explicit block payload before committing.");
            if(_stagedEpoch!=currentEpoch) throw new InvalidOperationException("Block eligibility changed; restage explicitly.");
            if (_inFlight) throw new InvalidOperationException("A block commit is still executing; wait for its final result.");
            if (_attempted == _revision) throw new InvalidOperationException("This revision was already submitted; restage explicitly before another attempt.");
            captured = _desired; revision = _revision; epoch=_stagedEpoch; _attempted = revision; _inFlight = true;
            _last = new(_runtime.EndpointInstanceId, Definition.Id, revision, Range, RegisterCommitOutcome.NotAttempted,
                0, new(IoStatus.Busy, Message: "Commit submitted."), false, null);
        }
        return _runtime.CommitBlockAsync(this, captured, revision, epoch, cancellationToken);
    }
    internal void Record(RegisterCommitResult result)
    {
        lock (_gate)
        {
            if (result.Revision < _last.Revision) return;
            // A caller deadline snapshot must never overwrite a racing worker's final result.
            if (_last.Revision == result.Revision && _last.IsFinal && !result.IsFinal) return;
            _last = result;
            if (result.IsFinal)
            {
                _inFlight = false;
                if (result.Outcome == RegisterCommitOutcome.TransportSucceeded) _transferred = result.Revision;
            }
        }
    }
}
