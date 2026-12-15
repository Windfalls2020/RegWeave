namespace RegWeave.Core;

/// <summary>Provider-neutral physical register transport contract.</summary>
public interface IRegisterTransport : IDisposable
{
    /// <summary>Provider-supported transfer features and physical request limits.</summary>
    RegisterTransportCapabilities Capabilities { get; }
    /// <summary>Explicit provider permission to force an otherwise application-read-only area during IO testing.</summary>
    bool SupportsDiagnosticWrite(RegisterAreaId area) => false;
    /// <summary>One-shot diagnostic transfer; the runtime must enforce test-mode admission.</summary>
    IoResult WriteDiagnostic(RegisterBinding binding, ReadOnlySpan<byte> source)
        => binding.Layout.NativeUnitBits == 1
            ? WriteBits(new(binding.Address.Area,binding.Address.UnitIndex,binding.PhysicalUnitCount),source)
            : Write(new(binding.Address.Area,binding.Address.UnitIndex,binding.PhysicalUnitCount),source);
    /// <summary>Opens the provider connection from its owning worker.</summary>
    IoResult Open();
    /// <summary>Closes the provider connection; cleanup failure must remain observable.</summary>
    IoResult Close();
    /// <summary>Tests provider connection health without asserting application control intent.</summary>
    IoResult Probe();
    /// <summary>Attempts provider recovery without automatically replaying non-idempotent commands.</summary>
    IoResult Recover();
    /// <summary>Reads the declared physical units; complete transfer counts must be checked by the runtime.</summary>
    IoResult Read(RegisterRange range, Span<byte> destination);
    /// <summary>Writes the declared physical units; success is transport completion, not controller acknowledgement.</summary>
    IoResult Write(RegisterRange range, ReadOnlySpan<byte> source);
    /// <summary>Reads a native bit range into packed bytes.</summary>
    IoResult ReadBits(RegisterBitRange range, Span<byte> packedDestination);
    /// <summary>Writes a packed native bit range according to provider atomicity and ownership limits.</summary>
    IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> packedSource);
}
