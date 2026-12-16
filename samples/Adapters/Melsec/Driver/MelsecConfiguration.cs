#nullable enable
using System;
using RegWeave.Core;

namespace RegWeave.Examples.Melsec;

/// <summary>Native device codes accepted by the MELSEC Data Link Library.</summary>
[CLSCompliant(false)]
public enum MelsecDeviceType
{
    /// <summary>Remote input relays.</summary>
    X = 1,
    /// <summary>Remote output relays.</summary>
    Y = 2,
    /// <summary>Link relays.</summary>
    B = 23,
    /// <summary>Link registers.</summary>
    W = 24,
    /// <summary>Remote output registers.</summary>
    Ww = 36,
    /// <summary>Remote input registers.</summary>
    Wr = 37
}

/// <summary>One board channel and destination route, shared by all its logical areas.</summary>
/// <param name="Channel">Installed board channel, as configured in the Mitsubishi utility.</param>
/// <param name="NetworkNumber">Destination network; zero selects the local network.</param>
/// <param name="StationNumber">Destination station; 255 selects the local station.</param>
/// <param name="MaxWordTransferBytes">Even byte limit for extended transfers, at most 1920.</param>
[CLSCompliant(false)]
public sealed record MelsecEndpoint(
    short Channel,
    int NetworkNumber = 0,
    int StationNumber = 255,
    int MaxWordTransferBytes = MelsecEndpoint.MaximumTransferBytes)
{
    /// <summary>Conservative byte limit used by the extended read/write functions.</summary>
    public const int MaximumTransferBytes = 1920;
    /// <summary>Number of 16-bit words in the conservative transfer limit.</summary>
    public const int MaximumTransferWords = MaximumTransferBytes / sizeof(short);

    internal void Validate()
    {
        if (Channel <= 0) throw new ArgumentOutOfRangeException(nameof(Channel));
        if (NetworkNumber < 0) throw new ArgumentOutOfRangeException(nameof(NetworkNumber));
        if (StationNumber is < 0 or > 255) throw new ArgumentOutOfRangeException(nameof(StationNumber));
        if (MaxWordTransferBytes is <= 0 or > MaximumTransferBytes || (MaxWordTransferBytes & 1) != 0)
            throw new ArgumentOutOfRangeException(nameof(MaxWordTransferBytes));
    }
}

/// <summary>Associates a logical area with a native device code or a read-only board LED view.</summary>
[CLSCompliant(false)]
public sealed record MelsecAreaConfig(RegisterAreaDescriptor Descriptor, MelsecDeviceType DeviceType, bool IsBoardLed = false)
{
    /// <summary>Declares a standard bit/word area and its native device code together.</summary>
    public static MelsecAreaConfig Create(MelsecDeviceType type, int capacity,
        int maximumTransferBytes = MelsecEndpoint.MaximumTransferBytes)
    {
        if (maximumTransferBytes is <= 0 or > MelsecEndpoint.MaximumTransferBytes || (maximumTransferBytes & 1) != 0)
            throw new ArgumentOutOfRangeException(nameof(maximumTransferBytes));
        RegisterAreaId id = type switch
        {
            MelsecDeviceType.X => MelsecAreas.X, MelsecDeviceType.Y => MelsecAreas.Y,
            MelsecDeviceType.B => MelsecAreas.B, MelsecDeviceType.W => MelsecAreas.W,
            MelsecDeviceType.Ww => MelsecAreas.Ww, MelsecDeviceType.Wr => MelsecAreas.Wr,
            _ => throw new ArgumentOutOfRangeException(nameof(type))
        };
        bool bitArea = type is MelsecDeviceType.X or MelsecDeviceType.Y or MelsecDeviceType.B;
        var descriptor = (bitArea ? RegisterAreaDescriptor.Bits(id, capacity) : RegisterAreaDescriptor.Words(id, capacity)) with
        {
            Access = type is MelsecDeviceType.X or MelsecDeviceType.Wr ? RegisterAccess.ReadOnly : RegisterAccess.ReadWrite,
            // Unaligned bit transfers include up to 15 leading bits in the native 16-bit frame.
            MaxReadUnits = bitArea ? maximumTransferBytes * 8 - 15 : maximumTransferBytes / sizeof(short),
            MaxWriteUnits = bitArea ? maximumTransferBytes * 8 - 15 : maximumTransferBytes / sizeof(short),
            Description = "CC-Link " + type + " area."
        };
        descriptor.Validate();
        return new(descriptor, type);
    }
}
