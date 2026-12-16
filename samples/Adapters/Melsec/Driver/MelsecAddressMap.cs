#nullable enable
using System;
using RegWeave.Core;

namespace RegWeave.Examples.Melsec;

/// <summary>Logical CC-Link bit, word and local board-diagnostic area identities.</summary>
[CLSCompliant(false)]
public static class MelsecAreas
{
    /// <summary>X value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId X = "CCLink.X";
    /// <summary>Y value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId Y = "CCLink.Y";
    /// <summary>B value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId B = "CCLink.B";
    /// <summary>W value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId W = "CCLink.W";
    /// <summary>Ww value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId Ww = "CCLink.Ww";
    /// <summary>Wr value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId Wr = "CCLink.Wr";
    /// <summary>Board Led value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId BoardLed = "Melsec.BoardLed";
}

/// <summary>
/// Low-level native-area bindings for static schemas and block views.
/// Runtime scalar composition normally uses ControllerDevice.Define instead.
/// </summary>
[CLSCompliant(false)]
public static class MelsecBindings
{
    /// <summary>Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding Bit(RegisterAreaId area, long bitIndex, string? name = null, string? description = null)
        => WithMetadata(new RegisterBinding(
            new RegisterAddress(area, bitIndex),
            BuiltInValueTypes.Bit,
            new RegisterLayout(1, 1),
            -1), name, description);

    /// <summary>Bit Block operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding BitBlock(RegisterAreaId area, long startBit, int bitCount, string? name = null, string? description = null)
    {
        if (bitCount <= 0) throw new ArgumentOutOfRangeException(nameof(bitCount));
        return WithMetadata(new RegisterBinding(
            new RegisterAddress(area, startBit),
            BuiltInValueTypes.Bit,
            new RegisterLayout(1, bitCount),
            -1)
        {
            PhysicalUnitCountOverride = bitCount
        }, name, description);
    }

    /// <summary>Word Block operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding WordBlock(RegisterAreaId area, long startWord, int wordCount, string? name = null, string? description = null)
    {
        if (wordCount <= 0) throw new ArgumentOutOfRangeException(nameof(wordCount));
        return WithMetadata(new RegisterBinding(
            new RegisterAddress(area, startWord),
            BuiltInValueTypes.Int16,
            new RegisterLayout(16, wordCount)), name, description);
    }

    /// <summary>Int16 operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding Int16(RegisterAreaId area, long wordIndex, string? name = null, string? description = null)
        => WithMetadata(new RegisterBinding(
            new RegisterAddress(area, wordIndex),
            BuiltInValueTypes.Int16,
            new RegisterLayout(16, 1)), name, description);

    /// <summary>UInt16 operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding UInt16(RegisterAreaId area, long wordIndex, string? name = null, string? description = null)
        => WithMetadata(new RegisterBinding(
            new RegisterAddress(area, wordIndex),
            BuiltInValueTypes.UInt16,
            new RegisterLayout(16, 1)), name, description);

    /// <summary>Int32 operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding Int32(RegisterAreaId area, long wordIndex, string? name = null, string? description = null)
        => WithMetadata(new RegisterBinding(
            new RegisterAddress(area, wordIndex),
            BuiltInValueTypes.Int32,
            new RegisterLayout(32, 1))
        {
            PhysicalUnitCountOverride = 2
        }, name, description);

    /// <summary>Int32 Block operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding Int32Block(RegisterAreaId area, long startWord, int count, string? name = null, string? description = null)
    {
        if (count <= 0) throw new ArgumentOutOfRangeException(nameof(count));
        return WithMetadata(new RegisterBinding(
            new RegisterAddress(area, startWord),
            BuiltInValueTypes.Int32,
            new RegisterLayout(32, count))
        {
            PhysicalUnitCountOverride = checked(count * 2)
        }, name, description);
    }

    private static RegisterBinding WithMetadata(RegisterBinding binding, string? name, string? description)
        => binding with { Name = name, Description = description };
}
