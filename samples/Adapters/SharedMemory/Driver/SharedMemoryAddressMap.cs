#nullable enable
using System;
using RegWeave.Core;

namespace RegWeave.Examples.SharedMemory;

/// <summary>Shared Memory Areas contract for typed register definition, transfer or endpoint composition.</summary>
[CLSCompliant(false)]
public static class SharedMemoryAreas
{
    /// <summary>Bytes value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId Bytes = "SharedMemory.Bytes";
}

/// <summary>
/// Binding helpers for byte-addressed shared memory. Lengths are bytes; no PLC word DataType is required.
/// </summary>
[CLSCompliant(false)]
public static class SharedMemoryBindings
{
    /// <summary>Bytes operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding Bytes(long byteIndex, int byteCount, string? name = null, string? description = null)
    {
        if (byteIndex < 0) throw new ArgumentOutOfRangeException(nameof(byteIndex));
        if (byteCount <= 0) throw new ArgumentOutOfRangeException(nameof(byteCount));
        return new RegisterBinding(
            new RegisterAddress(SharedMemoryAreas.Bytes, byteIndex),
            BuiltInValueTypes.Bytes,
            new RegisterLayout(8, byteCount),
            -1,
            name,
            description);
    }

    /// <summary>Ascii operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding Ascii(long byteIndex, int byteCount, string? name = null, string? description = null)
    {
        if (byteIndex < 0) throw new ArgumentOutOfRangeException(nameof(byteIndex));
        if (byteCount <= 0) throw new ArgumentOutOfRangeException(nameof(byteCount));
        return new RegisterBinding(
            new RegisterAddress(SharedMemoryAreas.Bytes, byteIndex),
            BuiltInValueTypes.Ascii,
            new RegisterLayout(8, byteCount),
            -1,
            name,
            description);
    }

    /// <summary>Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding Bit(long byteIndex, int bitIndex, string? name = null, string? description = null)
    {
        if (byteIndex < 0) throw new ArgumentOutOfRangeException(nameof(byteIndex));
        if (bitIndex is < 0 or > 7) throw new ArgumentOutOfRangeException(nameof(bitIndex));
        return new RegisterBinding(
            new RegisterAddress(SharedMemoryAreas.Bytes, byteIndex),
            BuiltInValueTypes.Bit,
            new RegisterLayout(8, 1),
            bitIndex,
            name,
            description);
    }

    /// <summary>Int16 operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding Int16(long byteIndex, string? name = null, string? description = null)
        => Scalar(byteIndex, BuiltInValueTypes.Int16, 16, 2, name, description);

    /// <summary>UInt16 operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding UInt16(long byteIndex, string? name = null, string? description = null)
        => Scalar(byteIndex, BuiltInValueTypes.UInt16, 16, 2, name, description);

    /// <summary>Int32 operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding Int32(long byteIndex, string? name = null, string? description = null)
        => Scalar(byteIndex, BuiltInValueTypes.Int32, 32, 4, name, description);

    /// <summary>UInt32 operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding UInt32(long byteIndex, string? name = null, string? description = null)
        => Scalar(byteIndex, BuiltInValueTypes.UInt32, 32, 4, name, description);

    private static RegisterBinding Scalar(long byteIndex, RegisterValueTypeId type, int bits, int bytes, string? name, string? description)
    {
        if (byteIndex < 0) throw new ArgumentOutOfRangeException(nameof(byteIndex));
        return new RegisterBinding(
            new RegisterAddress(SharedMemoryAreas.Bytes, byteIndex),
            type,
            new RegisterLayout(bits, 1),
            -1,
            name,
            description)
        {
            PhysicalUnitCountOverride = bytes
        };
    }
}
