#nullable enable
using System;
using RegWeave.Core;

namespace RegWeave.Examples.PowerPmac;

/// <summary>Maps Sys.*data element indices and typed overlays to byte-addressed user memory.</summary>
[CLSCompliant(false)]
public static class PowerPmacBindings
{
    /// <summary>CData Byte operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding CDataByte(int index, string? name = null, string? description = null)
        => WithMetadata(ByteBinding(PowerPmacAreas.CData(index), BuiltInValueTypes.UInt8), name, description);

    /// <summary>CData SByte operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding CDataSByte(int index, string? name = null, string? description = null)
        => WithMetadata(ByteBinding(PowerPmacAreas.CData(index), BuiltInValueTypes.Int8), name, description);

    /// <summary>CData Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding CDataBit(int index, int bitIndex, string? name = null, string? description = null)
        => WithMetadata(BitBinding(PowerPmacAreas.CData(index), bitIndex, 8, 1), name, description);

    /// <summary>User Bytes operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding UserBytes(int byteIndex, int byteCount, string? name = null, string? description = null)
        => WithMetadata(ByteBlock(PowerPmacAreas.UserMemory, byteIndex, byteCount, BuiltInValueTypes.Bytes), name, description);

    /// <summary>CData Ascii operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding CDataAscii(int byteIndex, int byteCapacity, string? name = null, string? description = null)
        => WithMetadata(ByteBlock(PowerPmacAreas.UserMemory, byteIndex, byteCapacity, BuiltInValueTypes.Ascii), name, description);

    /// <summary>Short operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding Short(int index, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(ScalarBinding(PowerPmacAreas.Short(index), BuiltInValueTypes.Int16, 16, 2, bigEndian), name, description);

    /// <summary>UShort operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding UShort(int index, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(ScalarBinding(PowerPmacAreas.Short(index), BuiltInValueTypes.UInt16, 16, 2, bigEndian), name, description);

    /// <summary>IData operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding IData(int index, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(ScalarBinding(PowerPmacAreas.IData(index), BuiltInValueTypes.Int32, 32, 4, bigEndian), name, description);

    /// <summary>Creates a contiguous block of legacy P registers, each represented by one 32-bit PMAC IData slot.</summary>
    public static RegisterBinding IntegerBlock(int index, int count, bool bigEndian = false, string? name = null, string? description = null)
    {
        if (index < 0) throw new ArgumentOutOfRangeException(nameof(index));
        if (count <= 0) throw new ArgumentOutOfRangeException(nameof(count));
        var binding = new RegisterBinding(
            new RegisterAddress(PowerPmacAreas.UserMemory, checked(index * 4L)),
            BuiltInValueTypes.Int32,
            new RegisterLayout(32, count, bigEndian ? ByteOrder.Big : ByteOrder.Little),
            -1, name, description)
        {
            PhysicalUnitCountOverride = checked(count * 4)
        };
        return binding;
    }

    /// <summary>UData operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding UData(int index, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(ScalarBinding(PowerPmacAreas.UData(index), BuiltInValueTypes.UInt32, 32, 4, bigEndian), name, description);

    /// <summary>FData operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding FData(int index, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(ScalarBinding(PowerPmacAreas.FData(index), BuiltInValueTypes.Real32, 32, 4, bigEndian), name, description);

    /// <summary>DData operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding DData(int index, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(ScalarBinding(PowerPmacAreas.DData(index), BuiltInValueTypes.Real64, 64, 8, bigEndian), name, description);

    /// <summary>IData Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding IDataBit(int index, int bitIndex, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(BitBinding(PowerPmacAreas.IData(index), bitIndex, 32, 4, bigEndian), name, description);

    /// <summary>UData Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding UDataBit(int index, int bitIndex, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(BitBinding(PowerPmacAreas.UData(index), bitIndex, 32, 4, bigEndian), name, description);

    /// <summary>FData Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding FDataBit(int index, int bitIndex, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(BitBinding(PowerPmacAreas.FData(index), bitIndex, 32, 4, bigEndian), name, description);

    /// <summary>DData Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding DDataBit(int index, int bitIndex, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(BitBinding(PowerPmacAreas.DData(index), bitIndex, 64, 8, bigEndian), name, description);

    /// <summary>Short Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding ShortBit(int index, int bitIndex, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(BitBinding(PowerPmacAreas.Short(index), bitIndex, 16, 2, bigEndian), name, description);

    /// <summary>UShort Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding UShortBit(int index, int bitIndex, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(BitBinding(PowerPmacAreas.Short(index), bitIndex, 16, 2, bigEndian), name, description);

    /// <summary>Ascii operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterBinding Ascii(int byteIndex, int byteCapacity, string? name = null, string? description = null)
        => WithMetadata(ByteBlock(PowerPmacAreas.UserMemory, byteIndex, byteCapacity, BuiltInValueTypes.Ascii), name, description);

    /// <summary>Encodes the six 16-bit fields Year, Month, Day, Hour, Minute, Second.</summary>
    public static RegisterBinding DateTime16(int byteIndex, bool bigEndian = false, string? name = null, string? description = null)
        => WithMetadata(new RegisterBinding(
            new RegisterAddress(PowerPmacAreas.UserMemory, byteIndex),
            BuiltInValueTypes.DateTime,
            new RegisterLayout(16, 6, bigEndian ? ByteOrder.Big : ByteOrder.Little, UnitOrder.LowUnitFirst),
            -1)
        {
            PhysicalUnitCountOverride = 12
        }, name, description);

    private static RegisterBinding ByteBinding(RegisterAddress address, RegisterValueTypeId type)
        => new(address, type, new RegisterLayout(8, 1), -1);

    private static RegisterBinding ByteBlock(RegisterAreaId area, int byteIndex, int byteCount, RegisterValueTypeId type)
    {
        if (byteIndex < 0) throw new ArgumentOutOfRangeException(nameof(byteIndex));
        if (byteCount <= 0) throw new ArgumentOutOfRangeException(nameof(byteCount));
        return new RegisterBinding(
            new RegisterAddress(area, byteIndex),
            type,
            new RegisterLayout(8, byteCount, ByteOrder.Little, UnitOrder.LowUnitFirst));
    }

    private static RegisterBinding ScalarBinding(RegisterAddress address, RegisterValueTypeId type, int semanticBits, int physicalBytes, bool bigEndian)
        => new(
            address,
            type,
            new RegisterLayout(semanticBits, 1, bigEndian ? ByteOrder.Big : ByteOrder.Little, UnitOrder.LowUnitFirst),
            -1)
        {
            PhysicalUnitCountOverride = physicalBytes
        };

    private static RegisterBinding BitBinding(RegisterAddress address, int bitIndex, int semanticBits, int physicalBytes, bool bigEndian = false)
    {
        if (bitIndex < 0 || bitIndex >= semanticBits) throw new ArgumentOutOfRangeException(nameof(bitIndex));
        return new RegisterBinding(
            address,
            BuiltInValueTypes.Bit,
            new RegisterLayout(semanticBits, 1, bigEndian ? ByteOrder.Big : ByteOrder.Little, UnitOrder.LowUnitFirst),
            bitIndex)
        {
            PhysicalUnitCountOverride = physicalBytes
        };
    }

    private static RegisterBinding WithMetadata(RegisterBinding binding, string? name, string? description)
        => binding with { Name = name, Description = description };
}


/// <summary>Power Pmac Areas contract for typed register definition, transfer or endpoint composition.</summary>
[CLSCompliant(false)]
public static class PowerPmacAreas
{
    /// <summary>User Memory value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId UserMemory = "PowerPMAC.UserMemory";
    /// <summary>CData operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterAddress CData(int index) => new(UserMemory, index);
    /// <summary>Short operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterAddress Short(int index) => new(UserMemory, checked(index * 2L));
    /// <summary>IData operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterAddress IData(int index) => new(UserMemory, checked(index * 4L));
    /// <summary>UData operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterAddress UData(int index) => new(UserMemory, checked(index * 4L));
    /// <summary>FData operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterAddress FData(int index) => new(UserMemory, checked(index * 4L));
    /// <summary>DData operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterAddress DData(int index) => new(UserMemory, checked(index * 8L));
}
