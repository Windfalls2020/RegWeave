namespace RegWeave.Core;

/// <summary>Opaque identifier for a physical register area.</summary>
public readonly record struct RegisterAreaId(string Value)
{
    /// <summary>To String operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public override string ToString() => Value;
    /// <summary>implicit operator Register Area Id operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static implicit operator RegisterAreaId(string value) => new(value);
}

/// <summary>Register Addressing Mode contract for typed register definition, transfer or endpoint composition.</summary>
public enum RegisterAddressingMode
{
    /// <summary>The address denotes a native storage unit such as byte, word or dword.</summary>
    Unit,
    /// <summary>The address denotes an individual native bit.</summary>
    Bit
}

/// <summary>Register Access contract for typed register definition, transfer or endpoint composition.</summary>
public enum RegisterAccess
{
    /// <summary>Read Only value within the owning register, layout or provider contract.</summary>
    ReadOnly,
    /// <summary>Write Only value within the owning register, layout or provider contract.</summary>
    WriteOnly,
    /// <summary>Read Write value within the owning register, layout or provider contract.</summary>
    ReadWrite
}

/// <summary>Register Consistency contract for typed register definition, transfer or endpoint composition.</summary>
public enum RegisterConsistency
{
    /// <summary>Unit Atomic value within the owning register, layout or provider contract.</summary>
    UnitAtomic,
    /// <summary>Block Atomic value within the owning register, layout or provider contract.</summary>
    BlockAtomic,
    /// <summary>Snapshot Required value within the owning register, layout or provider contract.</summary>
    SnapshotRequired,
    /// <summary>Handshake Required value within the owning register, layout or provider contract.</summary>
    HandshakeRequired,
    /// <summary>Best Effort value within the owning register, layout or provider contract.</summary>
    BestEffort
}

/// <summary>Byte significance order inside a native register unit.</summary>
public enum ByteOrder
{
    /// <summary>Little value within the owning register, layout or provider contract.</summary>
    Little,
    /// <summary>Big value within the owning register, layout or provider contract.</summary>
    Big
}

/// <summary>Native unit significance order for multiregister values.</summary>
public enum UnitOrder
{
    /// <summary>Low Unit First value within the owning register, layout or provider contract.</summary>
    LowUnitFirst,
    /// <summary>High Unit First value within the owning register, layout or provider contract.</summary>
    HighUnitFirst
}

/// <summary>Bit numbering convention within a native unit.</summary>
public enum BitOrder
{
    /// <summary>Least Significant Bit First value within the owning register, layout or provider contract.</summary>
    LeastSignificantBitFirst,
    /// <summary>Most Significant Bit First value within the owning register, layout or provider contract.</summary>
    MostSignificantBitFirst
}

/// <summary>Register Value Kind contract for typed register definition, transfer or endpoint composition.</summary>
public enum RegisterValueKind
{
    /// <summary>Bit value within the owning register, layout or provider contract.</summary>
    Bit,
    /// <summary>Int8 value within the owning register, layout or provider contract.</summary>
    Int8,
    /// <summary>UInt8 value within the owning register, layout or provider contract.</summary>
    UInt8,
    /// <summary>Int16 value within the owning register, layout or provider contract.</summary>
    Int16,
    /// <summary>UInt16 value within the owning register, layout or provider contract.</summary>
    UInt16,
    /// <summary>Int32 value within the owning register, layout or provider contract.</summary>
    Int32,
    /// <summary>UInt32 value within the owning register, layout or provider contract.</summary>
    UInt32,
    /// <summary>Int64 value within the owning register, layout or provider contract.</summary>
    Int64,
    /// <summary>UInt64 value within the owning register, layout or provider contract.</summary>
    UInt64,
    /// <summary>Real32 value within the owning register, layout or provider contract.</summary>
    Real32,
    /// <summary>Real64 value within the owning register, layout or provider contract.</summary>
    Real64,
    /// <summary>Ascii value within the owning register, layout or provider contract.</summary>
    Ascii,
    /// <summary>Bytes value within the owning register, layout or provider contract.</summary>
    Bytes,
    /// <summary>Date Time value within the owning register, layout or provider contract.</summary>
    DateTime
}

/// <summary>Extensible semantic value type identifier.</summary>
public readonly record struct RegisterValueTypeId(string Value)
{
    /// <summary>To String operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public override string ToString() => Value;
    /// <summary>implicit operator Register Value Type Id operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static implicit operator RegisterValueTypeId(string value) => new(value);
}

/// <summary>Built In Value Types contract for typed register definition, transfer or endpoint composition.</summary>
public static class BuiltInValueTypes
{
    /// <summary>Maps a supported CLR representation to its built-in wire type during composition.
    /// Application records require a bounded byte block and an injected payload codec.</summary>
    public static RegisterValueTypeId For<T>()
    {
        var type = typeof(T);
        if (type == typeof(bool)) return Bit;
        if (type == typeof(sbyte)) return Int8;
        if (type == typeof(byte)) return UInt8;
        if (type == typeof(short)) return Int16;
        if (type == typeof(ushort)) return UInt16;
        if (type == typeof(int)) return Int32;
        if (type == typeof(uint)) return UInt32;
        if (type == typeof(long)) return Int64;
        if (type == typeof(ulong)) return UInt64;
        if (type == typeof(float)) return Real32;
        if (type == typeof(double)) return Real64;
        if (type == typeof(string)) return Ascii;
        if (type == typeof(byte[])) return Bytes;
        if (type == typeof(System.DateTime)) return DateTime;
        throw new NotSupportedException($"{type.Name} requires a bounded byte block and an IPayloadCodec<T>.");
    }

    /// <summary>Bit value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId Bit = "BIT";
    /// <summary>Int8 value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId Int8 = "INT8";
    /// <summary>UInt8 value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId UInt8 = "UINT8";
    /// <summary>Int16 value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId Int16 = "INT16";
    /// <summary>UInt16 value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId UInt16 = "UINT16";
    /// <summary>Int32 value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId Int32 = "INT32";
    /// <summary>UInt32 value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId UInt32 = "UINT32";
    /// <summary>Int64 value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId Int64 = "INT64";
    /// <summary>UInt64 value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId UInt64 = "UINT64";
    /// <summary>Real32 value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId Real32 = "REAL32";
    /// <summary>Real64 value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId Real64 = "REAL64";
    /// <summary>Ascii value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId Ascii = "ASCII";
    /// <summary>Bytes value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId Bytes = "BINARY";
    /// <summary>Date Time value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterValueTypeId DateTime = "DATETIME";
}

/// <summary>Unit Index contract for typed register definition, transfer or endpoint composition.</summary>
public readonly record struct RegisterAddress(RegisterAreaId Area, long UnitIndex)
{
    /// <summary>To String operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public override string ToString() => $"{Area}:{UnitIndex}";
}

/// <summary>Bit offset within the declared physical register span.</summary>
public readonly record struct RegisterBitAddress(RegisterAreaId Area, long BitIndex)
{
    /// <summary>To String operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public override string ToString() => $"{Area}:{BitIndex}";
}

/// <summary>Number of native units in the physical range.</summary>
public readonly record struct RegisterRange(RegisterAreaId Area, long StartUnit, int UnitCount)
{
    /// <summary>Checked end of the physical range, excluding the last bound.</summary>
    public long EndExclusive => checked(StartUnit + UnitCount);
}

/// <summary>Bit Count contract for typed register definition, transfer or endpoint composition.</summary>
public readonly record struct RegisterBitRange(RegisterAreaId Area, long StartBit, int BitCount)
{
    /// <summary>Checked end of the physical range, excluding the last bound.</summary>
    public long EndExclusive => checked(StartBit + BitCount);
}

/// <summary>
/// Describes the encoding of one semantic value in its native storage units.
/// The native storage capacity is held separately on <see cref="RegisterBinding"/>.
/// </summary>
public readonly record struct RegisterLayout(
    int NativeUnitBits,
    int UnitCount,
    ByteOrder ByteOrder = ByteOrder.Little,
    UnitOrder UnitOrder = UnitOrder.LowUnitFirst,
    BitOrder BitOrder = BitOrder.LeastSignificantBitFirst)
{
    /// <summary>Byte width of one native physical unit.</summary>
    public int UnitBytes => checked(NativeUnitBits / 8);
    /// <summary>Physical Byte Count operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public int PhysicalByteCount => checked(UnitCount * UnitBytes);
    /// <summary>Is Valid value within the owning register, layout or provider contract.</summary>
    public bool IsValid => NativeUnitBits is 1 or 8 or 16 or 32 or 64 && UnitCount > 0;

    /// <summary>For Native operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterLayout ForNative(RegisterAreaDescriptor area, RegisterValueKind kind, int? unitCount = null)
    {
        if (area.Addressing == RegisterAddressingMode.Bit)
            return new RegisterLayout(1, 1, ByteOrder.Little, UnitOrder.LowUnitFirst, area.BitOrder);

        if (kind == RegisterValueKind.Bit)
            return new RegisterLayout(area.NativeUnitBits, 1, area.ByteOrder, area.UnitOrder, area.BitOrder);

        int requiredBytes = kind switch
        {
            RegisterValueKind.Int8 or RegisterValueKind.UInt8 => 1,
            RegisterValueKind.Int16 or RegisterValueKind.UInt16 => 2,
            RegisterValueKind.Int32 or RegisterValueKind.UInt32 or RegisterValueKind.Real32 => 4,
            RegisterValueKind.Int64 or RegisterValueKind.UInt64 or RegisterValueKind.Real64 => 8,
            RegisterValueKind.DateTime => 12,
            RegisterValueKind.Ascii or RegisterValueKind.Bytes => throw new InvalidOperationException($"{kind} requires an explicit unit count."),
            _ => throw new ArgumentOutOfRangeException(nameof(kind))
        };

        int count = unitCount ?? checked((requiredBytes + area.UnitBytes - 1) / area.UnitBytes);
        return new RegisterLayout(area.NativeUnitBits, count, area.ByteOrder, area.UnitOrder, area.BitOrder);
    }
}

/// <summary>Describes one physical register area.</summary>
public sealed record RegisterAreaDescriptor(
    RegisterAreaId Id,
    RegisterAddressingMode Addressing,
    int NativeUnitBits,
    long Capacity,
    RegisterAccess Access = RegisterAccess.ReadWrite,
    RegisterConsistency Consistency = RegisterConsistency.UnitAtomic,
    int MaxReadUnits = 125,
    int MaxWriteUnits = 123,
    bool SupportsNativeBitAccess = false,
    bool SupportsMaskWrite = false,
    ByteOrder ByteOrder = ByteOrder.Little,
    UnitOrder UnitOrder = UnitOrder.LowUnitFirst,
    BitOrder BitOrder = BitOrder.LeastSignificantBitFirst,
    string? Description = null)
{
    /// <summary>Declares native coils/relays. Capacity and transfer limits are measured in bits.</summary>
    public static RegisterAreaDescriptor Bits(RegisterAreaId id, long capacity)
        => new(id, RegisterAddressingMode.Bit, 1, capacity, SupportsNativeBitAccess: true);

    /// <summary>Declares 16-bit native words. Capacity and transfer limits are measured in words.</summary>
    public static RegisterAreaDescriptor Words(RegisterAreaId id, long capacity)
        => new(id, RegisterAddressingMode.Unit, 16, capacity);

    /// <summary>Declares a byte-addressed process image with best-effort peer consistency.</summary>
    public static RegisterAreaDescriptor Bytes(RegisterAreaId id, long capacity)
        => new(id, RegisterAddressingMode.Unit, 8, capacity, Consistency: RegisterConsistency.BestEffort,
            MaxReadUnits: 4096, MaxWriteUnits: 4096);

    /// <summary>Aligned boundary for cyclic read requests. Zero leaves requests unconstrained by
    /// address boundaries. A registration that spans a boundary is still published as one image.</summary>
    public int CyclicReadBoundaryUnits { get; init; }

    /// <summary>Optional stable identity shared by areas addressed to the same downstream route.
    /// Used only for cyclic read timeout backoff. Leave unset for independent read images.</summary>
    public RegisterAreaId? CyclicReadRetryGroup { get; init; }

    /// <summary>Size of one physical unit in bytes, or zero for a native bit area.</summary>
    public int UnitBytes => Addressing == RegisterAddressingMode.Bit ? 0 : checked(NativeUnitBits / 8);

    /// <summary>Declares one whole-node byte representation. Limits permit one complete value, not arbitrary partial-node writes. This does not assert controller-side atomicity.</summary>
    public static RegisterAreaDescriptor ForNode(RegisterAreaId id, int byteCount, RegisterAccess access = RegisterAccess.ReadWrite,
        ByteOrder byteOrder = ByteOrder.Little, UnitOrder unitOrder = UnitOrder.LowUnitFirst)
    {
        var area = new RegisterAreaDescriptor(id, RegisterAddressingMode.Unit, 8, byteCount, access,
            MaxReadUnits: byteCount, MaxWriteUnits: byteCount, ByteOrder: byteOrder, UnitOrder: unitOrder);
        area.Validate();
        return area;
    }

    /// <summary>Rejects unsupported geometry, access, bounds or representation before transfer.</summary>
    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(Id.Value)) throw new ArgumentException("Area id is required.", nameof(Id));
        if (!Enum.IsDefined(Addressing) || !Enum.IsDefined(Access) || !Enum.IsDefined(Consistency)
            || !Enum.IsDefined(ByteOrder) || !Enum.IsDefined(UnitOrder) || !Enum.IsDefined(BitOrder))
            throw new ArgumentException("Register area contains an undefined access, addressing or layout value.");
        if (Addressing == RegisterAddressingMode.Unit && NativeUnitBits is not (8 or 16 or 32 or 64))
            throw new ArgumentOutOfRangeException(nameof(NativeUnitBits));
        if (Addressing == RegisterAddressingMode.Bit && NativeUnitBits != 1)
            throw new ArgumentOutOfRangeException(nameof(NativeUnitBits));
        if (Capacity <= 0 || Capacity > int.MaxValue) throw new ArgumentOutOfRangeException(nameof(Capacity));
        long physicalBytes = Addressing == RegisterAddressingMode.Bit
            ? checked((Capacity + 7) / 8)
            : checked(Capacity * (NativeUnitBits / 8L));
        if (physicalBytes > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(Capacity), "The in-process shadow store cannot represent this area without exceeding the managed array limit.");
        if (MaxReadUnits <= 0 || MaxWriteUnits <= 0) throw new ArgumentOutOfRangeException();
        if (CyclicReadBoundaryUnits < 0) throw new ArgumentOutOfRangeException(nameof(CyclicReadBoundaryUnits));
        if (CyclicReadRetryGroup is { } group && string.IsNullOrWhiteSpace(group.Value))
            throw new ArgumentException("A read retry group requires a nonempty identity.", nameof(CyclicReadRetryGroup));
    }
}

/// <summary>
/// Binds a semantic value to a physical register location.
/// Layout describes the logical encoding; PhysicalUnitCountOverride describes how much physical storage is touched.
/// ValueByteOffset allows a smaller logical value to live inside a larger native unit.
/// </summary>
public sealed record RegisterBinding(
    RegisterAddress Address,
    RegisterValueTypeId ValueType,
    RegisterLayout Layout,
    int BitIndex = -1,
    string? Name = null,
    string? Description = null)
{
    /// <summary>Physical native-unit count when it differs from <see cref="RegisterLayout.UnitCount"/>.</summary>
    public int PhysicalUnitCountOverride { get; init; }

    /// <summary>Byte offset from the start of the physical span to the logical value.</summary>
    public int ValueByteOffset { get; init; }

    /// <summary>Optional logical byte-count override. Zero means infer from the semantic type/layout.</summary>
    public int ValueByteCountOverride { get; init; }
    /// <summary>Optional unsigned numeric slice within one 16-bit word (logical least-significant-bit numbering).</summary>
    public int ValueBitOffset { get; init; } = -1;
    /// <summary>Value Bit Count value within the owning register, layout or provider contract.</summary>
    public int ValueBitCount { get; init; }
    /// <summary>Is UInt16 Slice value within the owning register, layout or provider contract.</summary>
    public bool IsUInt16Slice => ValueBitCount > 0;

    /// <summary>Is Bit Binding value within the owning register, layout or provider contract.</summary>
    public bool IsBitBinding => ValueType == BuiltInValueTypes.Bit;

    /// <summary>Encoded semantic payload length in bytes.</summary>
    public int LogicalByteCount
    {
        get
        {
            if (IsBitBinding) return 0;
            if (ValueByteCountOverride > 0) return ValueByteCountOverride;
            return FixedScalarBytes is > 0 and var width ? width : Layout.PhysicalByteCount;
        }
    }

    internal int FixedScalarBytes => ValueType.Value switch
    {
        "INT8" or "UINT8" => 1,
        "INT16" or "UINT16" => 2,
        "INT32" or "UINT32" or "REAL32" => 4,
        "INT64" or "UINT64" or "REAL64" => 8,
        "DATETIME" => 12,
        _ => 0
    };

    /// <summary>Number of physical native units occupied, including any slice container.</summary>
    public int PhysicalUnitCount
        => PhysicalUnitCountOverride > 0 ? PhysicalUnitCountOverride : Layout.UnitCount;

    /// <summary>Get Physical Unit Count operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public int GetPhysicalUnitCount(RegisterAreaDescriptor area) => PhysicalUnitCount;

    /// <summary>Get Physical Byte Count operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public int GetPhysicalByteCount(RegisterAreaDescriptor area)
    {
        if (area.Addressing == RegisterAddressingMode.Bit)
            return (PhysicalUnitCount + 7) / 8;
        return checked(PhysicalUnitCount * area.UnitBytes);
    }

    /// <summary>Validates that this binding is structurally compatible with its physical register area.</summary>
    public void ValidateAgainst(RegisterAreaDescriptor area, bool forWrite = false)
    {
        ArgumentNullException.ThrowIfNull(area);
        if (Address.Area != area.Id)
            throw new ArgumentException("Binding area does not match the supplied descriptor.", nameof(area));
        if (Address.UnitIndex < 0 || Address.UnitIndex >= area.Capacity)
            throw new ArgumentOutOfRangeException(nameof(Address), "Register address is outside the configured area.");
        if (!Layout.IsValid)
            throw new ArgumentException("Invalid register layout.", nameof(Layout));
        if (forWrite && area.Access == RegisterAccess.ReadOnly)
            throw new InvalidOperationException($"Register area '{area.Id}' is read-only.");
        if (!forWrite && area.Access == RegisterAccess.WriteOnly)
            throw new InvalidOperationException($"Register area '{area.Id}' is write-only.");

        if (PhysicalUnitCountOverride < 0 || ValueByteCountOverride < 0)
            throw new ArgumentOutOfRangeException(nameof(PhysicalUnitCountOverride));
        if (PhysicalUnitCount <= 0 || checked(Address.UnitIndex + PhysicalUnitCount) > area.Capacity)
            throw new ArgumentOutOfRangeException(nameof(Address), "Binding exceeds the configured register area.");
        if (ValueByteCountOverride > 0 && FixedScalarBytes > 0 && ValueByteCountOverride != FixedScalarBytes)
            throw new ArgumentException("Explicit scalar extent differs from its wire type.", nameof(ValueByteCountOverride));
        if (ValueBitCount < 0 || ValueBitOffset < -1 || ValueBitCount == 0 && ValueBitOffset != -1)
            throw new ArgumentException("Invalid numeric bit slice.");
        if (IsUInt16Slice && (ValueType != BuiltInValueTypes.UInt16 || area.Addressing != RegisterAddressingMode.Unit
            || area.NativeUnitBits!=16 || Layout.PhysicalByteCount != 2 || LogicalByteCount != 2 || ValueBitOffset is < 0 or > 15 || ValueBitCount > 16 || ValueBitOffset + ValueBitCount > 16))
            throw new ArgumentException("Numeric bit slices require a UINT16 field and a valid range within one word.");

        if (area.Addressing == RegisterAddressingMode.Bit)
        {
            if (ValueType != BuiltInValueTypes.Bit)
                throw new NotSupportedException("Only BIT values can target a native bit-addressed area.");
            if (BitIndex >= 0)
                throw new ArgumentException("Native bit-addressed areas do not use BitIndex.", nameof(BitIndex));
            return;
        }

        int physicalUnits = PhysicalUnitCount;
        if (physicalUnits <= 0)
            throw new ArgumentOutOfRangeException(nameof(PhysicalUnitCountOverride));
        if (checked(Address.UnitIndex + physicalUnits) > area.Capacity)
            throw new ArgumentOutOfRangeException(nameof(Address), "Binding exceeds the configured register area.");
        if (ValueType == BuiltInValueTypes.Bit)
        {
            // A BIT binding may represent the bits of one native unit (for example W100.3)
            // or a larger logical scalar over several physical units (for example a bit in
            // a 32-bit PMAC Sys.Idata view backed by four byte-addressed units). The codec
            // layout therefore describes the logical bit container while the binding
            // separately describes the physical unit span.
            int physicalBitCapacity = checked(area.NativeUnitBits * physicalUnits);
            int logicalBitCapacity = checked(Layout.NativeUnitBits * Layout.UnitCount);
            if (BitIndex < 0 || BitIndex >= physicalBitCapacity)
                throw new ArgumentOutOfRangeException(nameof(BitIndex), $"BitIndex must be between 0 and {physicalBitCapacity - 1}.");
            if (Layout.NativeUnitBits * Layout.UnitCount < physicalBitCapacity)
                throw new ArgumentException("BIT binding layout cannot represent the configured physical bit span.", nameof(Layout));
            if (logicalBitCapacity > 64)
                throw new NotSupportedException("BIT bindings larger than 64 logical bits are not supported by the built-in codec.");
            if (ValueByteOffset != 0 || ValueByteCountOverride != 0)
                throw new ArgumentException("Byte slicing is not supported for BIT bindings.");
            return;
        }

        int physicalBytes = checked(physicalUnits * area.UnitBytes);
        if (ValueByteOffset < 0 || ValueByteOffset > physicalBytes - LogicalByteCount)
            throw new ArgumentOutOfRangeException(nameof(ValueByteOffset), "Logical value does not fit inside the physical binding span.");
    }
}

/// <summary>Read Policy contract for typed register definition, transfer or endpoint composition.</summary>
public enum ReadPolicy
{
    /// <summary>Reads the application-visible cached state: staged desired values override observed values.</summary>
    Cached,
    /// <summary>Reads the latest observed device state from the shadow store.</summary>
    Observed,
    /// <summary>Reads the currently staged desired state.</summary>
    Desired,
    /// <summary>Performs a direct physical-device read and refreshes the observed shadow state.</summary>
    Device
}

/// <summary>Write Policy contract for typed register definition, transfer or endpoint composition.</summary>
public enum WritePolicy
{
    /// <summary>Accepts desired intent and returns its revision; staging does not confirm transport or controller acknowledgement.</summary>
    Stage,
    /// <summary>Write Through value within the owning register, layout or provider contract.</summary>
    WriteThrough
}

/// <summary>Monitor Mode contract for typed register definition, transfer or endpoint composition.</summary>
public enum MonitorMode
{
    /// <summary>Cyclic Read value within the owning register, layout or provider contract.</summary>
    CyclicRead,
    /// <summary>Read Once value within the owning register, layout or provider contract.</summary>
    ReadOnce,
    /// <summary>Cyclic Write value within the owning register, layout or provider contract.</summary>
    CyclicWrite,
    /// <summary>Write Once value within the owning register, layout or provider contract.</summary>
    WriteOnce
}

/// <summary>Interval contract for typed register definition, transfer or endpoint composition.</summary>
public sealed record RegisterMonitor(RegisterBinding Binding, MonitorMode Mode, TimeSpan Interval);
