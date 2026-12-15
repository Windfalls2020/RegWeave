namespace RegWeave.Core;

/// <summary>Non-generic schema metadata; it owns no device or mutable cache.</summary>
public interface IRegisterDefinition
{
    /// <summary>Id value within the owning register, layout or provider contract.</summary>
    string Id { get; }
    /// <summary>Display Name value within the owning register, layout or provider contract.</summary>
    string DisplayName { get; }
    /// <summary>Group value within the owning register, layout or provider contract.</summary>
    string? Group { get; }
    /// <summary>Clr Type value within the owning register, layout or provider contract.</summary>
    Type ClrType { get; }
    /// <summary>Physical addressing and value representation; lengths and indices use the declared native units.</summary>
    RegisterBinding Binding { get; }
    /// <summary>Declared read/write permission checked during composition and access.</summary>
    RegisterAccess Access { get; }
    /// <summary>Validate Against operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    void ValidateAgainst(RegisterAreaCatalog catalog);
}

/// <summary>
/// Immutable typed definition (API-01/02, AD-02). Binding does not start I/O.
/// Built-in values bind directly. Application payloads bind BINARY byte blocks and compose IPayloadCodec through Map/StagePayload.
/// </summary>
public sealed class RegisterDefinition<T> : IRegisterDefinition
{
    /// <summary>Register Definition operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public RegisterDefinition(string id, RegisterBinding binding, RegisterAccess access,
        string? displayName = null, string? group = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id);
        ArgumentNullException.ThrowIfNull(binding);
        if (!Enum.IsDefined(access)) throw new ArgumentOutOfRangeException(nameof(access));
        if (BuiltInClrType(binding.ValueType) != typeof(T))
            throw new ArgumentException($"Signal '{id}': {binding.ValueType} is not {typeof(T).Name}.", nameof(binding));
        Id = id;
        Binding = binding;
        Access = access;
        DisplayName = displayName ?? binding.Description ?? binding.Name ?? id;
        Group = group;
    }

    /// <summary>Id value within the owning register, layout or provider contract.</summary>
    public string Id { get; }
    /// <summary>Display Name value within the owning register, layout or provider contract.</summary>
    public string DisplayName { get; }
    /// <summary>Group value within the owning register, layout or provider contract.</summary>
    public string? Group { get; }
    /// <summary>Clr Type operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public Type ClrType => typeof(T);
    /// <summary>Physical addressing and value representation; lengths and indices use the declared native units.</summary>
    public RegisterBinding Binding { get; }
    /// <summary>Declared read/write permission checked during composition and access.</summary>
    public RegisterAccess Access { get; }

    /// <summary>Projects a raw representation bit from a full scalar view, preserving wire ordering and access.</summary>
    public RegisterDefinition<bool> Bit(int bit)
    {
        int bytes = Binding.Layout.PhysicalByteCount;
        if (Binding.IsBitBinding || Binding.ValueType == BuiltInValueTypes.Ascii || Binding.ValueType == BuiltInValueTypes.Bytes
            || Binding.ValueType == BuiltInValueTypes.DateTime || bytes is < 1 or > 8
            || Binding.ValueByteOffset != 0 || Binding.ValueByteCountOverride != 0)
            throw new NotSupportedException("Bit projection requires an 8/16/32/64-bit scalar definition.");
        if ((uint)bit >= (uint)(Binding.IsUInt16Slice ? Binding.ValueBitCount : Binding.LogicalByteCount * 8)) throw new ArgumentOutOfRangeException(nameof(bit));
        int wireBit = Binding.IsUInt16Slice ? Binding.ValueBitOffset + bit : bit;
        // Numeric slices use logical least-significant-bit numbering, independent of raw BIT numbering.
        if (Binding.IsUInt16Slice && Binding.Layout.BitOrder == BitOrder.MostSignificantBitFirst)
            wireBit = wireBit / 8 * 8 + 7 - wireBit % 8;
        return new RegisterDefinition<bool>(Id + ".Bit" + bit,
            Binding with { ValueType = BuiltInValueTypes.Bit, BitIndex = wireBit, ValueBitOffset = -1, ValueBitCount = 0 },
            Access, DisplayName, Group);
    }

    /// <summary>Validate Against operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void ValidateAgainst(RegisterAreaCatalog catalog)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        if (!catalog.TryGet(Binding.Address.Area, out var area))
            throw new KeyNotFoundException($"Signal '{Id}': area '{Binding.Address.Area}' is not registered.");
        if (Access != RegisterAccess.WriteOnly) Binding.ValidateAgainst(area);
        if (Access != RegisterAccess.ReadOnly) Binding.ValidateAgainst(area, forWrite: true);
    }

    private static Type BuiltInClrType(RegisterValueTypeId valueType) => valueType.Value switch
    {
        "BIT" => typeof(bool), "INT8" => typeof(sbyte), "UINT8" => typeof(byte),
        "INT16" => typeof(short), "UINT16" => typeof(ushort),
        "INT32" => typeof(int), "UINT32" => typeof(uint),
        "INT64" => typeof(long), "UINT64" => typeof(ulong),
        "REAL32" => typeof(float), "REAL64" => typeof(double),
        "ASCII" => typeof(string), "BINARY" => typeof(byte[]), "DATETIME" => typeof(DateTime),
        _ => throw new NotSupportedException($"Value type '{valueType}' is not built in. Bind a BINARY byte block and use Map/StagePayload with an IPayloadCodec<T>.")
    };
}
