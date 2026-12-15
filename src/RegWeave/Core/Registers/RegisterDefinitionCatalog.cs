using System.IO;

namespace RegWeave.Core;

/// <summary>Immutable, device-free typed definitions and unambiguous model-specific aliases.</summary>
public sealed class RegisterDefinitionCatalog
{
    private readonly Dictionary<string, IRegisterDefinition> _lookup = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Register Definition Catalog operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public RegisterDefinitionCatalog(IEnumerable<IRegisterDefinition> definitions,
        IEnumerable<KeyValuePair<string, string>>? aliases = null)
    {
        ArgumentNullException.ThrowIfNull(definitions);
        var items = definitions.ToArray();
        if (items.Length == 0) throw new ArgumentException("A signal catalog cannot be empty.", nameof(definitions));
        foreach (var definition in items)
        {
            ArgumentNullException.ThrowIfNull(definition);
            if (!_lookup.TryAdd(definition.Id, definition))
                throw new ArgumentException($"Duplicate signal id '{definition.Id}'.", nameof(definitions));
        }
        // Resolve aliases against ids only, never against previously inserted aliases.
        var ids = new Dictionary<string, IRegisterDefinition>(_lookup, StringComparer.OrdinalIgnoreCase);
        if (aliases is not null)
            foreach (var alias in aliases)
            {
                ArgumentException.ThrowIfNullOrWhiteSpace(alias.Key);
                if (!ids.TryGetValue(alias.Value, out var definition))
                    throw new ArgumentException($"Alias '{alias.Key}' refers to undefined signal '{alias.Value}'.", nameof(aliases));
                if (_lookup.TryGetValue(alias.Key, out var existing) && !ReferenceEquals(existing, definition))
                    throw new ArgumentException($"Ambiguous signal alias '{alias.Key}'.", nameof(aliases));
                _lookup[alias.Key] = definition;
            }
        Definitions = Array.AsReadOnly(items);
    }

    /// <summary>Definitions value within the owning register, layout or provider contract.</summary>
    public IReadOnlyList<IRegisterDefinition> Definitions { get; }
    /// <summary>Get operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public IRegisterDefinition Get(string key) => _lookup.TryGetValue(key, out var definition)
        ? definition : throw new KeyNotFoundException($"Required signal '{key}' is not defined in the selected model.");
    /// <summary>Get operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public RegisterDefinition<T> Get<T>(string key) => Get(key) is RegisterDefinition<T> typed
        ? typed : throw new InvalidOperationException($"Signal '{key}' is not a {typeof(T).Name} signal.");
    /// <summary>Attempts Get without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryGet(string key, out IRegisterDefinition? definition) => _lookup.TryGetValue(key, out definition);
    /// <summary>Validate Against operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void ValidateAgainst(RegisterAreaCatalog areas)
    {
        ArgumentNullException.ThrowIfNull(areas);
        foreach (var definition in Definitions) definition.ValidateAgainst(areas);
    }

    /// <summary>Builds or validates one owned native-unit packet from non-overlapping field views.</summary>
    public static RegisterDefinition<byte[]> CreatePacket(string id, IEnumerable<IRegisterDefinition> fields,
        RegisterDefinition<byte[]>? ownedFrame=null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id);
        ArgumentNullException.ThrowIfNull(fields);
        var items=fields.Take(4097).ToArray();
        if(items.Length==0 || items.Length>4096) throw new InvalidDataException("A register packet requires a bounded set of exported fields.");
        if(items.Any(field=>field is null)) throw new ArgumentException("Null packet field.",nameof(fields));
        var names=new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        int unitBits=items[0].Binding.Layout.NativeUnitBits;
        var area=items[0].Binding.Address.Area;
        foreach(var field in items)
        {
            ArgumentNullException.ThrowIfNull(field);
            var b=field.Binding;
            b.ValidateAgainst(new RegisterAreaDescriptor(b.Address.Area,RegisterAddressingMode.Unit,b.Layout.NativeUnitBits,
                checked(b.Address.UnitIndex+b.PhysicalUnitCount)));
            if(string.IsNullOrWhiteSpace(field.Id) || !names.Add(field.Id)
                || field.Access==RegisterAccess.ReadOnly || b.Address.Area!=area
                || b.Layout.NativeUnitBits!=unitBits || unitBits is not (8 or 16 or 32 or 64) || b.BitIndex>=0 || b.ValueByteOffset!=0
                || b.PhysicalUnitCountOverride!=0 || b.ValueByteCountOverride!=0)
                throw new InvalidDataException("Invalid exported register packet field: "+field.Id);
        }
        if(items.Select(f=>f.Group).Distinct(StringComparer.Ordinal).Count()!=1)
            throw new InvalidDataException("A register packet cannot combine unrelated exported groups.");
        long start=items.Min(f=>f.Binding.Address.UnitIndex);
        long end=items.Max(f=>checked(f.Binding.Address.UnitIndex+f.Binding.PhysicalUnitCount));
        int units=checked((int)(end-start));
        if(units<=0 || units>131072) throw new InvalidDataException("Register packet exceeds bounded retained payload memory.");
        // A packet may contain disjoint numeric slices of one word, but never conflicting views.
        var occupied=new Dictionary<long,ulong>();
        foreach(var field in items)
        {
            var b=field.Binding;
            for(int offset=0;offset<b.PhysicalUnitCount;offset++)
            {
                long unit=checked(b.Address.UnitIndex+offset);
                ulong mask=b.IsUInt16Slice?((1UL<<b.ValueBitCount)-1)<<b.ValueBitOffset:(unitBits==64?ulong.MaxValue:(1UL<<unitBits)-1);
                if(occupied.TryGetValue(unit,out var previous) && (previous&mask)!=0)
                    throw new InvalidDataException("Register packet fields overlap: "+field.Id);
                occupied[unit]=previous|mask;
            }
        }
        var frame=ownedFrame??new RegisterDefinition<byte[]>(id,
            new RegisterBinding(new RegisterAddress(area,start),BuiltInValueTypes.Bytes,items[0].Binding.Layout with {UnitCount=units}),RegisterAccess.ReadWrite);
        if(frame.Access==RegisterAccess.ReadOnly || frame.Binding.Address.Area!=area
            || frame.Binding.Layout.NativeUnitBits!=unitBits || frame.Binding.BitIndex>=0 || frame.Binding.IsUInt16Slice
            || frame.Binding.ValueByteOffset!=0 || frame.Binding.ValueByteCountOverride!=0
            || frame.Binding.PhysicalUnitCountOverride!=0 || frame.Binding.PhysicalUnitCount>131072
            || frame.Binding.Address.UnitIndex>start
            || checked(frame.Binding.Address.UnitIndex+frame.Binding.PhysicalUnitCount)<end)
            throw new InvalidDataException("Register fields do not fit their exported owned packet.");
        frame.Binding.ValidateAgainst(new RegisterAreaDescriptor(frame.Binding.Address.Area,RegisterAddressingMode.Unit,unitBits,
            checked(frame.Binding.Address.UnitIndex+frame.Binding.PhysicalUnitCount)),forWrite:true);
        return frame;
    }

    /// <summary>Resolves a complete exported region as an owned byte payload, retaining native geometry.</summary>
    public RegisterDefinition<byte[]> GetPayload(string alias,string id,RegisterAccess access)
    {
        var source=Get(alias);
        if(source.Binding.Layout.NativeUnitBits is not (8 or 16 or 32 or 64)
            || source.Binding.BitIndex>=0 || source.Binding.IsUInt16Slice
            || source.Binding.ValueByteOffset!=0 || source.Binding.ValueByteCountOverride!=0
            || source.Binding.PhysicalUnitCountOverride!=0
            || source.Binding.PhysicalUnitCount>131072
            || source.ClrType!=typeof(byte[]) && source.ClrType!=typeof(string)
            || source.Access!=access)
            throw new InvalidDataException($"Invalid exported payload role {alias}.");
        source.Binding.ValidateAgainst(new RegisterAreaDescriptor(source.Binding.Address.Area,
            RegisterAddressingMode.Unit,source.Binding.Layout.NativeUnitBits,checked(source.Binding.Address.UnitIndex+source.Binding.PhysicalUnitCount)),forWrite:access!=RegisterAccess.ReadOnly);
        return new(id,source.Binding with {ValueType=BuiltInValueTypes.Bytes},access,source.DisplayName,source.Group);
    }

    /// <summary>Rejects overlapping whole-region definitions, independently of transport type.</summary>
    public static void ValidateDisjoint(IEnumerable<IRegisterDefinition> definitions)
    {
        ArgumentNullException.ThrowIfNull(definitions);
        IRegisterDefinition? previous=null;
        long previousEnd=0;
        foreach(var definition in definitions.OrderBy(d=>d.Binding.Address.Area.Value,StringComparer.Ordinal)
            .ThenBy(d=>d.Binding.Address.UnitIndex))
        {
            var b=definition.Binding; long end=checked(b.Address.UnitIndex+b.PhysicalUnitCount);
            if(previous!=null && previous.Binding.Address.Area==b.Address.Area && b.Address.UnitIndex<previousEnd)
                throw new InvalidDataException("Register regions overlap.");
            previous=definition; previousEnd=end;
        }
    }
}
