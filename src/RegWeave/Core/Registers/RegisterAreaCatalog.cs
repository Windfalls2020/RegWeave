using System.Collections.Frozen;

namespace RegWeave.Core;

/// <summary>Register Area Catalog contract for typed register definition, transfer or endpoint composition.</summary>
public sealed class RegisterAreaCatalog
{
    private readonly Dictionary<RegisterAreaId, RegisterAreaDescriptor> _mutable = new();
    private FrozenDictionary<RegisterAreaId, RegisterAreaDescriptor>? _frozen;

    /// <summary>Register operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void Register(RegisterAreaDescriptor descriptor)
    {
        ArgumentNullException.ThrowIfNull(descriptor);
        descriptor.Validate();
        if (_frozen is not null) throw new InvalidOperationException("Catalog is frozen.");
        if (_mutable.TryGetValue(descriptor.Id, out var existing) && existing != descriptor)
            throw new ArgumentException($"Register area '{descriptor.Id}' already has a different definition.", nameof(descriptor));
        _mutable[descriptor.Id] = descriptor;
    }

    /// <summary>Register Range operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void RegisterRange(IEnumerable<RegisterAreaDescriptor> descriptors)
    {
        ArgumentNullException.ThrowIfNull(descriptors);
        if (_frozen is not null) throw new InvalidOperationException("Catalog is frozen.");
        var candidate = new Dictionary<RegisterAreaId, RegisterAreaDescriptor>(_mutable);
        foreach (var descriptor in descriptors)
        {
            ArgumentNullException.ThrowIfNull(descriptor);
            descriptor.Validate();
            if (candidate.TryGetValue(descriptor.Id, out var existing) && existing != descriptor)
                throw new ArgumentException($"Register area '{descriptor.Id}' already has a different definition.", nameof(descriptors));
            candidate[descriptor.Id] = descriptor;
        }
        foreach (var descriptor in candidate.Values) _mutable[descriptor.Id] = descriptor;
    }

    /// <summary>Freeze operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void Freeze() => _frozen ??= _mutable.ToFrozenDictionary();

    /// <summary>this[Register Area Id] value within the owning register, layout or provider contract.</summary>
    public RegisterAreaDescriptor this[RegisterAreaId id]
        => _frozen is { } frozen ? frozen[id] : _mutable[id];

    /// <summary>Attempts Get without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryGet(RegisterAreaId id, out RegisterAreaDescriptor descriptor)
    {
        if (_frozen is not null) return _frozen.TryGetValue(id, out descriptor!);
        return _mutable.TryGetValue(id, out descriptor!);
    }

    /// <summary>Validated physical address-space descriptors for this endpoint.</summary>
    public IReadOnlyCollection<RegisterAreaDescriptor> Areas
        => _frozen is { } frozen ? frozen.Values : _mutable.Values;
}
