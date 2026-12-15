namespace RegWeave.Core;

/// <summary>
/// Provider-neutral lookup contract for generated semantic register definitions.
/// The schema contains immutable bindings only; it never owns or references a physical device.
/// </summary>
public interface IRegisterBindingSchema
{
    /// <summary>Attempts Get Binding without substituting a fabricated successful value; inspect the returned status.</summary>
    bool TryGetBinding(string key, out RegisterBinding binding);

    /// <summary>Get Binding operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    RegisterBinding? GetBinding(string key);
}
