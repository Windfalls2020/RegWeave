using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>
/// Composition and lifecycle of a controller endpoint backed by addressable process-image ranges.
/// Control modules use cached signals and owned outputs; native node endpoints use NodeSession.
/// </summary>
public interface IControllerDevice : ISignalBinder, IDisposable, IControllerEndpoint
{
    /// <summary>Display or semantic name within the owning catalogue.</summary>
    string Name { get; }
    /// <summary>Validated physical address-space descriptors for this endpoint.</summary>
    RegisterAreaCatalog Areas { get; }
    /// <summary>Advanced worker infrastructure; ordinary components should use typed signals.</summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Advanced)]
    ControllerRuntime Runtime { get; }
    /// <summary>Advanced shadow-state infrastructure; arbitrary mutation bypasses typed ownership and qualification contracts.</summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Advanced)]
    RegisterShadowStore Store { get; }
    /// <summary>Detached endpoint connection/recovery status.</summary>
    ConnectionHealthSnapshot Health { get; }
    /// <summary>Whether runtime connection status permits online operation; does not qualify every individual signal.</summary>
    bool IsConnected { get; }

    /// <summary>Creates a typed definition from the endpoint's native area geometry and representation defaults.</summary>
    RegisterDefinition<T> Define<T>(string id, RegisterAreaId area, long unitIndex,
        RegisterAccess? access = null, RegisterLayout? layout = null);

    /// <summary>Advanced immediate scan enrollment; prefer typed Input and one Seal for batched composition.</summary>
    void AddMonitor(RegisterMonitor monitor);
    /// <summary>Advanced batched scan enrollment; validates the whole set before publication.</summary>
    void AddMonitors(IEnumerable<RegisterMonitor> monitors);

    /// <summary>Publishes pending observations as one compiled scan plan and closes composition.</summary>
    void Seal();
    /// <summary>Starts the endpoint worker; use Health to distinguish startup admission from an online connection.</summary>
    int Start();
    /// <summary>Requests shutdown; zero means the worker stopped, minus one means it still owns the transport.</summary>
    int Stop();

    /// <summary>Defines a typed view over an area in its native address units, without starting I/O.</summary>
    RegisterBinding Bind(
        RegisterAreaId area,
        long unitIndex,
        RegisterValueTypeId valueType,
        RegisterLayout? layout = null,
        int bitIndex = -1,
        string? name = null,
        string? description = null,
        int asciiUnitCount = 0,
        int physicalUnitCountOverride = 0,
        int valueByteOffset = 0,
        int valueByteCountOverride = 0);

    /// <summary>Reads the declared physical units; complete transfer counts must be checked by the runtime.</summary>
    T Read<T>(RegisterBinding binding, ReadPolicy policy = ReadPolicy.Cached);
    /// <summary>Writes the declared physical units; success is transport completion, not controller acknowledgement.</summary>
    void Write<T>(RegisterBinding binding, T value, WritePolicy policy = WritePolicy.Stage);
    /// <summary>Reads or copies read bit within the declared range and owning publication domain.</summary>
    bool ReadBit(RegisterBinding binding, ReadPolicy policy = ReadPolicy.Cached);
    /// <summary>Write Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    void WriteBit(RegisterBinding binding, bool value, WritePolicy policy = WritePolicy.Stage);
}
