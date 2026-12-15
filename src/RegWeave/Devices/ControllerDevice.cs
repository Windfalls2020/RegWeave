using RegWeave.Codecs;
using RegWeave.Core;
using RegWeave.Runtime;

namespace RegWeave.Devices;

/// <summary>Composes typed signals and owns one cyclic runtime over a range-addressed transport.</summary>
public partial class ControllerDevice : IControllerDevice
{
    private readonly RegisterAreaCatalog _catalog;
    private readonly ControllerRuntime _runtime;

    /// <summary>Creates an endpoint with the default worker limits; acquisition starts explicitly.</summary>
    public ControllerDevice(string name, RegisterAreaCatalog catalog, IRegisterTransport transport, TimeSpan? scanInterval = null)
        : this(name, catalog, transport, scanInterval, null) { }

    /// <summary>Creates an endpoint with explicit worker limits and freezes its physical area catalog.</summary>
    public ControllerDevice(string name, RegisterAreaCatalog catalog, IRegisterTransport transport,
        TimeSpan? scanInterval, ControllerRuntimeOptions? options)
    {
        Name = name ?? throw new ArgumentNullException(nameof(name));
        _catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
        _catalog.Freeze();
        _runtime = new ControllerRuntime(_catalog, transport, scanInterval, options: options);
    }

    /// <summary>Display or semantic name within the owning catalogue.</summary>
    public string Name { get; }
    /// <summary>Validated physical address-space descriptors for this endpoint.</summary>
    public RegisterAreaCatalog Areas => _catalog;
    /// <summary>Advanced worker infrastructure; ordinary components should use typed signals.</summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Advanced)]
    public ControllerRuntime Runtime => _runtime;
    /// <summary>Advanced shadow-state infrastructure; arbitrary mutation bypasses typed ownership and qualification contracts.</summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Advanced)]
    bool ISignalBinder.HasStarted => Runtime.HasStarted;

    /// <summary>Advanced register image storage.</summary>
    public RegisterShadowStore Store => _runtime.Store;
    /// <summary>Detached endpoint connection/recovery status.</summary>
    public ConnectionHealthSnapshot Health => _runtime.Health;
    /// <summary>Current endpoint state; signal and application readiness are separate.</summary>
    public ConnectionState State => _runtime.Health.State;
    /// <summary>Waits for endpoint access after startup without adding acquisition or canceling native work.</summary>
    public Task WaitForReadyAsync(CancellationToken cancellationToken = default) => _runtime.WaitForReadyAsync(cancellationToken);
    /// <summary>Whether the endpoint uses the in-memory provider.</summary>
    public bool IsSimulation => Runtime.IsSimulation;
    /// <summary>Sets simulated device feedback, including read-only inputs, without altering normal access permissions.</summary>
    public void SetSimulatedValue<T>(RegisterDefinition<T> definition, T value) => Runtime.SetSimulatedValue(definition, value);
    /// <summary>Whether runtime connection status permits online operation; does not qualify every individual signal.</summary>
    public bool IsConnected => _runtime.IsConnected;

    /// <summary>Advanced immediate scan enrollment; prefer typed Input and one Seal for batched composition.</summary>
    public void AddMonitor(RegisterMonitor monitor) => _runtime.AddMonitor(monitor);
    /// <summary>Advanced batched scan enrollment; validates the whole set before publication.</summary>
    public void AddMonitors(IEnumerable<RegisterMonitor> monitors) => _runtime.AddMonitors(monitors);
    /// <summary>Starts the endpoint worker; use Health to distinguish startup admission from an online connection.</summary>
    public int Start() { lock (_bindingGate) { Seal(); return _runtime.Start(); } }
    /// <summary>Requests shutdown; zero means the worker stopped, minus one means it still owns the transport.</summary>
    public int Stop() => _runtime.Stop();
    /// <summary>Admits endpoint startup without waiting for controller readiness; inspect Health.</summary>
    public Task StartAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (Start() != 0) throw new InvalidOperationException("The previous controller worker is still stopping; wait for shutdown before restarting.");
        return Task.CompletedTask;
    }
    /// <summary>Asynchronously stops the worker within the caller deadline; native calls retain ownership until completion.</summary>
    public Task StopAsync(CancellationToken cancellationToken = default) => _runtime.StopAsync(cancellationToken);
    /// <summary>Asynchronously releases endpoint resources; timed-out disposal can be awaited again.</summary>
    public ValueTask DisposeAsync() => _runtime.DisposeAsync();

    /// <summary>
    /// Reads a typed definition on the endpoint worker without enrolling a cyclic scan.
    /// Inspect the receipt for qualification, partial transfer and late completion.
    /// </summary>
    public Task<RegisterDirectReadReceipt<T>> ReadAsync<T>(RegisterDefinition<T> definition, CancellationToken cancellationToken = default)
        => _runtime.ReadDefinitionAsync(definition, cancellationToken);

    /// <summary>Reads the declared physical units; complete transfer counts must be checked by the runtime.</summary>
    public T Read<T>(RegisterBinding binding, ReadPolicy policy = ReadPolicy.Cached)
        => _runtime.Read<T>(binding, policy);

    /// <summary>Writes the declared physical units; success is transport completion, not controller acknowledgement.</summary>
    public void Write<T>(RegisterBinding binding, T value, WritePolicy policy = WritePolicy.Stage)
        => _runtime.Write(binding, value, policy);

    /// <summary>Reads or copies read bit within the declared range and owning publication domain.</summary>
    public bool ReadBit(RegisterBinding binding, ReadPolicy policy = ReadPolicy.Cached)
        => _runtime.ReadBit(binding, policy);

    /// <summary>Write Bit operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void WriteBit(RegisterBinding binding, bool value, WritePolicy policy = WritePolicy.Stage)
        => _runtime.WriteBit(binding, value, policy);

    /// <summary>Defines a typed view over an area in its native address units, without starting I/O.</summary>
    public RegisterBinding Bind(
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
        int valueByteCountOverride = 0)
    {
        var descriptor = _catalog[area];
        RegisterValueKind kind = ValueKind(valueType);

        if (valueType == BuiltInValueTypes.Bit)
        {
            if (descriptor.Addressing == RegisterAddressingMode.Bit && bitIndex >= 0)
                throw new ArgumentException("Native bit areas do not use a secondary bit index.", nameof(bitIndex));
            if (descriptor.Addressing == RegisterAddressingMode.Unit && bitIndex < 0)
                throw new ArgumentException("A bit index is required for a bit inside a register unit.", nameof(bitIndex));

            int requestedPhysicalUnits = physicalUnitCountOverride > 0 ? physicalUnitCountOverride : 1;
            RegisterLayout bitLayout = layout ?? new RegisterLayout(
                descriptor.Addressing == RegisterAddressingMode.Bit ? 1 : descriptor.NativeUnitBits,
                descriptor.Addressing == RegisterAddressingMode.Bit ? 1 : requestedPhysicalUnits,
                descriptor.ByteOrder,
                descriptor.UnitOrder,
                descriptor.BitOrder);

            if (descriptor.Addressing == RegisterAddressingMode.Unit && bitIndex >= descriptor.NativeUnitBits * requestedPhysicalUnits)
                throw new ArgumentOutOfRangeException(nameof(bitIndex));

            return new RegisterBinding(
                new RegisterAddress(area, unitIndex),
                valueType,
                bitLayout,
                bitIndex,
                name,
                description)
            {
                PhysicalUnitCountOverride = physicalUnitCountOverride,
                ValueByteOffset = valueByteOffset,
                ValueByteCountOverride = valueByteCountOverride
            };
        }

        if (descriptor.Addressing == RegisterAddressingMode.Bit)
            throw new NotSupportedException("Only BIT values can target native bit-addressed areas.");

        RegisterLayout actualLayout;
        int inferredPhysicalUnits = physicalUnitCountOverride;
        int inferredValueOffset = valueByteOffset;

        if (layout is not null)
        {
            actualLayout = layout.Value;
        }
        else if (valueType == BuiltInValueTypes.Ascii)
        {
            if (asciiUnitCount <= 0)
                throw new ArgumentOutOfRangeException(nameof(asciiUnitCount));
            actualLayout = new RegisterLayout(
                descriptor.NativeUnitBits,
                asciiUnitCount,
                descriptor.ByteOrder,
                descriptor.UnitOrder,
                descriptor.BitOrder);
        }
        else if (valueType == BuiltInValueTypes.Bytes)
        {
            if (asciiUnitCount <= 0)
                throw new ArgumentOutOfRangeException(nameof(asciiUnitCount));
            actualLayout = new RegisterLayout(8, asciiUnitCount, descriptor.ByteOrder, UnitOrder.LowUnitFirst, descriptor.BitOrder);
            inferredPhysicalUnits = physicalUnitCountOverride > 0
                ? physicalUnitCountOverride
                : checked((asciiUnitCount + descriptor.UnitBytes - 1) / descriptor.UnitBytes);
        }
        else
        {
            int logicalBytes = SemanticByteCount(kind);
            if (logicalBytes < descriptor.UnitBytes)
            {
                // A smaller semantic value lives inside one native storage unit. The semantic
                // codec operates on the logical width while the binding describes the full
                // physical unit and the byte slice containing the value.
                actualLayout = new RegisterLayout(
                    logicalBytes * 8,
                    1,
                    descriptor.ByteOrder,
                    UnitOrder.LowUnitFirst,
                    descriptor.BitOrder);
                inferredPhysicalUnits = physicalUnitCountOverride > 0 ? physicalUnitCountOverride : 1;
                if (valueByteOffset == 0 && descriptor.ByteOrder == ByteOrder.Big)
                    inferredValueOffset = checked(descriptor.UnitBytes - logicalBytes);
            }
            else
            {
                actualLayout = RegisterLayout.ForNative(descriptor, kind);
            }
        }

        var binding = new RegisterBinding(
            new RegisterAddress(area, unitIndex),
            valueType,
            actualLayout,
            -1,
            name,
            description)
        {
            PhysicalUnitCountOverride = inferredPhysicalUnits,
            ValueByteOffset = inferredValueOffset,
            ValueByteCountOverride = valueByteCountOverride
        };
        binding.ValidateAgainst(descriptor, forWrite: descriptor.Access == RegisterAccess.WriteOnly);
        return binding;
    }

    private static int SemanticByteCount(RegisterValueKind kind) => kind switch
    {
        RegisterValueKind.Int8 or RegisterValueKind.UInt8 => 1,
        RegisterValueKind.Int16 or RegisterValueKind.UInt16 => 2,
        RegisterValueKind.Int32 or RegisterValueKind.UInt32 or RegisterValueKind.Real32 => 4,
        RegisterValueKind.Int64 or RegisterValueKind.UInt64 or RegisterValueKind.Real64 => 8,
        RegisterValueKind.DateTime => 12,
        _ => throw new NotSupportedException($"Value kind '{kind}' requires an explicit layout.")
    };

    /// <summary>Value Kind operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static RegisterValueKind ValueKind(RegisterValueTypeId type) => type.Value switch
    {
        "BIT" => RegisterValueKind.Bit,
        "INT8" => RegisterValueKind.Int8,
        "UINT8" => RegisterValueKind.UInt8,
        "INT16" => RegisterValueKind.Int16,
        "UINT16" => RegisterValueKind.UInt16,
        "INT32" => RegisterValueKind.Int32,
        "UINT32" => RegisterValueKind.UInt32,
        "INT64" => RegisterValueKind.Int64,
        "UINT64" => RegisterValueKind.UInt64,
        "REAL32" => RegisterValueKind.Real32,
        "REAL64" => RegisterValueKind.Real64,
        "ASCII" => RegisterValueKind.Ascii,
        "BINARY" => RegisterValueKind.Bytes,
        "DATETIME" => RegisterValueKind.DateTime,
        _ => throw new NotSupportedException(type.Value)
    };

    /// <summary>Releases owned resources; native ownership cannot be revoked by a timeout.</summary>
    public void Dispose() => _runtime.Dispose();
}
