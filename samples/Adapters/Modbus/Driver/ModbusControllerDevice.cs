#nullable enable
using System;
using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Runtime;
using RegWeave.Transports;
using System.Collections.Generic;
using System.Linq;

namespace RegWeave.Examples.Modbus;

/// <summary>Composes Modbus tables and unit routing over TCP, RTU or an in-memory process image.</summary>
[CLSCompliant(false)]
public sealed class ModbusControllerDevice : ControllerDevice
{
    private ModbusControllerDevice(string name, RegisterAreaCatalog catalog, IRegisterTransport transport, TimeSpan? scanInterval, ControllerRuntimeOptions? options)
        : base(name, catalog, transport, scanInterval, options) { }


    /// <summary>Creates an RTU endpoint with standard bit/register tables and bounded serial requests.</summary>
    public static ModbusControllerDevice CreateRtu(
        string name,
        ModbusRtuEndpoint endpoint,
        int bitCapacity = 65536,
        int registerCapacity = 65536,
        TimeSpan? scanInterval = null,
        bool simulation = false,
        ControllerRuntimeOptions? options = null)
        => CreateRtu(name, endpoint, CreateDefaultAreas(bitCapacity, registerCapacity), scanInterval, simulation, options);

    /// <summary>Creates a TCP endpoint with standard bit/register tables and bounded connection and request deadlines.</summary>
    public static ModbusControllerDevice CreateTcp(
        string name,
        ModbusTcpEndpoint endpoint,
        int bitCapacity = 65536,
        int registerCapacity = 65536,
        TimeSpan? scanInterval = null,
        bool simulation = false,
        ControllerRuntimeOptions? options = null)
        => CreateTcp(name, endpoint, CreateDefaultAreas(bitCapacity, registerCapacity), scanInterval, simulation, options);

    /// <summary>Creates a Modbus device from an explicit area map.
    /// Use this overload when one TCP/RTU transport serves multiple slave IDs; each logical area
    /// receives its own <see cref="ModbusAreaConfig.UnitId"/> and therefore remains independently addressable.
    /// </summary>
    public static ModbusControllerDevice CreateTcp(
        string name,
        ModbusTcpEndpoint endpoint,
        IEnumerable<ModbusAreaConfig> areas,
        TimeSpan? scanInterval = null,
        bool simulation = false,
        ControllerRuntimeOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        endpoint.Validate();
        ArgumentNullException.ThrowIfNull(areas);
        var areaList = areas.ToArray();
        if (areaList.Length == 0) throw new ArgumentException("At least one Modbus area is required.", nameof(areas));
        var catalog = CreateCatalog(areaList);
        IRegisterTransport transport = simulation ? new InMemoryRegisterTransport(catalog) : new ModbusTransport(endpoint, areaList);
        return new ModbusControllerDevice(name, catalog, transport, scanInterval, options);
    }

    /// <summary>Creates a Modbus RTU device from an explicit area map. This is the preferred
    /// pattern for a shared serial bus containing multiple slave IDs.</summary>
    public static ModbusControllerDevice CreateRtu(
        string name,
        ModbusRtuEndpoint endpoint,
        IEnumerable<ModbusAreaConfig> areas,
        TimeSpan? scanInterval = null,
        bool simulation = false,
        ControllerRuntimeOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        endpoint.Validate();
        ArgumentNullException.ThrowIfNull(areas);
        var areaList = areas.ToArray();
        if (areaList.Length == 0) throw new ArgumentException("At least one Modbus area is required.", nameof(areas));
        var catalog = CreateCatalog(areaList);
        IRegisterTransport transport = simulation ? new InMemoryRegisterTransport(catalog) : new ModbusTransport(endpoint, areaList);
        return new ModbusControllerDevice(name, catalog, transport, scanInterval, options);
    }

    private static RegisterAreaCatalog CreateCatalog(IEnumerable<ModbusAreaConfig> areas)
    {
        var catalog = new RegisterAreaCatalog();
        foreach (var area in areas)
        {
            ArgumentNullException.ThrowIfNull(area);
            area.Validate();
            catalog.Register(area.Descriptor);
        }
        return catalog;
    }

    private static IEnumerable<ModbusAreaConfig> CreateDefaultAreas(int bitCapacity, int registerCapacity) =>
    [
        new ModbusAreaConfig(RegisterAreaDescriptor.Bits(ModbusAreas.Coil, bitCapacity) with
        {
            MaxReadUnits = 2000, MaxWriteUnits = 1968, Description = "Modbus coils."
        }, IsBitArea: true),
        new ModbusAreaConfig(RegisterAreaDescriptor.Bits(ModbusAreas.DiscreteInput, bitCapacity) with
        {
            Access = RegisterAccess.ReadOnly, MaxReadUnits = 2000, MaxWriteUnits = 2000,
            Description = "Modbus discrete inputs."
        }, ModbusRegisterKind.Input, true, ModbusBitKind.DiscreteInput),
        new ModbusAreaConfig(RegisterAreaDescriptor.Words(ModbusAreas.InputRegister, registerCapacity) with
        {
            Access = RegisterAccess.ReadOnly, MaxWriteUnits = 125,
            ByteOrder = ByteOrder.Big, UnitOrder = UnitOrder.HighUnitFirst, Description = "Modbus input registers."
        }, ModbusRegisterKind.Input),
        new ModbusAreaConfig(RegisterAreaDescriptor.Words(ModbusAreas.HoldingRegister, registerCapacity) with
        {
            ByteOrder = ByteOrder.Big, UnitOrder = UnitOrder.HighUnitFirst, Description = "Modbus holding registers."
        })
    ];
}
