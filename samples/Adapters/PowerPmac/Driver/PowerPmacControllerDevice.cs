#nullable enable
using System;
using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Runtime;
using RegWeave.Transports;

namespace RegWeave.Examples.PowerPmac;

/// <summary>Composes the Power PMAC shared-memory image and native acquisition transport.</summary>
[CLSCompliant(false)]
public sealed class PowerPmacControllerDevice : ControllerDevice
{
    private PowerPmacControllerDevice(string name, RegisterAreaCatalog catalog, IRegisterTransport transport, TimeSpan? scanInterval, ControllerRuntimeOptions? options)
        : base(name, catalog, transport, scanInterval, options) { }

    /// <summary>Creates a user-memory endpoint using the configured representation, native deadlines and simulation policy.</summary>
    public static PowerPmacControllerDevice Create(
        string name,
        PowerPmacEndpoint endpoint,
        TimeSpan? scanInterval = null,
        bool simulation = false,
        ControllerRuntimeOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        endpoint.GetNativeAddress();
        var catalog = new RegisterAreaCatalog();
        catalog.Register(RegisterAreaDescriptor.Bytes(PowerPmacAreas.UserMemory, endpoint.UserMemoryBytes) with
        {
            MaxReadUnits = 8192, MaxWriteUnits = 8192,
            ByteOrder = endpoint.BigEndian ? ByteOrder.Big : ByteOrder.Little,
            UnitOrder = endpoint.BigEndian ? UnitOrder.HighUnitFirst : UnitOrder.LowUnitFirst,
            Description = "Power PMAC user memory (Sys.*data backing store)."
        });

        return new PowerPmacControllerDevice(name, catalog, simulation ? new InMemoryRegisterTransport(catalog) : new PowerPmacTransport(endpoint), scanInterval, options);
    }
}
