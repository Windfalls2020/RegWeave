#nullable enable
using System;
using RegWeave.Core;

namespace RegWeave.Examples.Modbus;

/// <summary>Modbus Areas contract for typed register definition, transfer or endpoint composition.</summary>
[CLSCompliant(false)]
public static class ModbusAreas
{
    /// <summary>Coil value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId Coil = "Modbus.Coil";
    /// <summary>Discrete Input value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId DiscreteInput = "Modbus.DiscreteInput";
    /// <summary>Input Register value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId InputRegister = "Modbus.InputRegister";
    /// <summary>Holding Register value within the owning register, layout or provider contract.</summary>
    public static readonly RegisterAreaId HoldingRegister = "Modbus.HoldingRegister";
}
