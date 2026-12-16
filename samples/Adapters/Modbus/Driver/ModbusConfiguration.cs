#nullable enable
using System;
using RegWeave.Core;
using System.IO.Ports;

namespace RegWeave.Examples.Modbus;

/// <summary>Modbus Tcp Endpoint contract for typed register definition, transfer or endpoint composition.</summary>
/// <param name="Host">Host value within the owning register, layout or provider contract.</param>
/// <param name="Port">Port value within the owning register, layout or provider contract.</param>
/// <param name="UnitId">Unit Id value within the owning register, layout or provider contract.</param>
/// <param name="ConnectTimeoutMs">Connect Timeout Ms value within the owning register, layout or provider contract.</param>
/// <param name="ReadTimeoutMs">Read Timeout Ms value within the owning register, layout or provider contract.</param>
/// <param name="WriteTimeoutMs">Write Timeout Ms value within the owning register, layout or provider contract.</param>
[CLSCompliant(false)]
public sealed record ModbusTcpEndpoint(
    string Host,
    int Port = 502,
    byte UnitId = 1,
    int ConnectTimeoutMs = 1000,
    int ReadTimeoutMs = 1000,
    int WriteTimeoutMs = 1000)
{
    internal void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(Host);
        if (Port is < 1 or > 65535 || ConnectTimeoutMs <= 0 || ReadTimeoutMs <= 0 || WriteTimeoutMs <= 0)
            throw new ArgumentException("A TCP endpoint requires a valid port and positive finite timeouts.");
    }
}

/// <summary>Modbus Rtu Endpoint contract for typed register definition, transfer or endpoint composition.</summary>
/// <param name="PortName">Port Name value within the owning register, layout or provider contract.</param>
/// <param name="BaudRate">Baud Rate value within the owning register, layout or provider contract.</param>
/// <param name="Parity">Parity value within the owning register, layout or provider contract.</param>
/// <param name="DataBits">Data Bits value within the owning register, layout or provider contract.</param>
/// <param name="StopBits">Stop Bits value within the owning register, layout or provider contract.</param>
/// <param name="UnitId">Unit Id value within the owning register, layout or provider contract.</param>
/// <param name="ReadTimeoutMs">Read Timeout Ms value within the owning register, layout or provider contract.</param>
/// <param name="WriteTimeoutMs">Write Timeout Ms value within the owning register, layout or provider contract.</param>
[CLSCompliant(false)]
public sealed record ModbusRtuEndpoint(
    string PortName,
    int BaudRate,
    Parity Parity = Parity.None,
    int DataBits = 8,
    StopBits StopBits = StopBits.One,
    byte UnitId = 1,
    int ReadTimeoutMs = 1000,
    int WriteTimeoutMs = 1000)
{
    /// <summary>Optional additional floor for the silent interval between RTU exchanges.</summary>
    public int MinimumInterFrameDelayMs { get; init; }

    internal TimeSpan InterFrameDelay
    {
        get
        {
            double stopBits = StopBits == System.IO.Ports.StopBits.OnePointFive ? 1.5 : (int)StopBits;
            double bitsPerCharacter = 1 + DataBits + (Parity == System.IO.Ports.Parity.None ? 0 : 1) + stopBits;
            double protocolMs = BaudRate > 19200 ? 1.75 : 3500 * bitsPerCharacter / BaudRate;
            return TimeSpan.FromMilliseconds(Math.Max(protocolMs, MinimumInterFrameDelayMs));
        }
    }

    internal void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(PortName);
        if (UnitId is < 1 or > 247 || BaudRate <= 0 || DataBits is < 5 or > 8
            || !Enum.IsDefined(Parity) || !Enum.IsDefined(StopBits) || StopBits == System.IO.Ports.StopBits.None
            || ReadTimeoutMs <= 0 || WriteTimeoutMs <= 0 || MinimumInterFrameDelayMs < 0)
            throw new ArgumentException("An RTU endpoint requires a readable slave, serial framing and positive finite timeouts.");
    }
}

/// <summary>Selects the Modbus holding or input register table.</summary>
[CLSCompliant(false)]
public enum ModbusRegisterKind
{
    /// <summary>Holding value within the owning register, layout or provider contract.</summary>
    Holding,
    /// <summary>Read-only Modbus input-register table.</summary>
    Input
}

/// <summary>Modbus Bit Kind contract for typed register definition, transfer or endpoint composition.</summary>
[CLSCompliant(false)]
public enum ModbusBitKind
{
    /// <summary>Coil value within the owning register, layout or provider contract.</summary>
    Coil,
    /// <summary>Discrete Input value within the owning register, layout or provider contract.</summary>
    DiscreteInput
}

/// <summary>
/// Maps a logical register area to a Modbus table. UnitId=0 means use the endpoint default.
/// This permits several slave IDs on one RTU/TCP transport when separate area IDs are used.
/// </summary>
[CLSCompliant(false)]
public sealed record ModbusAreaConfig(
    RegisterAreaDescriptor Descriptor,
    ModbusRegisterKind RegisterKind = ModbusRegisterKind.Holding,
    bool IsBitArea = false,
    ModbusBitKind BitKind = ModbusBitKind.Coil,
    byte UnitId = 0,
    ushort ProbeAddress = 0,
    ushort ProbeCount = 1)
{
    internal void Validate()
    {
        ArgumentNullException.ThrowIfNull(Descriptor);
        Descriptor.Validate();
        int maximum = IsBitArea ? 2000 : 125;
        if (ProbeCount == 0 || ProbeCount > maximum || (long)ProbeAddress + ProbeCount > 65536
            || (long)ProbeAddress + ProbeCount > Descriptor.Capacity)
            throw new ArgumentException("The health probe must fit its area and the protocol read limit.");
    }
}
