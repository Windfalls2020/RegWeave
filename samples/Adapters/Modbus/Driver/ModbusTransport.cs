#nullable enable
using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.IO.Ports;
using System.Net.Sockets;
using RegWeave.Core;
using RegWeave.Runtime;
using NModbus;
using NModbus.Device;
using NModbus.IO;
using NModbus.Message;
using NModbus.Serial;

namespace RegWeave.Examples.Modbus;

/// <summary>
/// NModbus-backed transport. The register runtime owns one worker thread for each instance,
/// so the NModbus master is never invoked concurrently. Serial RTU and TCP are both supported.
/// </summary>
[CLSCompliant(false)]
public sealed class ModbusTransport : IRegisterTransport
{
    private readonly IReadOnlyDictionary<RegisterAreaId, ModbusAreaConfig> _areas;
    private readonly ModbusTcpEndpoint? _tcp;
    private readonly ModbusRtuEndpoint? _rtu;
    private readonly ModbusAreaConfig? _probeArea;
    private readonly Func<IStreamResource>? _openStream;
    private readonly TimeProvider? _rtuClock;
    private readonly Action<int>? _rtuSleep;
    private TcpClient? _client;
    private SerialPort? _serialPort;
    private bool _rtuRequiresReopen;
    private IModbusMaster? _master;
    private ModbusDeadlineStreamResource? _exchange;

    /// <summary>NModbus Transport operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public ModbusTransport(ModbusTcpEndpoint endpoint, IEnumerable<ModbusAreaConfig> areas)
        : this(endpoint, areas, null) { }

    internal ModbusTransport(ModbusTcpEndpoint endpoint, IEnumerable<ModbusAreaConfig> areas,
        Func<IStreamResource>? openTcpStream)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        endpoint.Validate();
        _tcp = endpoint;
        _openStream = openTcpStream;
        _areas = BuildAreaMap(areas);
        _probeArea = SelectProbeArea(_areas);
        Capabilities = CreateCapabilities(_probeArea is not null);
    }

    /// <summary>NModbus Transport operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public ModbusTransport(ModbusRtuEndpoint endpoint, IEnumerable<ModbusAreaConfig> areas)
        : this(endpoint, areas, null) { }

    internal ModbusTransport(ModbusRtuEndpoint endpoint, IEnumerable<ModbusAreaConfig> areas,
        Func<IStreamResource>? openRtuStream, TimeProvider? clock = null, Action<int>? sleep = null)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        endpoint.Validate();
        _rtu = endpoint;
        _openStream = openRtuStream;
        _rtuClock = clock;
        _rtuSleep = sleep;
        _areas = BuildAreaMap(areas);
        _probeArea = SelectProbeArea(_areas);
        Capabilities = CreateCapabilities(_probeArea is not null);
    }

    /// <summary>Provider-supported transfer features and physical request limits.</summary>
    public RegisterTransportCapabilities Capabilities { get; }

    private static RegisterTransportCapabilities CreateCapabilities(bool probeVerifiesPeer) => new(
        SupportsUnitRead: true,
        SupportsUnitWrite: true,
        SupportsBitRead: true,
        SupportsBitWrite: true,
        SupportsNativeMaskWrite: false,
        RequiresSingleThreadNativeAccess: false,
        RecommendedMaxReadUnits: 125,
        RecommendedMaxWriteUnits: 123,
        AutomaticRecoveryAfterFailures: 1)
    {
        OpenVerifiesPeer = false,
        ProbeVerifiesPeer = probeVerifiesPeer
    };

    /// <summary>Opens the provider connection from its owning worker.</summary>
    public IoResult Open()
    {
        var cleanup = Close();
        if (!cleanup.IsSuccess) return cleanup;
        try
        {
            if (_tcp is not null)
            {
                if (_openStream is not null)
                {
                    _exchange = new ModbusDeadlineStreamResource(_openStream());
                }
                else
                {
                    _client = new TcpClient
                    {
                        NoDelay = true,
                        ReceiveTimeout = _tcp.ReadTimeoutMs,
                        SendTimeout = _tcp.WriteTimeoutMs
                    };
                    using var connectDeadline = new CancellationTokenSource(_tcp.ConnectTimeoutMs);
                    try
                    {
                        _client.ConnectAsync(_tcp.Host, _tcp.Port, connectDeadline.Token).AsTask().GetAwaiter().GetResult();
                    }
                    catch (OperationCanceledException) when (connectDeadline.IsCancellationRequested)
                    {
                        throw new TimeoutException($"Modbus TCP connect to {_tcp.Host}:{_tcp.Port} timed out.");
                    }
                    _exchange = new ModbusDeadlineStreamResource(new TcpClientAdapter(_client));
                }

                _master = new ModbusIpMaster(new CorrelatedTcpTransport(_exchange, new ModbusFactory()));
                ConfigureMaster(_tcp.ReadTimeoutMs, _tcp.WriteTimeoutMs);
                return IoResult.Ok();
            }

            if (_rtu is not null)
            {
                _exchange = new ModbusDeadlineStreamResource(
                    _openStream?.Invoke() ?? OpenSerialPort(_rtu), _rtuClock, _rtu.InterFrameDelay, _rtuSleep);
                _master = new ModbusFactory().CreateRtuMaster(_exchange);
                ConfigureMaster(_rtu.ReadTimeoutMs, _rtu.WriteTimeoutMs);
                _rtuRequiresReopen = false;
                return IoResult.Ok();
            }

            return IoResult.Failed("No Modbus endpoint was configured.");
        }
        catch (TimeoutException ex) { Close(); return IoResult.Timeout(ex.Message); }
        catch (UnauthorizedAccessException ex) { Close(); return new IoResult(IoStatus.AccessDenied, 0, 0, ErrorClass.InvalidConfiguration, ex.Message); }
        catch (SocketException ex) { Close(); return IoResult.Native(ex.ErrorCode, ex.Message); }
        catch (IOException ex) { Close(); return IoResult.Failed(ex.Message); }
        catch (Exception ex) { Close(); return IoResult.Failed(ex.Message); }
    }

    private IStreamResource OpenSerialPort(ModbusRtuEndpoint endpoint)
    {
        var serial = new SerialPort(endpoint.PortName, endpoint.BaudRate, endpoint.Parity, endpoint.DataBits, endpoint.StopBits)
        {
            ReadTimeout = endpoint.ReadTimeoutMs,
            WriteTimeout = endpoint.WriteTimeoutMs
        };
        _serialPort = serial;
        serial.Open();
        return new SerialPortAdapter(serial);
    }

    /// <summary>Closes the provider connection; cleanup failure must remain observable.</summary>
    public IoResult Close()
    {
        var errors = new List<Exception>();
        try { _master?.Dispose(); _master = null; } catch (Exception ex) { errors.Add(ex); }
        try { _exchange?.Dispose(); _exchange = null; } catch (Exception ex) { errors.Add(ex); }
        try { _serialPort?.Dispose(); _serialPort = null; } catch (Exception ex) { errors.Add(ex); }
        try { _client?.Dispose(); _client = null; } catch (Exception ex) { errors.Add(ex); }
        return errors.Count == 0 ? IoResult.Ok()
            : IoResult.Failed("Modbus resource cleanup failed: " + string.Join("; ", errors.Select(e => e.Message)));
    }
    /// <summary>Attempts provider recovery without automatically replaying non-idempotent commands.</summary>
    public IoResult Recover() => Open();

    /// <summary>Tests provider connection health without asserting application control intent.</summary>
    public IoResult Probe()
    {
        if (_master is null || _rtuRequiresReopen) return IoResult.Offline("Modbus master is not ready.");
        // A write-only configuration can verify its peer through a completed write.
        if (_probeArea is not { } area) return IoResult.Ok();

        return area.IsBitArea
            ? ReadBits(new(area.Descriptor.Id, area.ProbeAddress, area.ProbeCount), stackalloc byte[(area.ProbeCount + 7) / 8])
            : Read(new(area.Descriptor.Id, area.ProbeAddress, area.ProbeCount), stackalloc byte[area.ProbeCount * 2]);
    }

    /// <summary>Reads the declared physical units; complete transfer counts must be checked by the runtime.</summary>
    public IoResult Read(RegisterRange range, Span<byte> destination)
    {
        if (_master is null || _rtuRequiresReopen) return IoResult.Offline();
        if (!_areas.TryGetValue(range.Area, out var config) || config.IsBitArea || config.Descriptor.Access == RegisterAccess.WriteOnly)
            return IoResult.Invalid("Area is not a Modbus register table.");
        if (range.StartUnit < 0 || range.UnitCount <= 0 || ((long)range.StartUnit + range.UnitCount) > config.Descriptor.Capacity)
            return IoResult.Invalid("Modbus register range is outside the configured area.");
        if ((long)range.StartUnit + range.UnitCount > 65536 || range.UnitCount > 125)
            return IoResult.Invalid("Modbus register range is out of bounds.");
        int bytes = checked(range.UnitCount * 2);
        if (destination.Length < bytes) return IoResult.Invalid("Destination too small.");

        byte unit = ResolveUnitId(config);
        bool holding = config.RegisterKind == ModbusRegisterKind.Holding;
        try
        {
            using var exchange = _exchange!.BeginExchange();
            ushort[] registers = holding
                ? _master.ReadHoldingRegisters(unit, (ushort)range.StartUnit, (ushort)range.UnitCount)
                : _master.ReadInputRegisters(unit, (ushort)range.StartUnit, (ushort)range.UnitCount);
            _exchange.EnsureWithinDeadline();
            if (registers.Length != range.UnitCount) return ExchangeFailure("Modbus returned an unexpected register count.");
            for (int i = 0; i < registers.Length; i++)
            {
                destination[i * 2] = (byte)(registers[i] >> 8);
                destination[i * 2 + 1] = (byte)registers[i];
            }
            return IoResult.Ok(registers.Length);
        }
        catch (TimeoutException ex) { return ExchangeTimeout(ex, unit, holding ? (byte)3 : (byte)4, range.StartUnit, range.UnitCount); }
        catch (SlaveException ex) { return ClassifyException(ex, unit, holding ? (byte)3 : (byte)4); }
        catch (SocketException ex) { return IoResult.Native(ex.ErrorCode, ex.Message); }
        catch (IOException ex) { return ExchangeFailure(ex.Message); }
        catch (Exception ex) { return ExchangeFailure(ex.Message); }
    }

    /// <summary>Writes the declared physical units; success is transport completion, not controller acknowledgement.</summary>
    public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source)
    {
        if (_master is null || _rtuRequiresReopen) return IoResult.Offline();
        if (!_areas.TryGetValue(range.Area, out var config) || config.IsBitArea)
            return IoResult.Invalid("Area is not a Modbus register table.");
        if (config.RegisterKind != ModbusRegisterKind.Holding || config.Descriptor.Access == RegisterAccess.ReadOnly)
            return IoResult.Invalid("Modbus input registers are read only.");
        if (range.StartUnit < 0 || range.UnitCount is <= 0 or > 123 || (long)range.StartUnit + range.UnitCount > 65536 || (long)range.StartUnit + range.UnitCount > config.Descriptor.Capacity)
            return IoResult.Invalid("Modbus write range is out of bounds.");
        int bytes = checked(range.UnitCount * 2);
        if (source.Length < bytes) return IoResult.Invalid("Source too small.");

        byte unit = ResolveUnitId(config);
        try
        {
            using var exchange = _exchange!.BeginExchange();
            ushort[] registers = new ushort[range.UnitCount];
            for (int i = 0; i < registers.Length; i++)
                registers[i] = (ushort)((source[i * 2] << 8) | source[i * 2 + 1]);
            _master.WriteMultipleRegisters(unit, (ushort)range.StartUnit, registers);
            _exchange.EnsureWithinDeadline();
            return IoResult.Ok(registers.Length);
        }
        catch (TimeoutException ex) { return ExchangeTimeout(ex, unit, 16, range.StartUnit, range.UnitCount); }
        catch (SlaveException ex) { return ClassifyException(ex, unit, 16); }
        catch (SocketException ex) { return IoResult.Native(ex.ErrorCode, ex.Message); }
        catch (IOException ex) { return ExchangeFailure(ex.Message); }
        catch (Exception ex) { return ExchangeFailure(ex.Message); }
    }

    /// <summary>Reads a native bit range into packed bytes.</summary>
    public IoResult ReadBits(RegisterBitRange range, Span<byte> packedDestination)
    {
        if (_master is null || _rtuRequiresReopen) return IoResult.Offline();
        if (!_areas.TryGetValue(range.Area, out var config) || !config.IsBitArea || config.Descriptor.Access == RegisterAccess.WriteOnly)
            return IoResult.Invalid("Area is not a Modbus bit table.");
        if (range.StartBit < 0 || range.BitCount <= 0 || ((long)range.StartBit + range.BitCount) > config.Descriptor.Capacity)
            return IoResult.Invalid("Modbus bit range is outside the configured area.");
        if ((long)range.StartBit + range.BitCount > 65536 || range.BitCount > 2000)
            return IoResult.Invalid("Modbus bit range is out of bounds.");
        int bytes = (range.BitCount + 7) / 8;
        if (packedDestination.Length < bytes) return IoResult.Invalid("Destination too small.");

        byte unit = ResolveUnitId(config);
        bool discrete = config.BitKind == ModbusBitKind.DiscreteInput;
        try
        {
            using var exchange = _exchange!.BeginExchange();
            bool[] bits = discrete
                ? _master.ReadInputs(unit, (ushort)range.StartBit, (ushort)range.BitCount)
                : _master.ReadCoils(unit, (ushort)range.StartBit, (ushort)range.BitCount);
            _exchange.EnsureWithinDeadline();
            if (bits.Length != range.BitCount) return ExchangeFailure("Modbus returned an unexpected bit count.");
            packedDestination[..bytes].Clear();
            for (int i = 0; i < bits.Length; i++)
                if (bits[i]) packedDestination[i / 8] |= (byte)(1 << (i % 8));
            return IoResult.Ok(bits.Length);
        }
        catch (TimeoutException ex) { return ExchangeTimeout(ex, unit, discrete ? (byte)2 : (byte)1, range.StartBit, range.BitCount); }
        catch (SlaveException ex) { return ClassifyException(ex, unit, discrete ? (byte)2 : (byte)1); }
        catch (SocketException ex) { return IoResult.Native(ex.ErrorCode, ex.Message); }
        catch (IOException ex) { return ExchangeFailure(ex.Message); }
        catch (Exception ex) { return ExchangeFailure(ex.Message); }
    }

    /// <summary>Writes a packed native bit range according to provider atomicity and ownership limits.</summary>
    public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> packedSource)
    {
        if (_master is null || _rtuRequiresReopen) return IoResult.Offline();
        if (!_areas.TryGetValue(range.Area, out var config) || !config.IsBitArea)
            return IoResult.Invalid("Area is not a Modbus bit table.");
        if (config.BitKind != ModbusBitKind.Coil || config.Descriptor.Access == RegisterAccess.ReadOnly)
            return IoResult.Invalid("Modbus discrete inputs are read only.");
        if (range.StartBit < 0 || range.BitCount <= 0 || ((long)range.StartBit + range.BitCount) > config.Descriptor.Capacity)
            return IoResult.Invalid("Modbus coil range is outside the configured area.");
        if ((long)range.StartBit + range.BitCount > 65536 || range.BitCount > 1968)
            return IoResult.Invalid("Modbus coil range is out of bounds.");
        int bytes = (range.BitCount + 7) / 8;
        if (packedSource.Length < bytes) return IoResult.Invalid("Source too small.");

        byte unit = ResolveUnitId(config);
        try
        {
            using var exchange = _exchange!.BeginExchange();
            bool[] bits = new bool[range.BitCount];
            for (int i = 0; i < bits.Length; i++)
                bits[i] = ((packedSource[i / 8] >> (i % 8)) & 1) != 0;
            _master.WriteMultipleCoils(unit, (ushort)range.StartBit, bits);
            _exchange.EnsureWithinDeadline();
            return IoResult.Ok(bits.Length);
        }
        catch (TimeoutException ex) { return ExchangeTimeout(ex, unit, 15, range.StartBit, range.BitCount); }
        catch (SlaveException ex) { return ClassifyException(ex, unit, 15); }
        catch (SocketException ex) { return IoResult.Native(ex.ErrorCode, ex.Message); }
        catch (IOException ex) { return ExchangeFailure(ex.Message); }
        catch (Exception ex) { return ExchangeFailure(ex.Message); }
    }

    /// <summary>Releases owned resources; native ownership cannot be revoked by a timeout.</summary>
    public void Dispose()
    {
        var result = Close();
        if (!result.IsSuccess) throw new InvalidOperationException(result.Message);
    }

    private void ConfigureMaster(int readTimeout, int writeTimeout)
    {
        _master!.Transport.ReadTimeout = readTimeout;
        _master.Transport.WriteTimeout = writeTimeout;
        // The register runtime owns retries/recovery. Never resend an uncertain command here.
        _master.Transport.Retries = 0;
        _master.Transport.SlaveBusyUsesRetryCount = true;
        _master.Transport.RetryOnOldResponseThreshold = 0;
        // ACK reads share the stream deadline; package sleeps cannot extend that budget.
        _master.Transport.WaitToRetryMilliseconds = 0;
    }

    private static ModbusAreaConfig? SelectProbeArea(IReadOnlyDictionary<RegisterAreaId, ModbusAreaConfig> areas)
        => areas.Values.FirstOrDefault(static area => !area.IsBitArea && area.Descriptor.Access != RegisterAccess.WriteOnly)
            ?? areas.Values.FirstOrDefault(static area => area.Descriptor.Access != RegisterAccess.WriteOnly);

    private IoResult ExchangeTimeout(TimeoutException error, byte unit, byte function, long start, int count)
    {
        string response = _rtu is null ? string.Empty : $"response bytes received: {_exchange?.ResponseBytes ?? 0}; ";
        if (_rtu is not null) _rtuRequiresReopen = true;
        return IoResult.Timeout($"Modbus {(_rtu is null ? "TCP" : "RTU")} unit {unit}, FC{function:D2}, start {start}, count {count}: {response}{error.Message}");
    }

    private IoResult ExchangeFailure(string message)
    {
        // A stale RTU frame can have the same unit, function and size as a later reply.
        if (_rtu is not null) _rtuRequiresReopen = true;
        return IoResult.Failed(message);
    }

    private byte ResolveUnitId(ModbusAreaConfig config)
    {
        if (config.UnitId != 0) return config.UnitId;
        return _tcp?.UnitId ?? _rtu?.UnitId ?? (byte)1;
    }

    private IoResult ClassifyException(SlaveException error, byte unit, byte function)
    {
        byte code = error.SlaveExceptionCode;
        if (error.SlaveAddress != unit || error.FunctionCode != (function | 0x80))
        {
            if (_rtu is not null) _rtuRequiresReopen = true;
            return new(IoStatus.Failed, code, ErrorClass: ErrorClass.Protocol,
                Message: "Modbus exception response did not match the active request.");
        }

        var result = code switch
        {
            0x01 => new IoResult(IoStatus.Unsupported, code, ErrorClass: ErrorClass.Protocol, Message: "Modbus function is unsupported by this unit."),
            0x02 => new IoResult(IoStatus.InvalidAddress, code, ErrorClass: ErrorClass.InvalidAddress, Message: "Modbus unit rejected the requested address or range."),
            0x03 => IoResult.ProtocolError(code, "Modbus unit rejected the request data."),
            0x04 => IoResult.ProtocolError(code, "Modbus unit failed while performing the request."),
            // Busy arrived after dispatch. Keep the write outcome conservative and never resend here.
            0x06 => IoResult.ProtocolError(code, "Modbus unit reported busy."),
            0x0A => new IoResult(IoStatus.Offline, code, ErrorClass: ErrorClass.TransportUnavailable, Message: "Modbus gateway path is unavailable."),
            0x0B => new IoResult(IoStatus.Timeout, code, ErrorClass: ErrorClass.Timeout, Message: "Modbus gateway did not receive a response from the target unit."),
            _ => new IoResult(IoStatus.Failed, code, ErrorClass: ErrorClass.Protocol, Message: "Unexpected Modbus exception response.")
        };
        if (result.Status == IoStatus.Failed)
        {
            if (_rtu is not null) _rtuRequiresReopen = true;
            return result;
        }
        return result with { FailureScope = IoFailureScope.Address };
    }

    // NModbus handles exception responses and ACK read-again before its normal response matching.
    private sealed class CorrelatedTcpTransport(IStreamResource stream, ModbusFactory factory)
        : ModbusIpTransport(stream, factory, factory.Logger)
    {
        private readonly byte[] _header = new byte[6];
        private ushort _transaction;
        private byte _unit, _function;

        public override void Write(IModbusMessage message)
        {
            base.Write(message);
            _transaction = message.TransactionId;
            _unit = message.SlaveAddress;
            _function = message.FunctionCode;
        }

        public override IModbusMessage ReadResponse<T>()
        {
            Fill(_header, 0);
            int length = BinaryPrimitives.ReadUInt16BigEndian(_header.AsSpan(4));
            if (length is < 3 or > 254 || _header[2] != 0 || _header[3] != 0 ||
                BinaryPrimitives.ReadUInt16BigEndian(_header) != _transaction)
                throw new IOException("Modbus TCP response header does not match the active exchange.");

            byte[] payload = new byte[length];
            Fill(payload, 0);
            byte function = payload[1];
            if (payload[0] != _unit || (function & 0x7F) != _function || (function & 0x80) != 0 && length != 3)
                throw new IOException("Modbus TCP response route or function does not match the active exchange.");
            var response = CreateResponse<T>(payload);
            response.TransactionId = _transaction;
            return response;
        }

        private void Fill(byte[] buffer, int offset)
        {
            while (offset < buffer.Length)
            {
                int count = StreamResource.Read(buffer, offset, buffer.Length - offset);
                if (count == 0) throw new IOException("Modbus TCP peer closed the stream during a response.");
                offset += count;
            }
        }
    }

    private static IReadOnlyDictionary<RegisterAreaId, ModbusAreaConfig> BuildAreaMap(IEnumerable<ModbusAreaConfig> areas)
    {
        ArgumentNullException.ThrowIfNull(areas);
        var snapshot = areas.ToArray();
        foreach (var area in snapshot)
        {
            ArgumentNullException.ThrowIfNull(area);
            area.Validate();
        }
        return snapshot.ToDictionary(static x => x.Descriptor.Id);
    }
}
