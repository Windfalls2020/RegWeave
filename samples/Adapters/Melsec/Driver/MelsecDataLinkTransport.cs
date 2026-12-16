#nullable enable
using System;
using System.Collections.Generic;
using System.Linq;
using System.Buffers;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using RegWeave.Core;
using RegWeave.Examples.Infrastructure;

namespace RegWeave.Examples.Melsec;

/// <summary>Adapts the MELSEC Data Link Library to bounded bit/word transfers on one native owner thread.</summary>
[CLSCompliant(false)]
public sealed class MelsecDataLinkTransport : IRegisterTransport
{
    private static readonly SingleThreadNativeExecutor Native = new("MDFUNC32-Native");
    private readonly MelsecEndpoint _endpoint;
    private readonly IReadOnlyDictionary<RegisterAreaId, MelsecAreaConfig> _areas;
    private readonly Func<int, short> _closeNative;
    private readonly Func<int, short[], short> _readBoardLedNative;
    private readonly SingleThreadNativeExecutor _native;
    private readonly ArrayPool<byte> _packedWritePool;
    private int _path;
    private bool _open;

    /// <summary>Configures a board route and its logical areas without opening the native driver.</summary>
    public MelsecDataLinkTransport(MelsecEndpoint endpoint, IEnumerable<MelsecAreaConfig> areas)
        : this(endpoint, areas, NativeMethods.mdClose) { }

    internal MelsecDataLinkTransport(MelsecEndpoint endpoint, IEnumerable<MelsecAreaConfig> areas, Func<int, short> closeNative,
        Func<int, short[], short>? readBoardLedNative = null, SingleThreadNativeExecutor? native = null,
        ArrayPool<byte>? packedWritePool = null)
    {
        _native = native ?? Native;
        _packedWritePool = packedWritePool ?? ArrayPool<byte>.Shared;
        _closeNative = closeNative ?? throw new ArgumentNullException(nameof(closeNative));
        _readBoardLedNative = readBoardLedNative ?? ((path, buffer) => NativeMethods.mdBdLedRead(path, ref buffer[0]));
        _endpoint = endpoint ?? throw new ArgumentNullException(nameof(endpoint));
        _endpoint.Validate();
        Capabilities = new(
            SupportsUnitRead: true, SupportsUnitWrite: true,
            SupportsBitRead: true, SupportsBitWrite: true,
            SupportsNativeMaskWrite: false, RequiresSingleThreadNativeAccess: true,
            RecommendedMaxReadUnits: endpoint.MaxWordTransferBytes / sizeof(short),
            RecommendedMaxWriteUnits: endpoint.MaxWordTransferBytes / sizeof(short),
            AutomaticRecoveryAfterFailures: 3);
        _areas = areas?.ToDictionary(x => x.Descriptor.Id)
            ?? throw new ArgumentNullException(nameof(areas));
        foreach (var area in _areas.Values)
            if (area.IsBoardLed && (area.Descriptor.Addressing != RegisterAddressingMode.Unit
                || area.Descriptor.NativeUnitBits != 16 || area.Descriptor.Access != RegisterAccess.ReadOnly
                || area.Descriptor.Capacity is not (2 or 6)))
                throw new ArgumentException("Board LED views require a read-only 16-bit CC-Link IE (2) or Ver.2 (6) layout.", nameof(areas));
    }

    /// <summary>Provider-supported transfer features and physical request limits.</summary>
    public RegisterTransportCapabilities Capabilities { get; }

    private IoResult ExecuteNative(Func<IoResult> action)
        => _native.TryExecute(action, out var result)
            ? result
            : new(IoStatus.Busy, Message: "MELSEC native queue is full. The operation was not dispatched.");

    /// <summary>Opens the provider connection from its owning worker.</summary>
    public IoResult Open()
    {
        return ExecuteNative(() =>
        {
            if (_open) return IoResult.Ok();
            int path = 0;
            short ret;
            try
            {
                ret = NativeMethods.mdOpen(_endpoint.Channel, -1, ref path);
            }
            catch (DllNotFoundException ex) { return new IoResult(IoStatus.NativeError, -10001, 0, ErrorClass.NativeEnvironment, ex.Message); }
            catch (BadImageFormatException ex) { return new IoResult(IoStatus.NativeError, -10002, 0, ErrorClass.NativeEnvironment, ex.Message); }
            catch (EntryPointNotFoundException ex) { return new IoResult(IoStatus.NativeError, -10003, 0, ErrorClass.NativeEnvironment, ex.Message); }
            if (ret != 0) return IoResult.Native(ret, $"mdOpen failed with {ret}.");
            _path = path;
            _open = true;
            return IoResult.Ok();
        });
    }

    /// <summary>Closes the provider connection; cleanup failure must remain observable.</summary>
    public IoResult Close() => ExecuteNative(CloseUnsafe);

    private IoResult CloseUnsafe()
    {
        if (!_open) return IoResult.Ok();
        try
        {
            short result = _closeNative(_path);
            if (result != 0) return IoResult.Native(result, "mdClose failed; the path is retained.");
            _path = 0;
            _open = false;
            return IoResult.Ok();
        }
        catch (Exception) { return IoResult.Failed("mdClose threw; the path is retained."); }
    }
    /// <summary>Attempts provider recovery without automatically replaying non-idempotent commands.</summary>
    public IoResult Recover() => ExecuteNative(RecoverUnsafe);

    private IoResult RecoverUnsafe()
    {
        var cleanup = CloseUnsafe();
        if (!cleanup.IsSuccess) return cleanup;

        int path = 0;
        try
        {
            short ret = NativeMethods.mdOpen(_endpoint.Channel, -1, ref path);
            if (ret != 0) return IoResult.Native(ret, $"mdOpen recovery failed with {ret}.");
            _path = path;
            _open = true;
            return IoResult.Ok();
        }
        catch (DllNotFoundException ex) { return new IoResult(IoStatus.NativeError, -10001, 0, ErrorClass.NativeEnvironment, ex.Message); }
        catch (BadImageFormatException ex) { return new IoResult(IoStatus.NativeError, -10002, 0, ErrorClass.NativeEnvironment, ex.Message); }
        catch (EntryPointNotFoundException ex) { return new IoResult(IoStatus.NativeError, -10003, 0, ErrorClass.NativeEnvironment, ex.Message); }
        catch (Exception ex) { return IoResult.Failed(ex.Message); }
    }

    /// <summary>Tests provider connection health without asserting application control intent.</summary>
    public IoResult Probe()
    {
        return ExecuteNative(() =>
        {
            if (!_open) return IoResult.Offline();
            short model = 0;
            try
            {
                short ret = NativeMethods.mdTypeRead(_path, (short)_endpoint.StationNumber, ref model);
                return ret == 0 ? IoResult.Ok() : IoResult.Native(ret, $"mdTypeRead failed with {ret}.");
            }
            catch (Exception ex) { return IoResult.Failed(ex.Message); }
        });
    }

    /// <summary>Reads the declared physical units; complete transfer counts must be checked by the runtime.</summary>
    public IoResult Read(RegisterRange range, Span<byte> destination)
    {
        if (!_areas.TryGetValue(range.Area, out var area)) return IoResult.Invalid("Unknown MELSEC area.");
        if (area.Descriptor.Addressing != RegisterAddressingMode.Unit) return IoResult.Invalid("Area is not a word device.");
        if (range.StartUnit < 0 || range.UnitCount <= 0 || checked(range.StartUnit + range.UnitCount) > area.Descriptor.Capacity)
            return IoResult.Invalid("MELSEC register range is outside the configured area.");
        int bytes = checked(range.UnitCount * 2);
        if (destination.Length < bytes) return IoResult.Invalid("Destination too small.");
        if (bytes <= 0 || bytes > _endpoint.MaxWordTransferBytes) return IoResult.Invalid("Transfer size is outside the configured MELSEC limit.");

        if (area.IsBoardLed)
        {
            // mdBdLedRead uses the same open channel path and native executor as register I/O.
            // The manual specifies board-dependent buffers; the configured view is bounded to ten words.
            if (area.Descriptor.Capacity > 10) return IoResult.Invalid("Invalid board LED view.");
            var leds = new short[10];
            var ledResult = ExecuteNative(() =>
            {
                if (!_open) return IoResult.Offline();
                try
                {
                    short ret = _readBoardLedNative(_path, leds);
                    return ret == 0 ? IoResult.Ok(range.UnitCount) : IoResult.Native(ret, $"mdBdLedRead failed with {ret}.");
                }
                catch (Exception ex) { return IoResult.Failed(ex.Message); }
            });
            if (!ledResult.IsSuccess) return ledResult;
            for (int i = 0; i < range.UnitCount; i++)
                BinaryPrimitives.WriteInt16LittleEndian(destination.Slice(i * 2, 2), leds[checked((int)range.StartUnit) + i]);
            return ledResult;
        }

        short[] buffer = ArrayPool<short>.Shared.Rent(bytes / 2);
        try
        {
            int size = bytes;
            IoResult result = ExecuteNative(() =>
            {
                if (!_open) return IoResult.Offline();
                try
                {
                    int ret = NativeMethods.mdReceiveEx(
                        _path,
                        _endpoint.NetworkNumber,
                        _endpoint.StationNumber,
                        (int)area.DeviceType,
                        checked((int)range.StartUnit),
                        ref size,
                        ref buffer[0]);
                    if (ret != 0) return IoResult.Native(ret, $"mdReceiveEx failed with {ret}.");
                    if (size != bytes)
                        return IoResult.ProtocolError(size, $"MELSEC returned {size} bytes for a {bytes}-byte read.");
                    return IoResult.Ok(size / 2);
                }
                catch (Exception ex) { return IoResult.Failed(ex.Message); }
            });

            if (!result.IsSuccess) return result;
            for (int i = 0; i < range.UnitCount; i++)
            {
                ushort value = unchecked((ushort)buffer[i]);
                BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(i * 2, 2), value);
            }
            return result;
        }
        finally
        {
            ArrayPool<short>.Shared.Return(buffer);
        }
    }

    // Manual §3.3 (p.37) permits Batch/Random writes to own-station LX/RX and RWr.
    // This is an explicit diagnostic capability, not permission for normal application outputs.
    /// <summary>Supports Diagnostic Write operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public bool SupportsDiagnosticWrite(RegisterAreaId id) => _endpoint.NetworkNumber==0 && _endpoint.StationNumber==255
        && _areas.TryGetValue(id,out var area) && !area.IsBoardLed
        && area.DeviceType is MelsecDeviceType.X or MelsecDeviceType.Wr;
    /// <summary>Write Diagnostic operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public IoResult WriteDiagnostic(RegisterBinding binding,ReadOnlySpan<byte> source)
        => binding.Layout.NativeUnitBits==1
            ? WriteBitsCore(new(binding.Address.Area,binding.Address.UnitIndex,binding.PhysicalUnitCount),source,SupportsDiagnosticWrite(binding.Address.Area))
            : WriteCore(new(binding.Address.Area,binding.Address.UnitIndex,binding.PhysicalUnitCount),source,SupportsDiagnosticWrite(binding.Address.Area));
    /// <summary>Writes the declared physical units; success is transport completion, not controller acknowledgement.</summary>
    public IoResult Write(RegisterRange range,ReadOnlySpan<byte> source) => WriteCore(range,source,false);
    private IoResult WriteCore(RegisterRange range, ReadOnlySpan<byte> source, bool forceReadOnly)
    {
        if (!_areas.TryGetValue(range.Area, out var area)) return IoResult.Invalid("Unknown MELSEC area.");
        if (area.IsBoardLed || area.Descriptor.Access == RegisterAccess.ReadOnly && !forceReadOnly) return IoResult.Invalid("MELSEC area is read-only.");
        if (area.Descriptor.Addressing != RegisterAddressingMode.Unit) return IoResult.Invalid("Area is not a word device.");
        if (range.StartUnit < 0 || range.UnitCount <= 0 || checked(range.StartUnit + range.UnitCount) > area.Descriptor.Capacity)
            return IoResult.Invalid("MELSEC register range is outside the configured area.");
        int bytes = checked(range.UnitCount * 2);
        if (source.Length < bytes) return IoResult.Invalid("Source too small.");
        if (bytes <= 0 || bytes > _endpoint.MaxWordTransferBytes) return IoResult.Invalid("Transfer size is outside the configured MELSEC limit.");

        short[] buffer = ArrayPool<short>.Shared.Rent(bytes / 2);
        try
        {
            for (int i = 0; i < range.UnitCount; i++)
                buffer[i] = unchecked((short)BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(i * 2, 2)));

            int size = bytes;
            IoResult result = ExecuteNative(() =>
            {
                if (!_open) return IoResult.Offline();
                try
                {
                    int ret = NativeMethods.mdSendEx(
                        _path,
                        _endpoint.NetworkNumber,
                        _endpoint.StationNumber,
                        (int)area.DeviceType,
                        checked((int)range.StartUnit),
                        ref size,
                        ref buffer[0]);
                    if (ret != 0) return IoResult.Native(ret, $"mdSendEx failed with {ret}.");
                    if (size != bytes)
                        return IoResult.ProtocolError(size, $"MELSEC accepted {size} bytes for a {bytes}-byte write.");
                    return IoResult.Ok(range.UnitCount);
                }
                catch (Exception ex) { return IoResult.Failed(ex.Message); }
            });
            return result;
        }
        finally
        {
            ArrayPool<short>.Shared.Return(buffer);
        }
    }

    /// <summary>Reads a native bit range into packed bytes.</summary>
    public IoResult ReadBits(RegisterBitRange range, Span<byte> packedDestination)
    {
        if (!_areas.TryGetValue(range.Area, out var area)) return IoResult.Invalid("Unknown MELSEC area.");
        if (area.Descriptor.Addressing != RegisterAddressingMode.Bit) return IoResult.Invalid("Area is not bit addressed.");
        if (range.StartBit < 0 || range.BitCount <= 0 || checked(range.StartBit + range.BitCount) > area.Descriptor.Capacity)
            return IoResult.Invalid("MELSEC bit range is outside the configured area.");
        int outputBytes = (range.BitCount + 7) / 8;
        if (packedDestination.Length < outputBytes) return IoResult.Invalid("Destination too small.");

        // MELSEC extended bit-device access requires the start device number to be aligned to 16 bits.
        long alignedStart = (range.StartBit / 16) * 16;
        int offset = checked((int)(range.StartBit - alignedStart));
        int totalBits = checked(offset + range.BitCount);
        int transferBytes = checked(((totalBits + 15) / 16) * 2);
        if (transferBytes > _endpoint.MaxWordTransferBytes)
            return IoResult.Invalid("MELSEC bit read exceeds the configured mdReceiveEx transfer limit.");

        short[] buffer = ArrayPool<short>.Shared.Rent(transferBytes / 2);
        try
        {
            int size = transferBytes;
            IoResult result = ExecuteNative(() =>
            {
                if (!_open) return IoResult.Offline();
                try
                {
                    int ret = NativeMethods.mdReceiveEx(
                        _path,
                        _endpoint.NetworkNumber,
                        _endpoint.StationNumber,
                        (int)area.DeviceType,
                        checked((int)alignedStart),
                        ref size,
                        ref buffer[0]);
                    if (ret != 0) return IoResult.Native(ret, $"mdReceiveEx(bit) failed with {ret}.");
                    if (size != transferBytes)
                        return IoResult.ProtocolError(size, $"MELSEC returned {size} bytes for a {transferBytes}-byte bit read.");
                    return IoResult.Ok(range.BitCount);
                }
                catch (Exception ex) { return IoResult.Failed(ex.Message); }
            });

            if (!result.IsSuccess) return result;
            packedDestination[..outputBytes].Clear();
            for (int i = 0; i < range.BitCount; i++)
            {
                int sourceBit = offset + i;
                bool on = ((unchecked((ushort)buffer[sourceBit / 16]) >> (sourceBit % 16)) & 1) != 0;
                if (on) packedDestination[i / 8] |= (byte)(1 << (i % 8));
            }
            return result;
        }
        finally
        {
            ArrayPool<short>.Shared.Return(buffer);
        }
    }

    /// <summary>Writes a packed native bit range according to provider atomicity and ownership limits.</summary>
    public IoResult WriteBits(RegisterBitRange range,ReadOnlySpan<byte> packedSource) => WriteBitsCore(range,packedSource,false);
    private IoResult WriteBitsCore(RegisterBitRange range, ReadOnlySpan<byte> packedSource,bool forceReadOnly)
    {
        if (!_areas.TryGetValue(range.Area, out var area)) return IoResult.Invalid("Unknown MELSEC area.");
        if (area.IsBoardLed || area.Descriptor.Access==RegisterAccess.ReadOnly && !forceReadOnly) return new(IoStatus.AccessDenied,Message:"MELSEC input forcing requires diagnostic access.");
        if (area.Descriptor.Addressing != RegisterAddressingMode.Bit) return IoResult.Invalid("Area is not bit addressed.");
        if (range.StartBit < 0 || range.BitCount <= 0 || checked(range.StartBit + range.BitCount) > area.Descriptor.Capacity)
            return IoResult.Invalid("MELSEC bit range is outside the configured area.");
        int sourceBytes = (range.BitCount + 7) / 8;
        if (packedSource.Length < sourceBytes) return IoResult.Invalid("Source is too small.");

        // The library's dedicated single-bit setter/resetter avoids
        // a read-modify-write round trip.
        if (range.BitCount == 1)
        {
            bool value = (packedSource[0] & 1) != 0;
            return ExecuteNative(() =>
            {
                if (!_open) return IoResult.Offline();
                try
                {
                    int ret = value
                        ? NativeMethods.mdDevSetEx(_path, _endpoint.NetworkNumber, _endpoint.StationNumber, (int)area.DeviceType, checked((int)range.StartBit))
                        : NativeMethods.mdDevRstEx(_path, _endpoint.NetworkNumber, _endpoint.StationNumber, (int)area.DeviceType, checked((int)range.StartBit));
                    return ret == 0
                        ? IoResult.Ok(1)
                        : IoResult.Native(ret, $"{(value ? "mdDevSetEx" : "mdDevRstEx")} failed with {ret}.");
                }
                catch (Exception ex) { return IoResult.Failed(ex.Message); }
            });
        }

        // Preserve adjacent bits by doing a single native read/modify/write transaction on the
        // MDFUNC32 executor thread. Both operations remain serialized with all other MDFUNC32 calls.
        long alignedStart = (range.StartBit / 16) * 16;
        int leadingBits = checked((int)(range.StartBit - alignedStart));
        int alignedBitCount = checked(leadingBits + range.BitCount);
        int transferBytes = checked(((alignedBitCount + 15) / 16) * 2);
        if (transferBytes <= 0 || transferBytes > _endpoint.MaxWordTransferBytes)
            return IoResult.Invalid("MELSEC bit write exceeds the configured transfer limit.");

        byte[] sourceCopy = _packedWritePool.Rent(sourceBytes);
        try
        {
            packedSource[..sourceBytes].CopyTo(sourceCopy);
            return ExecuteNative(() => WriteAlignedBits(area, range, alignedStart, leadingBits, transferBytes, sourceCopy));
        }
        finally { _packedWritePool.Return(sourceCopy); }
    }

    private IoResult WriteAlignedBits(MelsecAreaConfig area, RegisterBitRange range, long alignedStart,
        int leadingBits, int transferBytes, byte[] sourceCopy)
    {
        if (!_open) return IoResult.Offline();
        short[] buffer = ArrayPool<short>.Shared.Rent(transferBytes / 2);
        try
        {
            int readSize = transferBytes;
            int readRet = NativeMethods.mdReceiveEx(
                _path,
                _endpoint.NetworkNumber,
                _endpoint.StationNumber,
                (int)area.DeviceType,
                checked((int)alignedStart),
                ref readSize,
                ref buffer[0]);
            if (readRet != 0) return IoResult.Native(readRet, $"mdReceiveEx(bit RMW) failed with {readRet}.");
            if (readSize != transferBytes)
                return IoResult.ProtocolError(readSize, $"MELSEC returned {readSize} bytes for a {transferBytes}-byte bit RMW read.");

            for (int i = 0; i < range.BitCount; i++)
            {
                int targetBit = leadingBits + i;
                int wordIndex = targetBit / 16;
                int bitIndex = targetBit % 16;
                ushort value = unchecked((ushort)buffer[wordIndex]);
                bool on = ((sourceCopy[i / 8] >> (i % 8)) & 1) != 0;
                value = on ? (ushort)(value | (1u << bitIndex)) : (ushort)(value & ~(1u << bitIndex));
                buffer[wordIndex] = unchecked((short)value);
            }

            int writeSize = transferBytes;
            int writeRet = NativeMethods.mdSendEx(
                _path,
                _endpoint.NetworkNumber,
                _endpoint.StationNumber,
                (int)area.DeviceType,
                checked((int)alignedStart),
                ref writeSize,
                ref buffer[0]);
            if (writeRet != 0) return IoResult.Native(writeRet, $"mdSendEx(bit RMW) failed with {writeRet}.");
            if (writeSize != transferBytes)
                return IoResult.ProtocolError(writeSize, $"MELSEC accepted {writeSize} bytes for a {transferBytes}-byte bit write.");
            return IoResult.Ok(range.BitCount);
        }
        catch (Exception ex) { return IoResult.Failed(ex.Message); }
        finally { ArrayPool<short>.Shared.Return(buffer); }
    }

    /// <summary>Releases owned resources; native ownership cannot be revoked by a timeout.</summary>
    public void Dispose()
    {
        var result = Close();
        if (!result.IsSuccess) throw new InvalidOperationException("MELSEC transport cleanup failed; the path is retained.");
    }

    private static class NativeMethods
    {
        private const string Library = "MDFUNC32.DLL";

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern short mdOpen(short chan, short mode, ref int path);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern short mdClose(int path);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern int mdSendEx(int path, int netno, int stno, int devtyp, int devno, ref int size, ref short buf);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern int mdReceiveEx(int path, int netno, int stno, int devtyp, int devno, ref int size, ref short buf);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern int mdDevSetEx(int path, int netno, int stno, int devtyp, int devno);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern int mdDevRstEx(int path, int netno, int stno, int devtyp, int devno);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern short mdTypeRead(int path, short stno, ref short buf);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern short mdBdLedRead(int path, ref short buf);
    }
}
