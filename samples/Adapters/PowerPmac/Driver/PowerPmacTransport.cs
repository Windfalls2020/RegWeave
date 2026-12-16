#nullable enable
using System;
using System.Buffers;
using System.Runtime.InteropServices;
using RegWeave.Core;

namespace RegWeave.Examples.PowerPmac;

/// <summary>One controller worker owns the native session; instance serialization prevents concurrent handle use.</summary>
[CLSCompliant(false)]
public sealed class PowerPmacTransport : IRegisterTransport
{
    // Registration changes the DLL's device table. Never hold this gate during Connect or controller I/O.
    private static readonly object RegistryGate = new();
    private readonly object _gate = new();
    private readonly PowerPmacEndpoint _endpoint;
    private readonly uint _ip;
    private readonly Func<uint, uint> _disconnectNative, _closeNative, _connectNative;
    private readonly Func<uint, uint, uint> _openNative;
    private readonly Func<uint, uint, uint, uint> _setTimeoutNative;
    private readonly Func<uint, uint, int, byte[], uint> _getMemoryNative, _setMemoryNative;
    private uint _deviceId = uint.MaxValue;
    private bool _open, _disposed;
    private readonly byte[] _probeBuffer = new byte[1];

    /// <summary>Configures one native session; construction performs no network or DLL calls.</summary>
    public PowerPmacTransport(PowerPmacEndpoint endpoint)
        : this(endpoint, NativeMethods.DTKDisconnect, NativeMethods.DTKPowerPmacClose) { }

    // Native injection is restricted to the adapter fixtures; application callers use the endpoint constructor.
    internal PowerPmacTransport(PowerPmacEndpoint endpoint, Func<uint, uint> disconnectNative, Func<uint, uint> closeNative,
        Func<uint, uint, uint>? openNative = null, Func<uint, uint>? connectNative = null,
        Func<uint, uint, uint, uint>? setTimeoutNative = null,
        Func<uint, uint, int, byte[], uint>? getMemoryNative = null,
        Func<uint, uint, int, byte[], uint>? setMemoryNative = null)
    {
        _endpoint = endpoint ?? throw new ArgumentNullException(nameof(endpoint));
        _ip = endpoint.GetNativeAddress();
        _disconnectNative = disconnectNative ?? throw new ArgumentNullException(nameof(disconnectNative));
        _closeNative = closeNative ?? throw new ArgumentNullException(nameof(closeNative));
        _openNative = openNative ?? NativeMethods.DTKPowerPmacOpen;
        _connectNative = connectNative ?? NativeMethods.DTKConnect;
        _setTimeoutNative = setTimeoutNative ?? NativeMethods.DTKSetTimeout;
        _getMemoryNative = getMemoryNative ?? NativeMethods.DTKGetUserMem;
        _setMemoryNative = setMemoryNative ?? NativeMethods.DTKSetUserMem;
    }

    /// <summary>Native user-memory transfers are byte-addressed and serialized per instance.</summary>
    public RegisterTransportCapabilities Capabilities { get; } = new(
        SupportsUnitRead: true, SupportsUnitWrite: true, SupportsBitRead: false, SupportsBitWrite: false,
        RequiresSingleThreadNativeAccess: false, RecommendedMaxReadUnits: 8192,
        RecommendedMaxWriteUnits: 8192, AutomaticRecoveryAfterFailures: 1);

    /// <summary>Connects on the owning runtime worker. A blocked native connect retains only this instance's ownership.</summary>
    public IoResult Open()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var cleanup = CloseUnsafe();
            if (!cleanup.IsSuccess) return cleanup;
            try
            {
                lock (RegistryGate) _deviceId = _openNative(_ip, _endpoint.CommunicationMode);
                if (_deviceId == uint.MaxValue) return IoResult.Native(_deviceId, "DTKPowerPmacOpen returned an invalid device id.");
                uint timeout = _setTimeoutNative(_deviceId, (uint)_endpoint.SendTimeoutMs, (uint)_endpoint.ReceiveTimeoutMs);
                // Some library revisions require a connection before configuring request timeouts.
                if (timeout is not (0 or 4)) return CloseAfterOpenFailure(IoResult.Native(timeout, "DTKSetTimeout failed."));
                uint connect = _connectNative(_deviceId);
                if (connect is not (0 or 3)) return CloseAfterOpenFailure(IoResult.Native(connect, "DTKConnect failed."));
                _open = true;
                timeout = _setTimeoutNative(_deviceId, (uint)_endpoint.SendTimeoutMs, (uint)_endpoint.ReceiveTimeoutMs);
                if (timeout != 0) return CloseAfterOpenFailure(IoResult.Native(timeout, "DTKSetTimeout failed after connection."));
                return IoResult.Ok();
            }
            catch (DllNotFoundException ex) { return CloseAfterOpenFailure(new(IoStatus.NativeError, -10001, 0, ErrorClass.NativeEnvironment, ex.Message)); }
            catch (BadImageFormatException ex) { return CloseAfterOpenFailure(new(IoStatus.NativeError, -10002, 0, ErrorClass.NativeEnvironment, ex.Message)); }
            catch (EntryPointNotFoundException ex) { return CloseAfterOpenFailure(new(IoStatus.NativeError, -10003, 0, ErrorClass.NativeEnvironment, ex.Message)); }
            catch (Exception ex) { return CloseAfterOpenFailure(IoResult.Failed(ex.Message)); }
        }
    }

    /// <summary>Releases the actual native handle. It never runs concurrently with this instance's native calls.</summary>
    public IoResult Close() { lock (_gate) return CloseUnsafe(); }

    /// <summary>Reopens a released session; no staged command is replayed by this transport.</summary>
    public IoResult Recover() => Open();

    /// <summary>Verifies end-to-end user-memory access; DTKIsConnected alone cannot detect a lost connection.</summary>
    public IoResult Probe()
    {
        lock (_gate)
        {
            if (!_open || _deviceId == uint.MaxValue) return IoResult.Offline();
            try
            {
                uint state = NativeMethods.DTKIsConnected(_deviceId, out int connected);
                if (state != 0) return IoResult.Native(state, "DTKIsConnected failed.");
                if (connected == 0) return IoResult.Offline("Power PMAC connection is not active.");
                _probeBuffer[0] = 0;
                uint code = _getMemoryNative(_deviceId, 0, 1, _probeBuffer);
                return code == 0 ? IoResult.Ok(1) : IoResult.Native(code, "DTKGetUserMem probe failed.");
            }
            catch (Exception ex) { return IoResult.Failed(ex.Message); }
        }
    }

    /// <summary>Copies one bounded native user-memory range into the caller's buffer.</summary>
    public IoResult Read(RegisterRange range, Span<byte> destination)
    {
        var valid = ValidateRange(range, destination.Length);
        if (!valid.IsSuccess) return valid;
        byte[] buffer = ArrayPool<byte>.Shared.Rent(range.UnitCount);
        try
        {
            lock (_gate)
            {
                var result = TransferUnsafe(range, buffer, write: false);
                if (result.IsSuccess) buffer.AsSpan(0, range.UnitCount).CopyTo(destination);
                return result;
            }
        }
        finally { ArrayPool<byte>.Shared.Return(buffer); }
    }

    /// <summary>Writes one bounded native user-memory range; success is not controller acknowledgement.</summary>
    public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source)
    {
        var valid = ValidateRange(range, source.Length);
        if (!valid.IsSuccess) return valid;
        byte[] buffer = ArrayPool<byte>.Shared.Rent(range.UnitCount);
        try
        {
            source[..range.UnitCount].CopyTo(buffer);
            lock (_gate) return TransferUnsafe(range, buffer, write: true);
        }
        finally { ArrayPool<byte>.Shared.Return(buffer); }
    }

    private IoResult ValidateRange(RegisterRange range, int bufferLength)
    {
        if (range.Area != PowerPmacAreas.UserMemory) return IoResult.Invalid("Unknown Power PMAC area.");
        if (range.UnitCount is <= 0 or > 8192 || range.StartUnit < 0 || range.StartUnit > _endpoint.UserMemoryBytes - range.UnitCount)
            return IoResult.Invalid("Power PMAC range exceeds its capacity or transfer limit.");
        return bufferLength < range.UnitCount ? IoResult.Invalid("Buffer is too small.") : IoResult.Ok();
    }

    private IoResult TransferUnsafe(RegisterRange range, byte[] buffer, bool write)
    {
        if (!_open) return IoResult.Offline();
        bool locked = false;
        IoResult result = IoResult.Failed("User-memory transfer did not complete.");
        try
        {
            uint code = _endpoint.UseUserMemoryLock ? NativeMethods.DTKLockUserMem(_deviceId) : 0;
            if (code != 0) return IoResult.Native(code, "DTKLockUserMem failed.");
            locked = _endpoint.UseUserMemoryLock;
            code = write
                ? _setMemoryNative(_deviceId, checked((uint)range.StartUnit), range.UnitCount, buffer)
                : _getMemoryNative(_deviceId, checked((uint)range.StartUnit), range.UnitCount, buffer);
            result = code == 0 ? IoResult.Ok(range.UnitCount) : IoResult.Native(code, "Power PMAC user-memory transfer failed.");
        }
        catch (Exception ex) { result = IoResult.Failed(ex.Message); }
        finally
        {
            if (locked)
            {
                try
                {
                    uint code = NativeMethods.DTKUnlockUserMem(_deviceId);
                    if (code != 0)
                        result = IncludeSecondaryFailure(result, IoResult.Native(code, "DTKUnlockUserMem failed. Transfer completion is uncertain."));
                }
                catch (Exception ex) { result = IncludeSecondaryFailure(result, IoResult.Failed("DTKUnlockUserMem failed. " + ex.Message)); }
            }
        }
        return result;
    }

    /// <summary>Bits are views within byte/word values, rather than a separate native bit address space.</summary>
    public IoResult ReadBits(RegisterBitRange range, Span<byte> packedDestination)
        => IoResult.Unsupported("Define a bit view over the byte-addressed Power PMAC user-memory area.");

    /// <summary>The runtime preserves unrelated bits using owned masked read/modify/write transfers.</summary>
    public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> packedSource)
        => IoResult.Unsupported("Define a bit view over the byte-addressed Power PMAC user-memory area.");

    /// <summary>Disposes only after native cleanup succeeds; failed cleanup remains retryable.</summary>
    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed) return;
            var result = CloseUnsafe();
            if (!result.IsSuccess) throw new InvalidOperationException($"Power PMAC cleanup failed ({result.NativeCode}). {result.Message}");
            _disposed = true;
        }
    }

    private IoResult CloseAfterOpenFailure(IoResult failure) => IncludeSecondaryFailure(failure, CloseUnsafe());

    private static IoResult IncludeSecondaryFailure(IoResult primary, IoResult secondary)
    {
        if (secondary.IsSuccess) return primary;
        if (primary.IsSuccess) return secondary;
        return primary with { Message = $"{primary.Message} {secondary.Message} (native code {secondary.NativeCode})" };
    }

    private IoResult CloseUnsafe()
    {
        _open = false;
        if (_deviceId == uint.MaxValue) return IoResult.Ok();
        IoResult disconnect;
        try
        {
            uint code = _disconnectNative(_deviceId);
            disconnect = code == 0 ? IoResult.Ok() : IoResult.Native(code, "DTKDisconnect failed.");
        }
        catch (Exception) { disconnect = IoResult.Failed("DTKDisconnect threw."); }
        try
        {
            uint code;
            lock (RegistryGate) code = _closeNative(_deviceId);
            if (code != 0)
                return IncludeSecondaryFailure(IoResult.Native(code, "DTKPowerPmacClose failed. The handle is retained."), disconnect);
            _deviceId = uint.MaxValue;
            return disconnect;
        }
        catch (Exception ex)
        {
            return IncludeSecondaryFailure(IoResult.Failed("DTKPowerPmacClose threw. The handle is retained. " + ex.Message), disconnect);
        }
    }

    private static class NativeMethods
    {
        private const string Library = "PowerPmac64.dll";

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern uint DTKPowerPmacOpen(uint dwIPAddress, uint uMode);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern uint DTKPowerPmacClose(uint uDeviceID);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern uint DTKConnect(uint uDeviceID);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern uint DTKDisconnect(uint uDeviceID);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern uint DTKIsConnected(uint uDeviceID, out int connected);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern uint DTKSetTimeout(uint uDeviceID, uint uSendTimeout, uint uReceiveTimeout);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern uint DTKGetUserMem(uint uDeviceID, uint uAddress, int nSize, [Out] byte[] pValue);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern uint DTKSetUserMem(uint uDeviceID, uint uAddress, int nSize, [In] byte[] pValue);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern uint DTKLockUserMem(uint uDeviceID);

        [DllImport(Library, CallingConvention = CallingConvention.Cdecl)]
        internal static extern uint DTKUnlockUserMem(uint uDeviceID);
    }
}
