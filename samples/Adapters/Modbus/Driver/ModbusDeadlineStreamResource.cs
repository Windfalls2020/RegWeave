#nullable enable
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Net.Sockets;
using NModbus.IO;

namespace RegWeave.Examples.Modbus;

/// <summary>One worker-owned monotonic budget across request, fragments and ACK read-again calls.</summary>
internal sealed class ModbusDeadlineStreamResource : IStreamResource
{
    private readonly IStreamResource _inner;
    private readonly TimeProvider _clock;
    private readonly TimeSpan _interFrameDelay;
    private readonly Action<int> _sleep;
    private long _started;
    private long? _previousExchangeEnd;
    private double _budgetMs;
    private bool _active, _disposed;
    private int _readTimeout, _writeTimeout;

    internal ModbusDeadlineStreamResource(IStreamResource inner, TimeProvider? clock = null,
        TimeSpan interFrameDelay = default, Action<int>? sleep = null)
    {
        _inner = inner ?? throw new ArgumentNullException(nameof(inner));
        _clock = clock ?? TimeProvider.System;
        _interFrameDelay = interFrameDelay;
        _sleep = sleep ?? Thread.Sleep;
        _readTimeout = inner.ReadTimeout;
        _writeTimeout = inner.WriteTimeout;
    }

    internal int ResponseBytes { get; private set; }

    public int InfiniteTimeout => _inner.InfiniteTimeout;
    public int ReadTimeout
    {
        get => _readTimeout;
        set { ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value); _inner.ReadTimeout = value; _readTimeout = value; }
    }
    public int WriteTimeout
    {
        get => _writeTimeout;
        set { ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value); _inner.WriteTimeout = value; _writeTimeout = value; }
    }

    internal ExchangeScope BeginExchange()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_active) throw new InvalidOperationException("Modbus exchange is already active.");
        if (_previousExchangeEnd is { } previous)
        {
            // The OS may wake early. Keep the serial quiet interval outside the new I/O budget.
            TimeSpan remaining;
            while ((remaining = _interFrameDelay - _clock.GetElapsedTime(previous)) > TimeSpan.Zero)
                _sleep((int)Math.Ceiling(remaining.TotalMilliseconds));
        }

        ResponseBytes = 0;
        // Add in long arithmetic; valid endpoint timeouts must not overflow the total budget.
        _budgetMs = (long)_readTimeout + _writeTimeout;
        _started = _clock.GetTimestamp();
        _active = true;
        return new ExchangeScope(this);
    }

    internal void EnsureWithinDeadline() => _ = RemainingMilliseconds();

    private int RemainingMilliseconds()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (!_active) throw new InvalidOperationException("Modbus I/O requires an active exchange.");
        double remaining = _budgetMs - _clock.GetElapsedTime(_started).TotalMilliseconds;
        if (remaining <= 0) throw new TimeoutException("Modbus exchange deadline expired.");
        return (int)Math.Min(int.MaxValue, Math.Ceiling(remaining));
    }

    public int Read(byte[] buffer, int offset, int count)
    {
        _inner.ReadTimeout = Math.Min(_readTimeout, RemainingMilliseconds());
        int read;
        try { read = _inner.Read(buffer, offset, count); }
        catch (IOException ex) when (ex.InnerException is SocketException { SocketErrorCode: SocketError.TimedOut })
        { throw new TimeoutException("Modbus stream read timed out.", ex); }
        ResponseBytes += read;
        EnsureWithinDeadline();
        return read;
    }

    public void Write(byte[] buffer, int offset, int count)
    {
        _inner.WriteTimeout = Math.Min(_writeTimeout, RemainingMilliseconds());
        try { _inner.Write(buffer, offset, count); }
        catch (IOException ex) when (ex.InnerException is SocketException { SocketErrorCode: SocketError.TimedOut })
        { throw new TimeoutException("Modbus stream write timed out.", ex); }
        EnsureWithinDeadline();
    }

    public void DiscardInBuffer()
    {
        EnsureWithinDeadline();
        _inner.DiscardInBuffer();
        EnsureWithinDeadline();
    }

    public void Dispose()
    {
        if (_disposed) return;
        if (_active) throw new InvalidOperationException("Cannot dispose an active Modbus exchange.");
        _inner.Dispose();
        _disposed = true;
    }

    internal readonly struct ExchangeScope(ModbusDeadlineStreamResource owner) : IDisposable
    {
        public void Dispose()
        {
            if (owner._interFrameDelay > TimeSpan.Zero)
                owner._previousExchangeEnd = owner._clock.GetTimestamp();
            owner._active = false;
        }
    }
}
