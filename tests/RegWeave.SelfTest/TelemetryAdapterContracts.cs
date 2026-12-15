using System.Buffers.Binary;
using System.Reactive.Linq;
using System.Text;
using System.Text.Json;
using RegWeave.Core;
using RegWeave.Runtime;

// Byte fixtures only. The adapters use ordinary native signal contracts and open no sockets.
internal static class TelemetryAdapterContracts
{
    public static void RtdeNegotiatesOneRecipeForTypedProjections() => RtdeAsync().GetAwaiter().GetResult();
    public static void SrcPollsBoundedCorrelatedStatusReplies() => SrcAsync().GetAwaiter().GetResult();

    private static async Task RtdeAsync()
    {
        foreach (Field[] fields in new[] { new[] { Field.Joints, Field.Uptime }, new[] { Field.Uptime, Field.SpeedScaling } })
        {
            int setups = 0;
            byte[] Respond(byte[] request)
            {
                Check(BinaryPrimitives.ReadUInt16BigEndian(request) == request.Length, "RTDE request length was wrong.");
                switch (request[2])
                {
                    case (byte)'V':
                        Check(request.AsSpan(3).SequenceEqual(new byte[] { 0, 2 }), "Expected protocol version 2.");
                        return Packet((byte)'V', [1]);
                    case (byte)'O':
                        setups++;
                        string names = Encoding.ASCII.GetString(request.AsSpan(11));
                        Check(names == string.Join(",", fields.Select(FieldName)), "The selected fields were not enrolled in one recipe.");
                        return Packet((byte)'O', new byte[] { 4 }.Concat(Encoding.ASCII.GetBytes(string.Join(",", fields.Select(FieldType)))).ToArray());
                    case (byte)'S':
                        double[] values = fields.SelectMany(field => field switch
                        {
                            Field.Uptime => new[] { 38.5 },
                            Field.SpeedScaling => new[] { 0.75 },
                            _ => new[] { 0.1, 0.2, 0.3, 0.4, 0.5, 0.6 }
                        }).ToArray();
                        var frame = new byte[1 + values.Length * sizeof(double)];
                        frame[0] = 4;
                        for (int i = 0; i < values.Length; i++)
                            BinaryPrimitives.WriteDoubleBigEndian(frame.AsSpan(1 + i * sizeof(double)), values[i]);
                        return Packet((byte)'S', [1]).Concat(Packet((byte)'U', frame)).ToArray();
                    default: throw new InvalidOperationException("Unexpected request in the read-only RTDE fixture.");
                }
            }

            var peer = new ScriptedStream(Respond);
            await using var session = new NodeSession<TelemetryItem>(new RtdeProbe(peer, fields));
            var frame = session.Input<RtdeFrame>("RTDE.Frame", TelemetryItem.Frame, TimeSpan.FromSeconds(10));
            var uptime = frame.Map(value => value.Uptime);
            var display = frame.Map(value => value.Joints?.J0 ?? value.SpeedScaling);
            using var displayObserver = display.Observe().Subscribe(_ => { });
            using var uptimeObserver = uptime.Observe().Subscribe(_ => { });
            await session.StartAsync();
            await session.WaitForReadyAsync().WaitAsync(TimeSpan.FromSeconds(5));
            await Wait(() => uptime.TryGetValue(out _) && display.TryGetValue(out _));
            Check(frame.TryGetValue(out var state) && state.Uptime == 38.5 &&
                  (fields.Contains(Field.Joints) ? state.Joints?.J5 == 0.6 : state.SpeedScaling == 0.75),
                "The coherent frame did not decode in recipe order.");
            Check(frame.ReadSnapshot().SourceTimestamp is null && setups == 1 && peer.Writes == 3 &&
                  session.ActiveSubscriptionCount == 1, "Observation changed the RTDE recipe or converted uptime into UTC.");
            await session.StopAsync().WaitAsync(TimeSpan.FromSeconds(5));
            Check(peer.Disposals == 1 && session.OutstandingCount == 0, "RTDE stop did not release the one owned stream.");
        }

        var incompatible = new ScriptedStream(request => request[2] == (byte)'V' ? Packet((byte)'V', [1])
            : Packet((byte)'O', [4, .. "NOT_FOUND"u8.ToArray()]));
        await using var rejected = new NodeSession<TelemetryItem>(new RtdeProbe(incompatible, [Field.Uptime]));
        rejected.Input<RtdeFrame>("Frame", TelemetryItem.Frame, TimeSpan.FromSeconds(10));
        await rejected.StartAsync();
        await RejectAsync<InvalidDataException>(() => rejected.WaitForReadyAsync());
        await rejected.StopAsync().WaitAsync(TimeSpan.FromSeconds(5));
        Check(incompatible.Writes == 2 && incompatible.Disposals == 1, "An incompatible RTDE recipe started streaming or leaked the socket owner.");
    }

    private static async Task SrcAsync()
    {
        var peer = new ScriptedStream(request =>
        {
            Check(request.Length == 16 && request[0] == 0x5A && request[1] == 1 &&
                  BinaryPrimitives.ReadUInt32BigEndian(request.AsSpan(4)) == 0 &&
                  BinaryPrimitives.ReadUInt16BigEndian(request.AsSpan(8)) == 1011, "Expected only the SRC area status query.");
            return SrcReply(request, """{"area_ids":["A","B"]}"""u8);
        });
        await using (var session = new NodeSession<TelemetryItem>(new SrcAreaProbe(peer)))
        {
            var area = session.PolledInput<SrcAreaStatus>("Areas", TelemetryItem.Frame, TimeSpan.FromHours(1),
                TimeSpan.FromSeconds(10), maximumValueBytes: 192);
            var count = area.Map(value => value.Count);
            using var observer = count.Observe().Subscribe(_ => { });
            await session.StartAsync();
            await session.WaitForReadyAsync().WaitAsync(TimeSpan.FromSeconds(5));
            await Wait(() => count.TryGetValue(out var value) && value == 2);
            Check(peer.Writes == 1 && area.GetValueOrNull()?.FirstId == "A", "Polling duplicated the query or lost the typed reply.");
            await session.StopAsync().WaitAsync(TimeSpan.FromSeconds(5));
            Check(peer.Disposals == 1 && session.OutstandingCount == 0, "SRC stop did not release the stream.");
        }
        foreach (string fault in new[] { "sequence", "length", "schema" })
        {
            var failedPeer = new ScriptedStream(request =>
            {
                byte[] result = SrcReply(request, "{}"u8);
                if (fault == "sequence") result[3] ^= 1;
                if (fault == "length") BinaryPrimitives.WriteUInt32BigEndian(result.AsSpan(4), 2049);
                return result;
            });
            var session = new NodeSession<TelemetryItem>(new SrcAreaProbe(failedPeer));
            var area = session.PolledInput<SrcAreaStatus>("Areas", TelemetryItem.Frame, TimeSpan.FromSeconds(1),
                TimeSpan.FromSeconds(10), maximumValueBytes: 192);
            await session.StartAsync();
            await RejectAsync<InvalidDataException>(() => session.InputCompletion);
            Check(!area.TryGetValue(out _) && failedPeer.Writes == 1, "An invalid SRC response reported a good sample or resent the query.");
            await RejectAsync<InvalidDataException>(() => session.StopAsync());
            Check(failedPeer.Disposals == 1 && session.OutstandingCount == 0, "The failed SRC poll retained stream ownership.");
        }
    }

    private enum TelemetryItem { Frame }
    private enum Field { Uptime, Joints, SpeedScaling }
    private static string FieldName(Field field) => field switch
    {
        Field.Uptime => "timestamp", Field.Joints => "actual_q", Field.SpeedScaling => "speed_scaling",
        _ => throw new ArgumentOutOfRangeException(nameof(field))
    };
    private static string FieldType(Field field) => field == Field.Joints ? "VECTOR6D" : "DOUBLE";
    private readonly record struct RtdeFrame(double Uptime, JointPositions? Joints, double? SpeedScaling);
    private readonly record struct JointPositions(double J0, double J1, double J2, double J3, double J4, double J5);
    private readonly record struct SrcAreaStatus(int Count, string? FirstId) : IBoundedPayload
    {
        public long RetainedBytes => 64L + 2L * (FirstId?.Length ?? 0);
    }

    private sealed class RtdeProbe(Stream stream, Field[] fields) : INodeTransport<TelemetryItem>
    {
        private readonly Field[] _fields = fields.ToArray();
        private readonly byte[] _header = new byte[3];
        private readonly byte[] _payload = new byte[512];
        private byte _recipe;
        public NodeCapabilities Capabilities => NodeCapabilities.Subscribe;
        public int MaxBatchSize => 1;

        public async ValueTask OpenAsync(CancellationToken token)
        {
            if (!_fields.Contains(Field.Uptime) || _fields.Distinct().Count() != _fields.Length)
                throw new InvalidDataException("The telemetry recipe requires one timestamp and unique fields.");
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
            deadline.CancelAfter(TimeSpan.FromSeconds(2));
            token = deadline.Token;
            await stream.WriteAsync(Packet((byte)'V', [0, 2]), token);
            if (await ReadPacket((byte)'V', token) != 1 || _payload[0] != 1)
                throw new InvalidDataException("The RTDE peer declined protocol version 2.");
            byte[] names = Encoding.ASCII.GetBytes(string.Join(",", _fields.Select(FieldName)));
            var request = new byte[sizeof(double) + names.Length];
            BinaryPrimitives.WriteDoubleBigEndian(request, 20);
            names.CopyTo(request, sizeof(double));
            await stream.WriteAsync(Packet((byte)'O', request), token);
            int count = await ReadPacket((byte)'O', token);
            if (count < 2 || _payload[0] == 0 || Encoding.ASCII.GetString(_payload, 1, count - 1) != string.Join(",", _fields.Select(FieldType)))
                throw new InvalidDataException("The RTDE output recipe returned incompatible fields.");
            _recipe = _payload[0];
            await stream.WriteAsync(Packet((byte)'S', []), token);
            if (await ReadPacket((byte)'S', token) != 1 || _payload[0] != 1)
                throw new InvalidDataException("The RTDE peer declined telemetry streaming.");
        }

        public async IAsyncEnumerable<SignalSample<T>> ObserveAsync<T>(TelemetryItem node,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken token)
        {
            if (node != TelemetryItem.Frame || typeof(T) != typeof(RtdeFrame)) throw new NotSupportedException();
            long version = 0;
            int expected = 1 + _fields.Sum(field => field == Field.Joints ? 48 : 8);
            while (!token.IsCancellationRequested)
            {
                if (await ReadPacket((byte)'U', token) != expected || _payload[0] != _recipe)
                    throw new InvalidDataException("An RTDE data packet did not match the negotiated recipe.");
                int offset = 1;
                double uptime = 0;
                double? speed = null;
                JointPositions? joints = null;
                foreach (var field in _fields)
                {
                    if (field == Field.Uptime) uptime = NextDouble(ref offset);
                    else if (field == Field.SpeedScaling) speed = NextDouble(ref offset);
                    else joints = new(NextDouble(ref offset), NextDouble(ref offset), NextDouble(ref offset),
                        NextDouble(ref offset), NextDouble(ref offset), NextDouble(ref offset));
                }
                var value = new RtdeFrame(uptime, joints, speed);
                yield return SignalSample<T>.FromReadBack((T)(object)value, DateTimeOffset.UtcNow, TimeSpan.Zero, ++version);
            }
        }

        private double NextDouble(ref int offset)
        {
            double value = BinaryPrimitives.ReadDoubleBigEndian(_payload.AsSpan(offset));
            offset += sizeof(double);
            return double.IsFinite(value) ? value : throw new InvalidDataException("Non-finite RTDE telemetry.");
        }

        private async ValueTask<int> ReadPacket(byte kind, CancellationToken token)
        {
            await stream.ReadExactlyAsync(_header, token);
            int count = BinaryPrimitives.ReadUInt16BigEndian(_header) - _header.Length;
            if (count < 0 || count > _payload.Length || _header[2] != kind)
                throw new InvalidDataException("Unexpected RTDE packet envelope.");
            await stream.ReadExactlyAsync(_payload.AsMemory(0, count), token);
            return count;
        }

        public ValueTask DisposeAsync() => stream.DisposeAsync();
    }

    private sealed class SrcAreaProbe(Stream stream) : INodeTransport<TelemetryItem>
    {
        private readonly byte[] _header = new byte[16];
        private readonly byte[] _payload = new byte[2048];
        private ushort _sequence;
        private long _version;
        public NodeCapabilities Capabilities => NodeCapabilities.Read;
        public int MaxBatchSize => 1;
        public ValueTask OpenAsync(CancellationToken token) => ValueTask.CompletedTask;

        public async ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<TelemetryItem> nodes, CancellationToken token)
        {
            if (nodes.Length != 1 || nodes.Span[0] != TelemetryItem.Frame || typeof(T) != typeof(SrcAreaStatus))
                throw new NotSupportedException();
            // The test follows the older public framing example. The response profile is fixture-specific.
            ushort expected = unchecked(++_sequence);
            Array.Clear(_header);
            _header[0] = 0x5A;
            _header[1] = 1;
            BinaryPrimitives.WriteUInt16BigEndian(_header.AsSpan(2), expected);
            BinaryPrimitives.WriteUInt16BigEndian(_header.AsSpan(8), 1011);
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
            deadline.CancelAfter(TimeSpan.FromSeconds(2));
            await stream.WriteAsync(_header, deadline.Token);
            await stream.ReadExactlyAsync(_header, deadline.Token);
            uint length = BinaryPrimitives.ReadUInt32BigEndian(_header.AsSpan(4));
            if (_header[0] != 0x5A || _header[1] != 1 || length == 0 || length > _payload.Length ||
                BinaryPrimitives.ReadUInt16BigEndian(_header.AsSpan(2)) != expected ||
                BinaryPrimitives.ReadUInt16BigEndian(_header.AsSpan(8)) != 11011)
                throw new InvalidDataException("Unexpected SRC status envelope or response identity.");
            await stream.ReadExactlyAsync(_payload.AsMemory(0, (int)length), deadline.Token);
            using var json = JsonDocument.Parse(_payload.AsMemory(0, (int)length), new JsonDocumentOptions { MaxDepth = 8 });
            if (json.RootElement.ValueKind != JsonValueKind.Object || !json.RootElement.TryGetProperty("area_ids", out var ids)
                || ids.ValueKind != JsonValueKind.Array || ids.GetArrayLength() > 64)
                throw new InvalidDataException("The SRC fixture expected a bounded area_ids array.");
            string? firstId = null;
            foreach (var id in ids.EnumerateArray())
            {
                if (id.ValueKind != JsonValueKind.String || id.GetString() is not { Length: <= 64 } name)
                    throw new InvalidDataException("Unexpected SRC area ID.");
                firstId ??= name;
            }
            var status = new SrcAreaStatus(ids.GetArrayLength(), firstId);
            return [SignalSample<T>.FromReadBack((T)(object)status, DateTimeOffset.UtcNow, TimeSpan.Zero, ++_version)];
        }

        public ValueTask DisposeAsync() => stream.DisposeAsync();
    }

    private static byte[] Packet(byte kind, ReadOnlySpan<byte> body)
    {
        var bytes = new byte[3 + body.Length];
        BinaryPrimitives.WriteUInt16BigEndian(bytes, checked((ushort)bytes.Length));
        bytes[2] = kind;
        body.CopyTo(bytes.AsSpan(3));
        return bytes;
    }

    private static byte[] SrcReply(byte[] request, ReadOnlySpan<byte> body)
    {
        var bytes = new byte[16 + body.Length];
        request.AsSpan(0, 4).CopyTo(bytes);
        BinaryPrimitives.WriteUInt32BigEndian(bytes.AsSpan(4), (uint)body.Length);
        BinaryPrimitives.WriteUInt16BigEndian(bytes.AsSpan(8), 11011);
        body.CopyTo(bytes.AsSpan(16));
        return bytes;
    }

    private sealed class ScriptedStream(Func<byte[], byte[]> respond) : Stream
    {
        private byte[] _pending = [];
        private int _offset;
        public int Writes, Disposals;
        public override bool CanRead => true;
        public override bool CanWrite => true;
        public override bool CanSeek => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        protected override void Dispose(bool disposing) { if (disposing) Disposals++; base.Dispose(disposing); }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken token = default)
        {
            token.ThrowIfCancellationRequested();
            if (buffer.IsEmpty) return 0;
            if (_offset == _pending.Length)
                await Task.Delay(Timeout.Infinite, token);
            int count = Math.Min(Math.Min(2, buffer.Length), _pending.Length - _offset);
            _pending.AsMemory(_offset, count).CopyTo(buffer);
            _offset += count;
            return count;
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken token = default)
        {
            token.ThrowIfCancellationRequested();
            Check(_offset == _pending.Length, "The adapter overlapped physical exchanges.");
            Writes++;
            _pending = respond(buffer.ToArray());
            _offset = 0;
            return ValueTask.CompletedTask;
        }
    }

    private static async Task Wait(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!condition()) await Task.Delay(5, deadline.Token);
    }

    private static async Task RejectAsync<T>(Func<Task> action) where T : Exception
    {
        try { await action().WaitAsync(TimeSpan.FromSeconds(5)); }
        catch (T) { return; }
        throw new InvalidOperationException($"Expected {typeof(T).Name}.");
    }

    private static void Check(bool condition, string message)
    {
        if (!condition) throw new InvalidOperationException(message);
    }
}
