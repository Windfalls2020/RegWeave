using System.Buffers.Binary;
using System.Text;
using RegWeave.Codecs;
using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Runtime;
using RegWeave.Transports;

internal static class PayloadCodecContracts
{
    private sealed record JointPair(double First, double Second) : IBoundedPayload { public long RetainedBytes => 64; }
    private sealed class JointCodec : IPayloadCodec<JointPair>
    {
        public int ByteCount => 16;
        public JointPair Decode(ReadOnlySpan<byte> source)
        {
            if (source.Length != ByteCount) throw new FormatException();
            double first = BinaryPrimitives.ReadDoubleLittleEndian(source), second = BinaryPrimitives.ReadDoubleLittleEndian(source[8..]);
            if (!double.IsFinite(first) || !double.IsFinite(second)) throw new FormatException();
            return new(first, second);
        }
        public void Encode(JointPair value, Span<byte> destination)
        { BinaryPrimitives.WriteDoubleLittleEndian(destination, value.First); BinaryPrimitives.WriteDoubleLittleEndian(destination[8..], value.Second); }
    }
    private static void Check(bool good) { if (!good) throw new Exception("Payload codec contract failed."); }
    private static void Reject(Action action) { try { action(); } catch (Exception e) when (e is ArgumentException or FormatException) { return; } throw new Exception("Malformed text was accepted."); }
    private sealed class PublishedSignal : ICachedSignal<int>
    {
        public string SignalId => "Native.Symbol";
        public Guid EndpointInstanceId { get; } = Guid.NewGuid();
        public SignalSample<int> Sample;
        public bool TryRead(out SignalSample<int> sample) { sample = Sample; return sample.HasValue; }
    }
    private static void ProjectionContracts()
    {
        var source = new PublishedSignal();
        var now = DateTimeOffset.UtcNow;
        source.Sample = SignalSample<int>.FromReadBack(42, now, TimeSpan.Zero, 1)
            .WithSourceMetadata(now.AddSeconds(-2), now.AddSeconds(-1), 123);
        int decodes = 0;
        var projection = source.Map(value => { Interlocked.Increment(ref decodes); if (value < 0) throw new FormatException(); return value * 2; });
        Check(projection.GetValueOrThrow() == 84); // Warm one publication before concurrent readers.
        Parallel.For(0, 1000, _ => Check(projection.GetValueOrThrow() == 84));
        Check(decodes == 1 && projection.EndpointInstanceId == source.EndpointInstanceId);
        projection.TryRead(out var good);
        Check(good.SourceTimestamp == source.Sample.SourceTimestamp && good.ServerTimestamp == source.Sample.ServerTimestamp && good.NativeStatusCode == 123);
        source.Sample = SignalSample<int>.FromReadBack(42, now, TimeSpan.FromSeconds(5), 1, SignalQuality.Stale);
        Check(!projection.TryRead(out var stale) && stale.Quality == SignalQuality.Stale && stale.Age == TimeSpan.FromSeconds(5));
        source.Sample = SignalSample<int>.Unavailable(SignalQuality.Disconnected);
        Check(projection.GetValueOrNull() == null);
        source.Sample = SignalSample<int>.FromReadBack(-1, now, TimeSpan.Zero, 2);
        Check(!projection.TryRead(out var invalid) && invalid.Quality == SignalQuality.InvalidData);
        Check(!projection.TryRead(out _) && decodes == 2);
        source.Sample = SignalSample<int>.FromReadBack(7, now, TimeSpan.Zero, 3);
        Check(projection.GetValueOrThrow() == 14 && decodes == 3);
        // Common scalar cached projections should not allocate during steady-state reads.
        // Warm the measured loop as well as the projection; tiered/JIT/monitor setup is not steady-state work.
        for (int i = 0; i < 10000; i++) projection.TryRead(out _);
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10000; i++) projection.TryRead(out _);
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        if (allocated != 0) throw new Exception($"Warm scalar projection allocated {allocated} bytes across 10000 reads.");
    }
    public static void Run()
    {
        ProjectionContracts();
        foreach (var encoding in new[] { Encoding.UTF8, Encoding.Unicode, Encoding.BigEndianUnicode })
        foreach (int prefix in new[] { 0, 1, 2, 4 })
        foreach (var order in new[] { ByteOrder.Little, ByteOrder.Big })
        {
            var text = new TextPayloadCodec(64, encoding, prefix, order);
            byte[] bytes = new byte[64]; text.Encode("玻璃 A ", bytes); Check(text.Decode(bytes) == "玻璃 A ");
            text.Encode("", bytes); Check(text.Decode(bytes) == "");
            Reject(() => text.Encode(new string('X', 100), bytes));
        }
        var ascii = new TextPayloadCodec(8, Encoding.ASCII);
        Reject(() => ascii.Encode("玻璃", new byte[8]));
        Reject(() => ascii.Decode(new byte[] { 255, 0, 0, 0, 0, 0, 0, 0 }));
        var utf8 = new TextPayloadCodec(8, Encoding.UTF8, 1);
        Reject(() => utf8.Decode(new byte[] { 8, 0, 0, 0, 0, 0, 0, 0 }));
        Reject(() => utf8.Decode(new byte[] { 1, 255, 0, 0, 0, 0, 0, 0 }));
        Reject(() => new TextPayloadCodec(3, Encoding.Unicode));
        var asciiBinding = new RegisterBinding(new("Bytes", 0), BuiltInValueTypes.Ascii, new(8, 8));
        Reject(() => RegisterCodec.Encode(asciiBinding, "too long text", new byte[8]));
        Reject(() => RegisterCodec.Encode(asciiBinding, "玻璃", new byte[8]));
        Reject(() => RegisterCodec.Decode<string>(asciiBinding, new byte[] { 255, 0, 0, 0, 0, 0, 0, 0 }));
        foreach (var order in new[] { UnitOrder.LowUnitFirst, UnitOrder.HighUnitFirst })
        foreach (var byteOrder in new[] { ByteOrder.Little, ByteOrder.Big })
        {
            var textBinding = new RegisterBinding(new("Words", 0), BuiltInValueTypes.Ascii, new(16, 4, byteOrder, order));
            var padded = Enumerable.Repeat((byte)0xFF, 8).ToArray();
            RegisterCodec.Encode(textBinding, "OK", padded);
            Check(padded.Count(b => b == 0) == 6 && RegisterCodec.Decode<string>(textBinding, padded) == "OK");
            RegisterCodec.Encode(textBinding, "", padded);
            Check(padded.All(b => b == 0) && RegisterCodec.Decode<string>(textBinding, padded) == "");
        }
        var cat = new RegisterAreaCatalog(); cat.Register(new("Bytes", RegisterAddressingMode.Unit, 8, 32));
        using var device = new ControllerDevice("Payload fixture", cat, new InMemoryRegisterTransport(cat));
        var definition = new RegisterDefinition<byte[]>("Joints", new(new("Bytes", 0), BuiltInValueTypes.Bytes, new(8, 16)), RegisterAccess.ReadOnly);
        var input = device.Input(definition); var codec = new JointCodec();
        var mapped = input.Map(codec);
        Check(mapped.ReadSnapshot().IsGood); // Explicit simulation publishes an initialized zero image.
        var output = device.Output(new RegisterDefinition<byte[]>("Command", new(new("Bytes", 16), BuiltInValueTypes.Bytes, new(8, 16)), RegisterAccess.ReadWrite), OutputDeliveryPolicy.HeldState);
        var value = new JointPair(1.25, -2.5); byte[] payload = new byte[16]; codec.Encode(value, payload);
        device.SetSimulatedValue(definition, payload);
        input.TryRead(out var raw); var decoded = mapped.ReadSnapshot();
        Check(decoded.IsGood && decoded.Value == value && decoded.Version == raw.Version && decoded.Source == raw.Source && decoded.UpdatedAt == raw.UpdatedAt);
        output.StagePayload(value, codec); Check(output.TryReadDesired(out var desired) && codec.Decode(desired.Value) == value);
        Reject(() => output.StagePayload("玻璃", new TextPayloadCodec(16, Encoding.ASCII)));
        Check(output.TryReadDesired(out var unchanged) && unchanged.Revision == desired.Revision && codec.Decode(unchanged.Value) == value);
        BinaryPrimitives.WriteDoubleLittleEndian(payload, double.NaN); device.SetSimulatedValue(definition, payload);
        decoded = mapped.ReadSnapshot(); Check(!decoded.HasValue && decoded.Quality == SignalQuality.InvalidData);
        Reject(() => input.Map(new TextPayloadCodec(8, Encoding.UTF8)));
        var asciiInput = device.Input(new RegisterDefinition<string>("Text", asciiBinding, RegisterAccess.ReadOnly));
        payload[0] = 255; device.SetSimulatedValue(definition, payload);
        Check(!asciiInput.TryRead(out var invalidText) && invalidText.Quality == SignalQuality.InvalidData);
        device.Start(); Check(SpinWait.SpinUntil(() => device.IsConnected, TimeSpan.FromSeconds(3))); device.Stop();
        Check(!mapped.ReadSnapshot().HasValue);
        device.Dispose(); Check(true);
    }
}
