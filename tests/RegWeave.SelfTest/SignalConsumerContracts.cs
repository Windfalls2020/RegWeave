using System.Buffers.Binary;
using System.Reactive.Linq;
using System.Threading.Channels;
using RegWeave.Codecs;
using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Runtime;
using RegWeave.Transports;

internal static class SignalConsumerContracts
{
    private static void Check(bool value, string message) { if (!value) throw new Exception(message); }
    private static void Until(Func<bool> condition) => Check(SpinWait.SpinUntil(condition, TimeSpan.FromSeconds(4)), "Condition did not settle.");
    private sealed class Point<T>(SignalSample<T> initial) : ICachedSignal<T>
    {
        private readonly object _gate = new();
        internal SignalSample<T> Sample { get { lock (_gate) return initial; } set { lock (_gate) initial = value; } }
        public string SignalId => "Application value";
        public Guid EndpointInstanceId { get; } = Guid.NewGuid();
        public bool TryRead(out SignalSample<T> sample) { sample = Sample; return sample.HasValue; }
    }
    private static SignalSample<T> Good<T>(T value, long version = 1)
        => SignalSample<T>.FromReadBack(value, DateTimeOffset.UtcNow, TimeSpan.Zero, version);

    public static void UniversalValueAccessAndDiagnostics()
    {
        var zero = new Point<int>(Good(0)); var bit = new Point<bool>(Good(false));
        var text = new Point<string>(Good("")); var nullable = new Point<string?>(Good<string?>(null));
        Check(zero.TryGetValue(out int number) && number == 0 && zero.GetValueOrThrow() == 0, "Valid zero was lost.");
        Check(bit.TryGetValue(out bool value) && !value && bit.GetValueOrNull() == false, "Valid false became absence.");
        Check(text.TryGetValue(out string? actual) && actual == "", "String values require a value-type workaround.");
        Check(nullable.TryGetValue(out var nil) && nil is null, "Valid nullable payload was confused with no observation.");
        foreach (var quality in Enum.GetValues<SignalQuality>().Where(q => q != SignalQuality.Good))
        {
            zero.Sample = quality == SignalQuality.Uninitialized ? SignalSample<int>.Unavailable(quality)
                : SignalSample<int>.FromReadBack(42, DateTimeOffset.UtcNow, TimeSpan.FromSeconds(2), 2, quality)
                    .WithSourceMetadata(DateTimeOffset.UtcNow, nativeStatusCode: 123);
            Check(!zero.TryGetValue(out _) && zero.GetValueOrNull() is null, "Bad quality became an eligible value.");
            Check(zero.ReadSnapshot().HasValue == (quality != SignalQuality.Uninitialized), "Diagnostic value was hidden.");
            try { zero.GetValueOrThrow(); throw new Exception("Explicit required access accepted unavailable data."); }
            catch (SignalUnavailableException error)
            {
                Check(error.SignalId == zero.SignalId && error.Quality == quality && error.ObservationSource == zero.Sample.Source
                    && error.Age == zero.Sample.Age && error.NativeStatusCode == zero.Sample.NativeStatusCode, "Structured failure metadata was lost.");
            }
        }
        try { ((ICachedSignal<int>)null!).GetValueOrNull(); throw new Exception("Required null binding was hidden."); }
        catch (ArgumentNullException) { }
        ICachedSignal<int>? optional = null;
        Check(optional?.GetValueOrNull() is null, "Explicit optional binding failed.");
    }

    public static void OptionalOutputReadbackRequiresExplicitComposition()
    {
        var catalog = new RegisterAreaCatalog(); catalog.Register(RegisterAreaDescriptor.Bits("Outputs", 8));
        using var device = new ControllerDevice("Explicit readback", catalog, new InMemoryRegisterTransport(catalog));
        var definition = device.Define<bool>("Readable coil", "Outputs", 0);
        var output = device.Output(definition, OutputDeliveryPolicy.HeldState);
        var writeOnly = device.Output(device.Define<bool>("Write-only coil", "Outputs", 1, RegisterAccess.WriteOnly), OutputDeliveryPolicy.HeldState);
        Check(output.Observed is null && writeOnly.Observed is null, "An output silently added an observation.");
        Check(output.Observed?.GetValueOrNull() is null, "Absent readback fabricated a value.");
        var readback = device.Input(definition);
        Check(ReferenceEquals(readback, device.Input(definition)), "Explicit readback aliases were not reused.");
        output.Stage(true);
        Check(readback.TryGetValue(out var observed) && !observed && output.IsRequested(), "Intent was substituted for observed state.");
        device.Seal();
        Check(device.Runtime.ScanPlan.Monitors.Count == 1, "Output plus aliased readback expanded the scan.");
        try { device.Input(writeOnly.Definition); throw new Exception("Write-only access was upgraded to readable."); }
        catch (InvalidOperationException error) when (error.Message.Contains("write-only", StringComparison.OrdinalIgnoreCase)) { }
        device.Dispose();
        Check(!readback.TryGetValue(out _) && readback.ReadSnapshot().Quality == SignalQuality.Disconnected,
            "Disposed readback remained usable.");
    }

    public static void MixedFramesAreDiagnosticOnly()
    {
        var catalog = new RegisterAreaCatalog(); catalog.Register(RegisterAreaDescriptor.Bytes("Image", 8));
        using var device = new ControllerDevice("Mixed publication", catalog, new InMemoryRegisterTransport(catalog));
        var input = device.Input(device.Define<byte[]>("Frame", "Image", 0, layout: new(8, 8)));
        var codec = new PairCodec(); var mapped = input.Map(codec);
        device.Store.PublishUnits("Image", 0, BitConverter.GetBytes(10));
        device.Store.PublishUnits("Image", 4, BitConverter.GetBytes(20));
        var raw = input.ReadSnapshot();
        Check(raw.IsGood && !raw.IsSinglePublication && !input.TryGetValue(out _), "Mixed raw data was silently qualified.");
        Check(!mapped.TryGetValue(out _) && mapped.ReadSnapshot().Quality == SignalQuality.InvalidData && codec.Calls == 0,
            "Mixed frame reached a coupled record decoder.");
        var image = new TaskInputImage(); image.Bind(input); image.Capture();
        Check(!image.IsQualified(TimeSpan.MaxValue, TimeSpan.MaxValue), "Task image admitted mixed publication bytes.");
        var bytes = new byte[8]; BinaryPrimitives.WriteInt32LittleEndian(bytes, 10); BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(4), 20);
        device.SetSimulatedValue(input.Definition, bytes);
        Check(mapped.TryGetValue(out var pair) && pair == (10, 20) && codec.Calls == 1, "Complete frame did not recover.");
        image.Capture(); Check(image.IsQualified(TimeSpan.MaxValue, TimeSpan.MaxValue), "Complete task frame failed qualification.");
    }

    public static void MappingCapabilitiesAndRxDoNotConflict()
    {
        var plain = new Point<int>(Good(7));
        var cached = plain.Map(x => x * 2);
        Check(cached is not IObservableSignal<int> && cached.GetValueOrThrow() == 14, "Cache-only mapping advertises an unsupported capability.");
        var catalog = new RegisterAreaCatalog(); catalog.Register(RegisterAreaDescriptor.Bytes("Image", 8));
        using var device = new ControllerDevice("Map/Rx", catalog, new InMemoryRegisterTransport(catalog));
        var input = device.Input(device.Define<int>("Value", "Image", 0));
        IObservableSignal<int> mapped = input.Map(_ => 1); // Compiles with System.Reactive.Linq imported.
        int observed = 0;
        using var subscription = mapped.Observe().Where(s => s.IsGood).Select(s => s.Value).Subscribe(x => observed = x);
        Until(() => observed == 1);
        Check(mapped.GetValueOrThrow() == 1, "Map/Rx composition changed cache behavior.");
    }

    public static void BlockedSelectorCannotOwnOtherReaders()
    {
        var source = new Point<int>(Good(1));
        using var entered = new ManualResetEventSlim(); using var release = new ManualResetEventSlim();
        int calls = 0;
        var mapped = source.Map(x =>
        {
            if (Interlocked.Increment(ref calls) == 1) { entered.Set(); release.Wait(); }
            return x * 2;
        });
        var slow = Task.Run(() => mapped.ReadSnapshot());
        try
        {
            Check(entered.Wait(TimeSpan.FromSeconds(3)), "Selector did not block.");
            var fast = Task.Run(() => mapped.GetValueOrThrow());
            Check(fast.Wait(TimeSpan.FromSeconds(2)) && fast.Result == 2, "A user selector held the shared read gate.");
            source.Sample = Good(3, 2);
            Check(mapped.GetValueOrThrow() == 6, "A newer publication was blocked by an older selector.");
        }
        finally { release.Set(); }
        var obsolete = slow.WaitAsync(TimeSpan.FromSeconds(3)).GetAwaiter().GetResult();
        Check(!obsolete.IsGood && mapped.GetValueOrThrow() == 6, "Late conversion revived or cached an obsolete value.");
    }

    public static void NativeCacheLifetimeIsNonthrowing()
    {
        var channel = Channel.CreateUnbounded<SignalSample<string>>();
        var signal = new SubscriptionSignal<string>("Native.Text", token => channel.Reader.ReadAllAsync(token), TimeSpan.FromSeconds(5));
        signal.Start(); channel.Writer.TryWrite(Good("Ready"));
        Until(() => signal.TryGetValue(out var value) && value == "Ready");
        signal.DisposeAsync().AsTask().GetAwaiter().GetResult();
        Check(!signal.TryGetValue(out _) && signal.ReadSnapshot().Quality == SignalQuality.Disconnected,
            "Native cache lifetime differs from range cache lifetime.");
        int completed = 0;
        using var subscription = signal.Observe().Subscribe(_ => { }, _ => { }, () => Interlocked.Increment(ref completed));
        Until(() => completed == 1);
    }

    public static void SegmentedReadPublishesOneCompleteImage()
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(new("Image", RegisterAddressingMode.Unit, 8, 8, MaxReadUnits: 2));
        var transport = new SegmentedTransport();
        using var device = new ControllerDevice("Segmented frame", catalog, transport, TimeSpan.FromMilliseconds(5));
        var input = device.Input(device.Define<byte[]>("Frame", "Image", 0, layout: new(8, 8)));
        var mapped = input.Map(new PairCodec());
        device.Start();
        try
        {
            Check(transport.Entered.Wait(TimeSpan.FromSeconds(3)), "Second segment was not read.");
            Check(!input.ReadSnapshot().HasValue && !mapped.TryGetValue(out _), "An unfinished frame was published.");
            Thread.Sleep(25); transport.Release.Set();
            SignalSample<byte[]> complete = default;
            Until(() => { complete = input.ReadSnapshot(); return complete.IsGood && complete.IsSinglePublication; });
            Check(complete.IsSinglePublication && complete.Age >= TimeSpan.FromMilliseconds(20) && !transport.Oversized,
                "Segmented frame lost request bounds, publication coherence or acquisition age.");
            transport.Fail = true; transport.Continue.Set();
            Until(() => input.ReadSnapshot().Quality == SignalQuality.CommunicationError);
            Check(!mapped.TryGetValue(out _), "A failed segment retained a healthy coupled record.");
            transport.Fail = false;
            Until(() => mapped.TryGetValue(out _));
        }
        finally { transport.Release.Set(); transport.Continue.Set(); device.Stop(); }
        using var bounded = new ControllerDevice("Bounded image", catalog, new SegmentedTransport(),
            scanInterval: null, options: new ControllerRuntimeOptions { MaxDirectReadBytes = 4 });
        try { bounded.Input(bounded.Define<byte[]>("Too large", "Image", 0, layout: new(8, 8))); bounded.Seal(); throw new Exception("Publication byte bound was bypassed."); }
        catch (ArgumentOutOfRangeException) { }
        Check(bounded.Runtime.ScanPlan.Monitors.Count == 0, "Rejected frame mutated the scan plan.");
        using var requestBounded = new ControllerDevice("Bounded requests", catalog, new SegmentedTransport(),
            scanInterval: null, options: new ControllerRuntimeOptions { MaxDirectReadRequests = 2 });
        try { requestBounded.Input(requestBounded.Define<byte[]>("Too many requests", "Image", 0, layout: new(8, 8))); requestBounded.Seal(); throw new Exception("Publication request bound was bypassed."); }
        catch (ArgumentOutOfRangeException) { }
        Check(requestBounded.Runtime.ScanPlan.Monitors.Count == 0, "Rejected request group mutated the scan plan.");
    }

    private sealed class PairCodec : IPayloadCodec<(int, int)>
    {
        internal int Calls;
        public int ByteCount => 8;
        public (int, int) Decode(ReadOnlySpan<byte> bytes)
        { Interlocked.Increment(ref Calls); return (BinaryPrimitives.ReadInt32LittleEndian(bytes), BinaryPrimitives.ReadInt32LittleEndian(bytes[4..])); }
        public void Encode((int, int) value, Span<byte> bytes)
        { BinaryPrimitives.WriteInt32LittleEndian(bytes, value.Item1); BinaryPrimitives.WriteInt32LittleEndian(bytes[4..], value.Item2); }
    }
    private sealed class SegmentedTransport : IRegisterTransport
    {
        internal readonly ManualResetEventSlim Entered = new(), Release = new(), Continue = new();
        private int _images;
        internal volatile bool Fail, Oversized;
        public RegisterTransportCapabilities Capabilities { get; } = new();
        public IoResult Open() => IoResult.Ok(); public IoResult Close() => IoResult.Ok();
        public IoResult Probe() => IoResult.Ok(); public IoResult Recover() => IoResult.Ok();
        public IoResult Read(RegisterRange range, Span<byte> data)
        {
            if (range.UnitCount > 2) Oversized = true;
            if (range.StartUnit == 0 && Interlocked.Increment(ref _images) > 1) Continue.Wait();
            if (range.StartUnit == 2) { Entered.Set(); Release.Wait(); }
            if (range.StartUnit == 4 && Fail) return IoResult.Invalid("Injected segment failure");
            data.Fill(42); return IoResult.Ok(range.UnitCount);
        }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> data) => IoResult.Unsupported();
        public IoResult ReadBits(RegisterBitRange range, Span<byte> data) => IoResult.Unsupported();
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> data) => IoResult.Unsupported();
        public void Dispose() { Release.Set(); Continue.Set(); Entered.Dispose(); Release.Dispose(); Continue.Dispose(); }
    }
}
