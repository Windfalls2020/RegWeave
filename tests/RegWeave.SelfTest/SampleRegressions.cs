using System.Buffers.Binary;
using RegWeave.Core;
using RegWeave.Runtime;

internal static class SampleRegressions
{
    public static void Freshness()
    {
        var clock = new Clock(); var transport = new FakeTransport();
        using var runtime = Create(transport, clock);
        var input = runtime.BindInput(Word(0), TimeSpan.FromSeconds(1));
        Require(!input.TryRead(out var unknown) && !unknown.HasValue && unknown.Quality == SignalQuality.Uninitialized,
            "Unread input became a healthy default.");
        Expect<InvalidOperationException>(() => _ = unknown.Value);
        runtime.Start(); WaitOnline(runtime);
        runtime.Store.PublishUnits("W", 0, new byte[] { 42, 0 });
        Require(input.TryRead(out var good) && good.IsGood && good.Value == 42 && good.Version == 1
            && good.ObservedAt == clock.GetUtcNow() && good.Age == TimeSpan.Zero, "Fresh metadata is incorrect.");
        clock.Advance(TimeSpan.FromMilliseconds(999)); clock.ShiftUtc(TimeSpan.FromDays(-2));
        Require(input.TryRead(out var stillGood) && stillGood.IsGood && stillGood.Age == TimeSpan.FromMilliseconds(999),
            "UTC adjustment changed monotonic freshness.");
        clock.Advance(TimeSpan.FromMilliseconds(1));
        Require(input.TryRead(out var stale) && stale.Quality == SignalQuality.Stale && stale.Value == 42
            && stale.ObservedAt == good.ObservedAt && stale.Version == good.Version, "Stale sample lost historical data.");
        runtime.Stop();
        Require(input.TryRead(out var disconnected) && disconnected.Quality == SignalQuality.Disconnected
            && disconnected.Value == 42, "Stopped input lost last value or appears connected.");
    }

    public static void RangeFreshness()
    {
        var clock = new Clock(); using var runtime = Create(new FakeTransport(), clock);
        var first = runtime.BindInput(Word(0), TimeSpan.FromSeconds(1));
        var neighbor = runtime.BindInput(Word(1), TimeSpan.FromSeconds(1));
        var unread = runtime.BindInput(Word(2), TimeSpan.FromSeconds(1));
        var block = runtime.BindInput(new RegisterDefinition<byte[]>("Block", new(new("W", 0), BuiltInValueTypes.Bytes, new(16, 2)),
            RegisterAccess.ReadOnly), TimeSpan.FromSeconds(1));
        runtime.Start(); WaitOnline(runtime);
        runtime.Store.PublishUnits("W", 0, new byte[] { 1, 0, 2, 0 });
        clock.Advance(TimeSpan.FromSeconds(2));
        runtime.Store.PublishUnits("W", 1, new byte[] { 3, 0 });
        first.TryRead(out var old); neighbor.TryRead(out var fresh); unread.TryRead(out var missing); block.TryRead(out var mixed);
        Require(old.Quality == SignalQuality.Stale && old.Version == 1 && fresh.IsGood && fresh.Version == 2,
            "Neighbor publication refreshed an older address.");
        Require(!missing.HasValue && missing.Version == 0, "A neighboring address gained validity/metadata.");
        Require(mixed.HasValue && mixed.Quality == SignalQuality.Stale && mixed.Age == TimeSpan.FromSeconds(2)
            && mixed.OldestVersion == 1 && mixed.Version == 2 && !mixed.IsSinglePublication,
            "Composite sample concealed constituent age/versions.");
        runtime.Store.PublishUnits("W", 0, new byte[] { 4, 0, 5, 0 });
        block.TryRead(out var united);
        Require(united.IsGood && united.IsSinglePublication && united.Version == 3 && united.Value[2] == 5,
            "Whole-range replacement left fragmented stale metadata.");
    }

    public static void RangeFailure()
    {
        var transport = new FakeTransport(); using var runtime = Create(transport, new Clock());
        var failing = runtime.BindInput(Word(0), TimeSpan.FromHours(1));
        var healthy = runtime.BindInput(Word(1), TimeSpan.FromHours(1));
        runtime.Start(); WaitOnline(runtime);
        runtime.ReadRaw(new("W", 0, 2));
        transport.FailAt = 0;
        Expect<System.IO.IOException>(() => runtime.ReadRaw(new("W", 0, 1)));
        runtime.ReadRaw(new("W", 1, 1));
        failing.TryRead(out var bad); healthy.TryRead(out var good);
        Require(bad.HasValue && bad.Value == 7 && bad.Quality == SignalQuality.CommunicationError
            && good.IsGood, "Unrelated successful read cleared a failed point's quality.");
        transport.FailAt = -1;
        runtime.ReadRaw(new("W", 0, 1)); failing.TryRead(out var recovered);
        Require(recovered.IsGood && recovered.Version > bad.Version, "Readback did not restore failed point quality.");
    }

    public static void Restart()
    {
        var transport = new FakeTransport(); using var runtime = Create(transport, new Clock());
        var signal = runtime.BindInput(Word(0), TimeSpan.FromDays(1));
        runtime.Start(); WaitOnline(runtime); runtime.ReadRaw(new("W", 0, 1));
        signal.TryRead(out var before); runtime.Stop(); runtime.Start(); WaitOnline(runtime);
        signal.TryRead(out var old);
        Require(old.HasValue && old.Quality == SignalQuality.Stale && old.Version == before.Version,
            "Reopening transport made old observations fresh.");
        runtime.ReadRaw(new("W", 0, 1)); signal.TryRead(out var refreshed);
        Require(refreshed.IsGood && refreshed.Version > old.Version, "Existing handle failed to recover on readback.");
    }

    public static void ReconnectEpoch()
    {
        var clock = new Clock(); var transport = new FakeTransport(); using var runtime = Create(transport, clock);
        var failed = runtime.BindInput(Word(0), TimeSpan.FromDays(1));
        var untouched = runtime.BindInput(Word(1), TimeSpan.FromDays(1));
        runtime.Start(); WaitOnline(runtime); runtime.ReadRaw(new("W", 0, 2));
        untouched.TryRead(out var before); transport.OfflineAt = 0;
        Expect<System.IO.IOException>(() => runtime.ReadRaw(new("W", 0, 1)));
        failed.TryRead(out var bad);
        Require(bad.HasValue && bad.Quality == SignalQuality.CommunicationError, "Transport failure lost historical value/error.");
        clock.Advance(TimeSpan.FromSeconds(1));
        if (!SpinWait.SpinUntil(() => transport.Opens >= 2 && runtime.IsConnected, 5000))
            throw new TimeoutException("Automatic reconnect did not complete.");
        untouched.TryRead(out var old);
        Require(old.HasValue && old.Quality == SignalQuality.Stale && old.Version == before.Version
            && old.ObservedAt == before.ObservedAt, "Reconnect fabricated fresh observations for untouched points.");
        runtime.ReadRaw(new("W", 1, 1)); untouched.TryRead(out var recovered);
        Require(recovered.IsGood && recovered.Version > old.Version, "Existing handle did not recover after reconnect readback.");
    }

    public static void NoAllocationOrIo()
    {
        var transport = new FakeTransport(); using var runtime = Create(transport, new Clock());
        var signal = runtime.BindInput(Word(0), TimeSpan.FromSeconds(1));
        runtime.Start(); WaitOnline(runtime); runtime.ReadRaw(new("W", 0, 1));
        for (int i = 0; i < 10000; i++) signal.TryRead(out _);
        int calls = transport.Reads; long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10000; i++) { signal.TryRead(out var sample); if (sample.Value != 7 || !sample.IsGood) throw new Exception("Bad sample."); }
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Require(allocated == 0 && transport.Reads == calls, $"Sample reads allocated {allocated} bytes or initiated I/O.");
    }

    public static void ConcurrentPublication()
    {
        var clock = new Clock(); var catalog = new RegisterAreaCatalog();
        catalog.Register(new("W", RegisterAddressingMode.Unit, 8, 1024));
        using var runtime = new ControllerRuntime(catalog, new FakeTransport(), options: new() { TimeProvider = clock });
        var signal = runtime.BindInput(new RegisterDefinition<ulong>("AcrossPage", new(new("W", 254), BuiltInValueTypes.UInt64,
            new(8, 8)), RegisterAccess.ReadOnly), TimeSpan.FromSeconds(1));
        runtime.Start(); WaitOnline(runtime);
        using var start = new ManualResetEventSlim();
        var writer = Task.Run(() =>
        {
            byte[] bytes = new byte[8]; start.Set();
            for (ulong i = 1; i <= 4000; i++) { BinaryPrimitives.WriteUInt64LittleEndian(bytes, i); runtime.Store.PublishUnits("W", 254, bytes); }
        });
        start.Wait(); int observed = 0;
        do
        {
            if (signal.TryRead(out var sample))
            {
                Require(sample.IsGood && sample.IsSinglePublication && sample.Value == (ulong)sample.Version,
                    "Sample mixed bytes and publication metadata."); observed++;
            }
        } while (!writer.IsCompleted);
        writer.GetAwaiter().GetResult(); signal.TryRead(out var final);
        Require(final.Value == 4000 && final.Version == 4000 && observed > 0, "Concurrent publication evidence missing.");
    }

    public static void BindingAndLifetime()
    {
        var transport = new FakeTransport(); var runtime = Create(transport, new Clock());
        foreach (int bits in new[] { 8, 16, 32 })
        {
            var area = new RegisterAreaDescriptor("Image", RegisterAddressingMode.Unit, bits, 128);
            var scalar = new RegisterBinding(new("Image", 0), BuiltInValueTypes.Real32, new(bits, 32 / bits));
            scalar.ValidateAgainst(area);
            Expect<ArgumentException>(() => (scalar with { ValueByteCountOverride = 2 }).ValidateAgainst(area));
            Expect<ArgumentOutOfRangeException>(() => (scalar with { ValueByteOffset = int.MaxValue }).ValidateAgainst(area));
        }
        Expect<ArgumentOutOfRangeException>(() => runtime.BindInput(Word(0), TimeSpan.Zero));
        Expect<InvalidOperationException>(() => runtime.BindInput(new RegisterDefinition<ushort>("WriteOnly", Word(0).Binding,
            RegisterAccess.WriteOnly), TimeSpan.FromSeconds(1)));
        Expect<ArgumentOutOfRangeException>(() => runtime.BindInput(Word(99), TimeSpan.FromSeconds(1)));
        Expect<ArgumentException>(() => runtime.BindInput(new RegisterDefinition<ushort>("WrongExtent",
            Word(0).Binding with { ValueByteCountOverride = 1 }, RegisterAccess.ReadOnly), TimeSpan.FromSeconds(1)));
        transport.Capabilities = new(SupportsUnitRead: false);
        Expect<NotSupportedException>(() => runtime.BindInput(Word(0), TimeSpan.FromSeconds(1)));
        transport.Capabilities = new();
        var input = runtime.BindInput(Word(0), TimeSpan.FromSeconds(1)); runtime.Dispose();
        input.TryRead(out var disposed);
        Require(disposed.Quality == SignalQuality.Disconnected && !disposed.IsGood,
            "A disposed cached handle must remain readable without qualifying its data.");
        Expect<ObjectDisposedException>(() => runtime.BindInput(Word(1), TimeSpan.FromSeconds(1)));
    }

    public static void BitViews()
    {
        var clock = new Clock(); var catalog = new RegisterAreaCatalog();
        catalog.Register(new("P", RegisterAddressingMode.Unit, 32, 8));
        catalog.Register(new("X", RegisterAddressingMode.Bit, 1, 32));
        using var runtime = new ControllerRuntime(catalog, new FakeTransport(), options: new() { TimeProvider = clock });
        var word = runtime.BindInput(new RegisterDefinition<uint>("P0", new(new("P", 0), BuiltInValueTypes.UInt32, new(32, 1)), RegisterAccess.ReadOnly), TimeSpan.FromSeconds(1));
        var bit = runtime.BindInput(new RegisterDefinition<bool>("P0.Bit31", new(new("P", 0), BuiltInValueTypes.Bit, new(32, 1), 31), RegisterAccess.ReadOnly), TimeSpan.FromSeconds(1));
        var native = runtime.BindInput(new RegisterDefinition<bool>("X5", new(new("X", 5), BuiltInValueTypes.Bit, new(1, 1)), RegisterAccess.ReadOnly), TimeSpan.FromSeconds(1));
        var neighbor = runtime.BindInput(new RegisterDefinition<bool>("X6", new(new("X", 6), BuiltInValueTypes.Bit, new(1, 1)), RegisterAccess.ReadOnly), TimeSpan.FromSeconds(1));
        runtime.Start(); WaitOnline(runtime);
        runtime.Store.PublishUnits("P", 0, new byte[] { 0, 0, 0, 0x80 });
        runtime.Store.PublishBits("X", 5, 1, new byte[] { 1 });
        word.TryRead(out var full); bit.TryRead(out var high); native.TryRead(out var x); neighbor.TryRead(out var absent);
        Require(full.Value == 0x80000000 && high.Value && full.Version == high.Version && full.ObservedAt == high.ObservedAt
            && high.IsGood && x.IsGood && x.Value && !absent.HasValue, "Bit views lost shared physical metadata or precise coverage.");
    }

    public static void WriteEcho()
    {
        var transport = new FakeTransport(); using var runtime = Create(transport, new Clock());
        var input = runtime.BindInput(Word(0), TimeSpan.FromSeconds(1));
        runtime.Start(); WaitOnline(runtime); runtime.ReadRaw(new("W", 0, 1));
        runtime.Write(Word(0).Binding, (ushort)25); input.TryRead(out var observed);
        Require(observed.Value == 7, "Local desired edit leaked into observed sample.");
        runtime.WriteRaw(new("W", 0, 1), new byte[] { 25, 0 }); input.TryRead(out var echo);
        Require(echo.HasValue && echo.Value == 25 && echo.Source == SignalObservationSource.WriteEcho
            && !echo.IsGood && echo.ObservedAt is null, "Successful write was fabricated into healthy controller readback.");
        runtime.ReadRaw(new("W", 0, 1)); input.TryRead(out var readback);
        Require(readback.IsGood && readback.Source == SignalObservationSource.ReadBack, "Readback failed to validate write echo.");
    }

    public static void InvalidDataAndPaddedScalars()
    {
        using var runtime = Create(new FakeTransport(), new Clock());
        var timeBinding = new RegisterBinding(new("W", 0), BuiltInValueTypes.DateTime, new(16, 6));
        var time = runtime.BindInput(new RegisterDefinition<DateTime>("Time", timeBinding, RegisterAccess.ReadOnly), TimeSpan.FromSeconds(1));
        runtime.Start(); WaitOnline(runtime); runtime.Store.PublishUnits("W", 0, new byte[12]);
        Require(!time.TryRead(out var invalid) && invalid.Quality == SignalQuality.InvalidData && !invalid.IsGood,
            "Invalid wire date threw or became a healthy default.");
        byte[] encoded = new byte[12]; var value = new DateTime(2026, 10, 9, 12, 30, 45);
        RegWeave.Codecs.RegisterCodec.Encode(timeBinding, value, encoded);
        runtime.Store.PublishUnits("W", 0, encoded);
        Require(time.TryRead(out var valid) && valid.IsGood && valid.Value == value, "Corrected wire date did not recover.");
        var paddedBinding = new RegisterBinding(new("W", 8), BuiltInValueTypes.UInt16,
            new(32, 1, ByteOrder.Big)) { PhysicalUnitCountOverride = 2 };
        var padded = runtime.BindInput(new RegisterDefinition<ushort>("Padded", paddedBinding, RegisterAccess.ReadOnly), TimeSpan.FromSeconds(1));
        runtime.Store.PublishUnits("W", 8, new byte[] { 0, 0, 0x11, 0x22 });
        Require(padded.TryRead(out var subunit) && subunit.IsGood && subunit.Value == 0x1122,
            "Sub-unit scalar decode omitted physical endian padding.");
    }

    public static void CodecCompatibility()
    {
        var binding = Word(0).Binding; byte[] bytes = { 42, 0 };
        Require((ushort)RegWeave.Codecs.RegisterCodec.Decode<object>(binding, bytes) == 42
            && RegWeave.Codecs.RegisterCodec.Decode<ushort?>(binding, bytes) == 42,
            "Scalar optimization broke legacy boxed/nullable decoding.");
        Expect<InvalidCastException>(() => RegWeave.Codecs.RegisterCodec.Decode<int>(binding, bytes));
    }

    public static void MsbBitOrder()
    {
        var catalog = new RegisterAreaCatalog(); catalog.Register(new("P", RegisterAddressingMode.Unit, 32, 8,
            BitOrder: BitOrder.MostSignificantBitFirst));
        using var runtime = new ControllerRuntime(catalog, new FakeTransport());
        var binding = new RegisterBinding(new("P", 0), BuiltInValueTypes.Bit,
            new(32, 1, BitOrder: BitOrder.MostSignificantBitFirst), 0);
        var signal = runtime.BindInput(new RegisterDefinition<bool>("Msb0", binding, RegisterAccess.ReadOnly), TimeSpan.FromSeconds(1));
        runtime.Start(); WaitOnline(runtime); runtime.Store.PublishUnits("P", 0, new byte[] { 0x80, 0, 0, 0 });
        Require(signal.TryRead(out var sample) && sample.IsGood && sample.Value, "Typed BIT codec ignored MSB-first numbering.");
        runtime.WriteBit(binding, false);
        Require(runtime.Store.TryReadEffectiveUnits("P", 0, 1, new byte[4]), "Staged MSB view unavailable.");
        byte[] effective = new byte[4]; runtime.Store.TryReadEffectiveUnits("P", 0, 1, effective);
        Require(effective[0] == 0, "MSB-first stage edited the wrong physical bit.");
        var big = binding with { Layout = new(32, 1, ByteOrder.Big, BitOrder: BitOrder.MostSignificantBitFirst) };
        byte[] bigRaw = { 0, 0, 0, 0x81 };
        Require(RegWeave.Codecs.RegisterCodec.Decode<bool>(big, bigRaw), "Big-endian MSB golden value incorrect.");
        RegWeave.Codecs.RegisterCodec.SetBitValue(big, bigRaw, false);
        Require(bigRaw[3] == 1, "Big-endian MSB update lost its neighboring bit.");
        var reversedUnits = binding with { BitIndex = 8,
            Layout = new(16, 2, ByteOrder.Big, UnitOrder.HighUnitFirst, BitOrder.MostSignificantBitFirst) };
        byte[] reversedRaw = { 0, 0, 0x81, 0 };
        Require(RegWeave.Codecs.RegisterCodec.Decode<bool>(reversedUnits, reversedRaw), "Unit-order MSB golden value incorrect.");
        RegWeave.Codecs.RegisterCodec.SetBitValue(reversedUnits, reversedRaw, false);
        Require(reversedRaw[2] == 1, "Unit-order MSB update lost its neighboring bit.");
    }

    public static void FailureCoverageAndReplacement()
    {
        var transport = new FakeTransport(); using var runtime = Create(transport, new Clock());
        var missing = runtime.BindInput(Word(3), TimeSpan.FromSeconds(1));
        var good = runtime.BindInput(Word(0), TimeSpan.FromSeconds(1));
        var block = runtime.BindInput(new RegisterDefinition<byte[]>("FiveWords", new(new("W", 0), BuiltInValueTypes.Bytes, new(16, 5)),
            RegisterAccess.ReadOnly), TimeSpan.FromSeconds(1));
        runtime.Start(); WaitOnline(runtime); runtime.Store.PublishUnits("W", 0, new byte[] { 1, 0, 2, 0, 3, 0 });
        transport.FailAt = 1; Expect<System.IO.IOException>(() => runtime.ReadRaw(new("W", 1, 3)));
        runtime.ReadRaw(new("W", 4, 1));
        Require(!missing.TryRead(out var failedUnread) && failedUnread.Quality == SignalQuality.CommunicationError,
            "Unread failed range was fabricated or lost its error.");
        Require(good.TryRead(out var unaffected) && unaffected.IsGood, "Partial failure contaminated an untouched point.");
        Require(!block.TryRead(out var partial) && partial.Quality == SignalQuality.CommunicationError,
            "Partially unavailable block appeared available.");
        runtime.Store.PublishUnits("W", 0, new byte[10]);
        Require(block.TryRead(out var repaired) && repaired.IsGood && repaired.IsSinglePublication,
            "Range replacement failed to remove overlapping error/gap metadata.");
    }

    private static RegisterDefinition<ushort> Word(int index) => new($"Word{index}", new(new("W", index), BuiltInValueTypes.UInt16, new(16, 1)), RegisterAccess.ReadOnly);
    private static ControllerRuntime Create(FakeTransport transport, Clock clock)
    {
        var catalog = new RegisterAreaCatalog(); catalog.Register(new("W", RegisterAddressingMode.Unit, 16, 16));
        return new(catalog, transport, options: new() { TimeProvider = clock });
    }
    private static void WaitOnline(ControllerRuntime runtime)
    { if (!SpinWait.SpinUntil(() => runtime.IsConnected, 5000)) throw new TimeoutException("Fake transport did not open."); }
    private static void Require(bool condition, string message) { if (!condition) throw new InvalidOperationException(message); }
    private static void Expect<T>(Action action) where T : Exception
    { try { action(); } catch (T) { return; } throw new Exception($"Expected {typeof(T).Name}."); }
    private sealed class Clock : TimeProvider
    {
        private long _ticks, _utcShift;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => Interlocked.Read(ref _ticks);
        public override DateTimeOffset GetUtcNow() => new DateTimeOffset(2026, 10, 9, 0, 0, 0, TimeSpan.Zero)
            .AddTicks(Interlocked.Read(ref _ticks) + Interlocked.Read(ref _utcShift));
        public void Advance(TimeSpan elapsed) => Interlocked.Add(ref _ticks, elapsed.Ticks);
        public void ShiftUtc(TimeSpan shift) => Interlocked.Add(ref _utcShift, shift.Ticks);
    }
    private sealed class FakeTransport : IRegisterTransport
    {
        public int Reads, Opens, FailAt = -1, OfflineAt = -1;
        public RegisterTransportCapabilities Capabilities { get; set; } = new(true, true, true, true);
        public IoResult Open() { Interlocked.Increment(ref Opens); return IoResult.Ok(); } public IoResult Close() => IoResult.Ok();
        public IoResult Probe() => IoResult.Ok(); public IoResult Recover() => IoResult.Ok();
        public IoResult Read(RegisterRange range, Span<byte> destination)
        {
            Interlocked.Increment(ref Reads);
            if (range.StartUnit == OfflineAt) return IoResult.Offline("Injected transport loss.");
            if (range.StartUnit == FailAt) return IoResult.ProtocolError(message: "Injected point failure.") with { FailureScope = IoFailureScope.Address };
            destination.Clear(); for (int i = 0; i < range.UnitCount; i++) destination[i * 2] = 7;
            return IoResult.Ok(range.UnitCount);
        }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source) => IoResult.Ok(range.UnitCount);
        public IoResult ReadBits(RegisterBitRange range, Span<byte> destination) { destination.Clear(); return IoResult.Ok(range.BitCount); }
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> source) => IoResult.Ok(range.BitCount);
        public void Dispose() { }
    }
}
