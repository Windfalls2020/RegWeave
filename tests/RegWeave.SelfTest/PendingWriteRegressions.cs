using RegWeave.Core;
using RegWeave.Runtime;

internal static class PendingWriteRegressions
{
    public static void NeighborPreservation()
    {
        using var transport = new ControlledTransport();
        transport.SetWord(0, 0x80);
        transport.SetWord(1, 0xAABB);
        using var runtime = Runtime(transport);
        runtime.AddMonitor(new(Block(0, 2), MonitorMode.CyclicWrite, TimeSpan.FromHours(1)));
        runtime.WriteBit(Bit(0, 0), true);
        runtime.Start();
        Await(transport.WriteAttempt);
        runtime.ReadRaw(new("W", 0, 2)); // Worker barrier after flush completion.
        Require(transport.GetWord(0) == 0x81, "Partial write lost neighboring hardware bits.");
        Require(transport.GetWord(1) == 0xAABB, "Clean monitored neighbor was overwritten.");
        Require(transport.LastWriteUnits == 1, "Clean units were unnecessarily transferred.");
    }

    public static void ByteSlicePreservation()
    {
        using var transport = new ControlledTransport();
        transport.SetWord(0, 0xABCD);
        using var runtime = Runtime(transport);
        runtime.Store.PublishUnits("W", 0, new byte[] { 0x34, 0x12 }); // Deliberately stale observation.
        var slice = new RegisterBinding(new("W", 0), BuiltInValueTypes.UInt8, new(8, 1))
            { PhysicalUnitCountOverride = 1, ValueByteOffset = 1 };
        runtime.AddMonitor(new(Block(0, 1), MonitorMode.CyclicWrite, TimeSpan.FromHours(1)));
        runtime.Write(slice, (byte)0x56);
        runtime.Start();
        Await(transport.WriteAttempt);
        runtime.ReadRaw(new("W", 0, 1));
        Require(transport.GetWord(0) == 0x56CD, "Slice write copied a stale/zero neighboring byte.");
    }

    public static void MaskedCachedCoverage()
    {
        using var transport = new ControlledTransport();
        using var runtime = Runtime(transport);
        var store = runtime.Store;
        store.StageBoundBit(Bit(0, 0), true);
        Span<byte> bytes = stackalloc byte[2];
        Require(!store.TryReadEffectiveUnits("W", 0, 1, bytes), "Staging bit0 validates unknown bits of the word.");
        Require(store.TryGetEffectiveBoundBit(Bit(0, 0), out bool staged) && staged,
            "Staged target bit is unavailable.");
        Require(!store.TryGetEffectiveBoundBit(Bit(0, 1), out _), "An unstaged/unread neighbor appears available.");
        store.PublishUnits("W", 0, new byte[] { 0x80, 0 });
        Require(store.TryReadEffectiveUnits("W", 0, 1, bytes) && bytes[0] == 0x81,
            "Observed baseline did not update unstaged bits.");
        store.StageWordBit(new("W", 0), 0, false);
        Require(store.TryReadEffectiveUnits("W", 0, 1, bytes) && bytes[0] == 0x80,
            "Clearing a staged bit lost neighbors.");
    }

    public static void AbaRevisionRetention()
    {
        using var transport = new ControlledTransport();
        using var runtime = Runtime(transport);
        runtime.AddMonitor(new(Block(0, 1), MonitorMode.CyclicWrite, TimeSpan.FromHours(1)));
        runtime.Write(Word(0), (ushort)1);
        transport.BeforeFirstWrite = () => { runtime.Write(Word(0), (ushort)2); runtime.Write(Word(0), (ushort)1); };
        runtime.Start();
        Await(transport.WriteAttempt);
        runtime.ReadRaw(new("W", 0, 1));
        Require(runtime.Store.HasDirtyUnits("W", 0, 1), "Completion cleared a newer A→B→A desired revision.");
    }

    public static void IndependentCompletion()
    {
        using var transport = new ControlledTransport();
        using var runtime = Runtime(transport);
        runtime.AddMonitor(new(Block(0, 2), MonitorMode.CyclicWrite, TimeSpan.FromHours(1)));
        runtime.Write(Word(0), (ushort)1);
        runtime.Write(Word(1), (ushort)1);
        transport.BeforeFirstWrite = () => runtime.Write(Word(1), (ushort)2);
        runtime.Start();
        Await(transport.WriteAttempt);
        runtime.ReadRaw(new("W", 0, 2));
        Require(!runtime.Store.HasDirtyUnits("W", 0, 1), "Unchanged unit was not acknowledged.");
        Require(runtime.Store.HasDirtyUnits("W", 1, 1), "Concurrent edit in another unit was lost.");
    }

    public static void FailedBaseline()
    {
        using var transport = new ControlledTransport();
        transport.SetWord(0, 0x80);
        transport.FailRead = true;
        using var runtime = Runtime(transport);
        runtime.AddMonitor(new(Block(0, 1), MonitorMode.CyclicWrite, TimeSpan.FromHours(1)));
        runtime.WriteBit(Bit(0, 0), true);
        runtime.Start();
        Await(transport.ReadAttempt);
        runtime.Stop();
        Require(transport.WriteCalls == 0 && transport.GetWord(0) == 0x80,
            "Failed RMW read still performed a write.");
        Require(runtime.Store.HasDirtyUnits("W", 0, 1), "Read failure lost staged intent.");
    }

    public static void FailedWrite()
    {
        using var transport = new ControlledTransport();
        transport.SetWord(0, 0x80);
        transport.FailWrite = true;
        using var runtime = Runtime(transport);
        runtime.AddMonitor(new(Block(0, 1), MonitorMode.CyclicWrite, TimeSpan.FromHours(1)));
        runtime.WriteBit(Bit(0, 0), true);
        runtime.Start();
        Await(transport.WriteAttempt);
        runtime.Stop();
        Require(transport.GetWord(0) == 0x80 && runtime.Store.HasDirtyUnits("W", 0, 1),
            "Failed transfer changed hardware or lost staged intent.");
    }

    public static void NativeBitNeighborAndRevision()
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(new("B", RegisterAddressingMode.Bit, 1, 16));
        using var transport = new ControlledTransport();
        transport.SetWord(0, 0x80);
        using var runtime = new ControllerRuntime(catalog, transport, TimeSpan.FromMilliseconds(1));
        var bit = new RegisterBinding(new("B", 0), BuiltInValueTypes.Bit, new(1, 1));
        runtime.AddMonitor(new(bit with { PhysicalUnitCountOverride = 8 }, MonitorMode.CyclicWrite, TimeSpan.FromHours(1)));
        runtime.WriteBit(bit, true);
        transport.BeforeFirstWrite = () => { runtime.WriteBit(bit, false); runtime.WriteBit(bit, true); };
        runtime.Start();
        Await(transport.WriteAttempt);
        runtime.ReadRawBits(new("B", 0, 8));
        Require(transport.GetWord(0) == 0x81, "Native-bit flush overwrote a clean neighboring bit.");
        Require(transport.LastWriteUnits == 1, "Native-bit flush included unstaged bits.");
        Require(runtime.Store.HasDirtyBits("B", 0, 1), "Native-bit completion lost a newer same-value revision.");
    }

    public static void DirectWriteRevision()
    {
        using var transport = new ControlledTransport();
        using var runtime = Runtime(transport);
        runtime.Write(Word(0), (ushort)1);
        transport.BeforeFirstWrite = () => { runtime.Write(Word(0), (ushort)2); runtime.Write(Word(0), (ushort)1); };
        runtime.Start();
        runtime.WriteRaw(new("W", 0, 1), new byte[] { 1, 0 });
        Require(runtime.Store.HasDirtyUnits("W", 0, 1), "Direct write cleared a newer staged revision.");
    }

    public static void EmptyOneShotAndRearm()
    {
        using var transport = new ControlledTransport();
        transport.SetWord(0, 0x80);
        using var runtime = Runtime(transport);
        runtime.AddMonitor(new(Block(0, 1), MonitorMode.WriteOnce, TimeSpan.FromMilliseconds(2)));
        runtime.AddMonitor(new(Block(0, 1), MonitorMode.ReadOnce, TimeSpan.FromMilliseconds(2)));
        runtime.Start();
        Await(transport.ReadAttempt); // Read scan runs after write scan.
        runtime.ReadRaw(new("W", 0, 1));
        Require(transport.WriteCalls == 0 && transport.GetWord(0) == 0x80,
            "Unstaged one-shot wrote unspecified zero outputs.");
        runtime.Write(Word(0), (ushort)1);
        Await(transport.WriteAttempt);
        runtime.ReadRaw(new("W", 0, 1));
        transport.WriteAttempt.Reset();
        runtime.Write(Word(0), (ushort)2);
        Await(transport.WriteAttempt);
        runtime.ReadRaw(new("W", 0, 1));
        Require(transport.GetWord(0) == 2, "Completed one-shot did not deliver a new explicit stage.");
    }

    public static void WriteOnlyUnitAndPartialPolicy()
    {
        using var transport = new ControlledTransport();
        using var runtime = Runtime(transport, RegisterAccess.WriteOnly);
        runtime.AddMonitor(new(Block(0, 2), MonitorMode.CyclicWrite, TimeSpan.FromHours(1)));
        ExpectUnsupported(() => runtime.WriteBit(Bit(0, 0), true));
        var slice = new RegisterBinding(new("W", 0), BuiltInValueTypes.UInt8, new(8, 1))
            { PhysicalUnitCountOverride = 1 };
        ExpectUnsupported(() => runtime.Write(slice, (byte)1));
        runtime.Write(Word(0), (ushort)0xABCD);
        runtime.Start();
        Await(transport.WriteAttempt);
        runtime.Stop();
        Require(transport.ReadCalls == 0 && transport.GetWord(0) == 0xABCD && transport.LastWriteUnits == 1,
            "Full write-only unit required readback or wrote a clean neighbor.");
    }

    public static void BaselineReadLimits()
    {
        using var transport = new ControlledTransport();
        transport.MaximumReadUnits = 1;
        transport.SetWord(0, 0x80);
        transport.SetWord(1, 0x80);
        using var runtime = Runtime(transport, maxReadUnits: 1);
        runtime.AddMonitor(new(Block(0, 2), MonitorMode.CyclicWrite, TimeSpan.FromHours(1)));
        runtime.WriteBit(Bit(0, 0), true);
        runtime.WriteBit(Bit(1, 0), true);
        runtime.Start();
        Await(transport.WriteAttempt);
        runtime.Stop();
        Require(transport.ReadCalls == 2 && transport.GetWord(0) == 0x81 && transport.GetWord(1) == 0x81,
            "RMW baseline did not respect a smaller read-transfer limit.");
    }

    public static void FullUnitsAvoidBaseline()
    {
        using var transport = new ControlledTransport();
        using var runtime = Runtime(transport);
        runtime.AddMonitor(new(Block(0, 1), MonitorMode.CyclicWrite, TimeSpan.FromHours(1)));
        runtime.Write(Word(0), (ushort)0x1234);
        runtime.Start();
        Await(transport.WriteAttempt);
        runtime.Stop();
        Require(transport.ReadCalls == 0 && transport.GetWord(0) == 0x1234,
            "A full-unit write performed unnecessary RMW reads.");
    }

    public static void UnalignedNativeBits()
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(new("B", RegisterAddressingMode.Bit, 1, 16));
        using var transport = new ControlledTransport();
        transport.SetWord(0, 0xA0);
        using var runtime = new ControllerRuntime(catalog, transport, TimeSpan.FromMilliseconds(1));
        var first = new RegisterBinding(new("B", 0), BuiltInValueTypes.Bit, new(1, 1));
        runtime.AddMonitor(new(first with { PhysicalUnitCountOverride = 16 },
            MonitorMode.CyclicWrite, TimeSpan.FromHours(1)));
        runtime.WriteBit(first with { Address = new("B", 4) }, true);
        runtime.WriteBit(first with { Address = new("B", 5) }, false);
        runtime.Start();
        Await(transport.WriteAttempt);
        runtime.Stop();
        Require(transport.GetWord(0) == 0x90 && transport.LastWriteUnits == 2,
            "Unaligned packed dirty run shifted values or touched clean bits.");
    }

    public static void UnrelatedPlanPreservesOneShot()
    {
        using var transport = new ControlledTransport();
        using var runtime = Runtime(transport);
        runtime.AddMonitor(new(Block(0, 1), MonitorMode.ReadOnce, TimeSpan.FromMilliseconds(2)));
        runtime.Start();
        Await(transport.ReadAttempt);
        runtime.ReadRaw(new("W", 15, 1));
        Require(transport.GetReadsAt(0) == 1, "Initial one-shot count is wrong.");
        runtime.AddMonitor(new(Block(10, 1), MonitorMode.CyclicRead, TimeSpan.FromHours(1)));
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (transport.GetReadsAt(10) == 0 && DateTime.UtcNow < deadline) Thread.Sleep(1);
        Require(transport.GetReadsAt(10) > 0, "New monitor was not activated.");
        runtime.ReadRaw(new("W", 15, 1));
        Require(transport.GetReadsAt(0) == 1, "An unrelated plan addition replayed a completed one-shot.");
    }

    private static ControllerRuntime Runtime(ControlledTransport transport,
        RegisterAccess access = RegisterAccess.ReadWrite, int maxReadUnits = 125)
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(new("W", RegisterAddressingMode.Unit, 16, 16, access, MaxReadUnits: maxReadUnits));
        return new ControllerRuntime(catalog, transport, TimeSpan.FromMilliseconds(1));
    }
    private static RegisterBinding Word(int index) => new(new("W", index), BuiltInValueTypes.UInt16, new(16, 1));
    private static RegisterBinding Bit(int index, int bit) => new(new("W", index), BuiltInValueTypes.Bit, new(16, 1), bit);
    private static RegisterBinding Block(int index, int count) => new(new("W", index), BuiltInValueTypes.Bytes, new(16, count));
    private static void Await(ManualResetEventSlim signal)
    {
        if (!signal.Wait(TimeSpan.FromSeconds(5))) throw new TimeoutException("Fake transfer was not attempted.");
    }
    private static void Require(bool condition, string message)
    {
        if (!condition) throw new InvalidOperationException(message);
    }
    private static void ExpectUnsupported(Action action)
    {
        try { action(); }
        catch (NotSupportedException) { return; }
        throw new InvalidOperationException("Partial write-only unit staging must reject unsupported RMW.");
    }

    private sealed class ControlledTransport : IRegisterTransport
    {
        private readonly object _gate = new();
        private readonly byte[] _memory = new byte[64];
        public readonly ManualResetEventSlim ReadAttempt = new();
        public readonly ManualResetEventSlim WriteAttempt = new();
        public Action? BeforeFirstWrite;
        public bool FailRead;
        public bool FailWrite;
        public int ReadCalls;
        public int WriteCalls;
        public int LastWriteUnits;
        public int MaximumReadUnits = int.MaxValue;
        private readonly int[] _readsAt = new int[16];
        public int GetReadsAt(int index) => Volatile.Read(ref _readsAt[index]);
        public RegisterTransportCapabilities Capabilities { get; } = new(true, true, true, true);
        public IoResult Open() => IoResult.Ok();
        public IoResult Close() => IoResult.Ok();
        public IoResult Probe() => IoResult.Ok();
        public IoResult Recover() => IoResult.Ok();
        public IoResult Read(RegisterRange range, Span<byte> destination)
        {
            Interlocked.Increment(ref ReadCalls);
            try
            {
                if (FailRead) return IoResult.Timeout("Injected baseline failure.");
                if (range.UnitCount > MaximumReadUnits) return IoResult.Invalid("Injected read limit.");
                lock (_gate) _memory.AsSpan((int)range.StartUnit * 2, range.UnitCount * 2).CopyTo(destination);
                for (int i = 0; i < range.UnitCount; i++)
                    Interlocked.Increment(ref _readsAt[checked((int)range.StartUnit + i)]);
                return IoResult.Ok(range.UnitCount);
            }
            finally { ReadAttempt.Set(); }
        }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source)
        {
            Interlocked.Increment(ref WriteCalls);
            LastWriteUnits = range.UnitCount;
            try
            {
                Interlocked.Exchange(ref BeforeFirstWrite, null)?.Invoke();
                if (FailWrite) return IoResult.Timeout("Injected write failure.");
                lock (_gate) source[..(range.UnitCount * 2)].CopyTo(_memory.AsSpan((int)range.StartUnit * 2));
                return IoResult.Ok(range.UnitCount);
            }
            finally { WriteAttempt.Set(); }
        }
        public IoResult ReadBits(RegisterBitRange range, Span<byte> destination)
        {
            Interlocked.Increment(ref ReadCalls);
            destination[..((range.BitCount + 7) / 8)].Clear();
            lock (_gate)
                for (int i = 0; i < range.BitCount; i++)
                    if ((_memory[(range.StartBit + i) / 8] & (1 << (int)((range.StartBit + i) % 8))) != 0)
                        destination[i / 8] |= (byte)(1 << (i % 8));
            ReadAttempt.Set();
            return IoResult.Ok(range.BitCount);
        }
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> source)
        {
            Interlocked.Increment(ref WriteCalls);
            LastWriteUnits = range.BitCount;
            try
            {
                Interlocked.Exchange(ref BeforeFirstWrite, null)?.Invoke();
                if (FailWrite) return IoResult.Timeout("Injected write failure.");
                lock (_gate)
                    for (int i = 0; i < range.BitCount; i++)
                    {
                        int bit = checked((int)range.StartBit + i);
                        byte mask = (byte)(1 << (bit % 8));
                        if ((source[i / 8] & (1 << (i % 8))) != 0) _memory[bit / 8] |= mask;
                        else _memory[bit / 8] &= (byte)~mask;
                    }
                return IoResult.Ok(range.BitCount);
            }
            finally { WriteAttempt.Set(); }
        }
        public void SetWord(int index, ushort value)
        {
            lock (_gate) { _memory[index * 2] = (byte)value; _memory[index * 2 + 1] = (byte)(value >> 8); }
        }
        public ushort GetWord(int index)
        {
            lock (_gate) return (ushort)(_memory[index * 2] | _memory[index * 2 + 1] << 8);
        }
        public void Dispose() { }
    }
}
