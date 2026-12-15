using RegWeave.Core;
using RegWeave.Runtime;

internal static class OutputRegressions
{
    public static void CommonOutputContract()
    {
        var transport = new FakeTransport { BlockAtWrite = 1 };
        using var runtime = Create(transport, new Clock());
        IOutputSignal<ushort> output = runtime.BindOutput(Word(0), Policy(OutputDeliveryMode.ExplicitCommit) with { Interval = TimeSpan.Zero });
        runtime.Start();
        Wait(() => runtime.IsConnected);
        var staged = output.Stage(42);
        var pending = output.CommitAsync();
        Await(transport.Entered);
        try
        {
            using var canceled = new CancellationTokenSource(); canceled.Cancel();
            Expect<OperationCanceledException>(() => pending.WaitAsync(canceled.Token).GetAwaiter().GetResult());
            Require(!pending.IsCompleted && runtime.OutstandingCommandCount == 1, "Common register output released active ownership.");
        }
        finally { transport.Release.Set(); }
        var final = pending.GetAwaiter().GetResult();
        Require(final.Outcome == OutputTransferOutcome.TransportSucceeded && final.Revision == staged.Revision
            && final.SignalId == output.SignalId && final.EndpointInstanceId == runtime.EndpointInstanceId && transport.Writes == 1,
            "Common register output lost final delivery or identity.");
        Require(output.TryReadDesired(out var desired) && desired.Value == 42 && desired.State == OutputDeliveryState.Transferred,
            "Common register output lost desired state.");
        Expect<InvalidOperationException>(() => output.CommitAsync().GetAwaiter().GetResult());
    }

    public static void PackedNumericFields()
    {
        RegisterDefinition<ushort> Slice(string id, int offset, int count) => new(id,
            Word(0).Binding with { ValueBitOffset = offset, ValueBitCount = count }, RegisterAccess.ReadWrite);
        var transport = new FakeTransport(); var clock = new Clock();
        using var runtime = Create(transport, clock);
        var first = runtime.BindOutput(Slice("first",0,5), Policy());
        var second = runtime.BindOutput(Slice("second",5,5), Policy());
        var third = runtime.BindOutput(Slice("third",10,5), Policy());
        Expect<InvalidOperationException>(()=>runtime.BindOutput(Slice("overlap",4,5), Policy()));
        Expect<ArgumentOutOfRangeException>(()=>first.Stage(32));
        Expect<ArgumentException>(()=>runtime.BindOutput(Slice("invalid",15,2),Policy()));
        runtime.Start(); Wait(()=>runtime.IsConnected);
        transport.SetWord(0,0x8000);
        Done(first,first.Stage(17).Revision);
        Done(second,second.Stage(19).Revision);
        Done(third,third.Stage(23).Revision);
        Require(transport.GetWord(0)==(ushort)(0x8000 | 17 | (19<<5) | (23<<10)),
            "Numeric field write corrupted adjacent fields or the spare bit.");
        var wire = new byte[2];
        System.Buffers.Binary.BinaryPrimitives.WriteUInt16LittleEndian(wire,transport.GetWord(0));
        Require(RegWeave.Codecs.RegisterCodec.Decode<ushort>(Slice("view",5,5).Binding,wire)==19,
            "Packed numeric read did not extract the declared field.");
        var full=Slice("full",0,16).Binding;
        RegWeave.Codecs.RegisterCodec.Encode(full,ushort.MaxValue,wire);
        Require(RegWeave.Codecs.RegisterCodec.Decode<ushort>(full,wire)==ushort.MaxValue,"Full-width slice failed.");
        var big=Slice("big",5,5).Binding with {Layout=new(16,1,ByteOrder.Big)};
        RegWeave.Codecs.RegisterCodec.Encode(big,(ushort)19,wire);
        Require(wire[0]==2 && wire[1]==96 && RegWeave.Codecs.RegisterCodec.Decode<ushort>(big,wire)==19,
            "Packed field ignored declared byte order.");
    }
    private static OutputDeliveryPolicy Policy(OutputDeliveryMode mode = OutputDeliveryMode.OnChange,
        OutputRecoveryPolicy recovery = OutputRecoveryPolicy.RequireRestage) => new(mode, TimeSpan.FromMilliseconds(10),
            recovery, OutputOwnership.Exclusive, OutputSemantics.HeldState);
    private static RegisterDefinition<ushort> Word(int index, RegisterAccess access = RegisterAccess.ReadWrite)
        => new($"Word{index}", new(new("W", index), BuiltInValueTypes.UInt16, new(16, 1)), access);
    private static RegisterDefinition<bool> Bit(int bit, string area = "W", int unitBits = 16)
        => new($"{area}.Bit{bit}", new(new(area, 0), BuiltInValueTypes.Bit, new(unitBits, 1), bit), RegisterAccess.ReadWrite);
    private static ControllerRuntime Create(FakeTransport transport, Clock clock, RegisterAccess access = RegisterAccess.ReadWrite,
        int unitBits = 16, int maxReads = 125, int maxWrites = 123, int budget = 16)
    {
        var catalog = new RegisterAreaCatalog(); catalog.Register(new("W", RegisterAddressingMode.Unit, unitBits, 32, access,
            MaxReadUnits: maxReads, MaxWriteUnits: maxWrites));
        return new(catalog, transport, TimeSpan.FromMilliseconds(1), TimeSpan.FromHours(1), new()
        { TimeProvider = clock, MaxOutputTransfersPerCycle = budget, ShutdownTimeout = TimeSpan.FromMilliseconds(40) });
    }
    private static void Done<T>(OutputSignal<T> signal, long revision)
        => Wait(() => signal.TryReadDesired(out var sample) && sample.TransferredRevision == revision);
    private static DesiredSignalSample<T> Desired<T>(OutputSignal<T> signal)
    { signal.TryReadDesired(out var sample); return sample; }

    public static void QueuedDecisionFence()
    {
        var writes = new FakeTransport { BlockAtWrite = 1 };
        using var destination = Create(writes, new Clock());
        var sourceClock = new Clock();
        using var source = Create(new FakeTransport(), sourceClock);
        var policy = Policy(OutputDeliveryMode.ExplicitCommit) with { Interval = TimeSpan.Zero };
        var blocker = destination.BindOutput(Word(0), policy);
        var command = destination.BindOutput(Word(1), policy);
        var image = new TaskInputImage();
        image.Bind(source.BindInput(Word(2), TimeSpan.FromSeconds(30)));
        source.Start(); destination.Start();
        Wait(() => source.IsConnected && destination.IsConnected);
        source.Store.PublishUnits("W", 2, new byte[] { 1, 0 });
        blocker.Stage(1);
        var occupying = blocker.CommitAsync();
        Await(writes.Entered);
        Task<RegisterWriteReceipt> queued;
        try
        {
            image.CaptureFor(command);
            image.StageDecision(command, (ushort)42, TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(1));
            queued = command.CommitAsync();
            source.Stop();
            source.Start();
            Wait(() => source.IsConnected);
            source.Store.PublishUnits("W", 2, new byte[] { 2, 0 });
            image.CaptureFor(command); // Must not refresh the already queued decision.
        }
        finally { writes.Release.Set(); }
        occupying.GetAwaiter().GetResult();
        var final = queued.GetAwaiter().GetResult().Completion.GetAwaiter().GetResult();
        Require(final.Outcome == RegisterCommitOutcome.NotAttempted && writes.WritesAt(1) == 0,
            "Superseded input generation reached the transport.");
        image.StageDecision(command, (ushort)43, TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(1));
        command.CommitConfirmed();
        Require(writes.WritesAt(1) == 1 && writes.GetWord(1) == 43, "Fresh decision failed to dispatch exactly once.");
        // Restart the output endpoint while the task reads its remote input.
        sourceClock.OnNextTimestamp(() =>
        {
            destination.Stop();
            destination.Start();
            Wait(() => destination.IsConnected);
        });
        Expect<InvalidOperationException>(() => image.CaptureFor(command));
        Expect<InvalidOperationException>(() => image.StageDecision(command, (ushort)44, TimeSpan.FromMinutes(1), TimeSpan.Zero));
        image.CaptureFor(command);
        image.StageDecision(command, (ushort)45, TimeSpan.FromMinutes(1), TimeSpan.Zero);
        command.CommitConfirmed();
        Require(writes.GetWord(1) == 45, "Fresh decision after a mid-capture restart failed.");
    }

    public static void OrderedEpochFence()
    {
        var clock = new Clock(); var transport = new FakeTransport();
        using var runtime = Create(transport, clock);
        var output = runtime.BindOutput(Word(0), Policy(OutputDeliveryMode.ExplicitCommit) with { Interval = TimeSpan.Zero });
        var second = runtime.BindOutput(Word(1), Policy(OutputDeliveryMode.ExplicitCommit) with { Interval = TimeSpan.Zero });
        var epoch = output.CaptureStageEpoch();
        output.Stage(1, true, epoch); second.Stage(2, true, epoch);
        using var foreign = Create(new FakeTransport(), new Clock());
        var foreignOutput = foreign.BindOutput(Word(0), Policy(OutputDeliveryMode.ExplicitCommit) with { Interval = TimeSpan.Zero });
        Expect<InvalidOperationException>(() => foreignOutput.Stage(1, true, epoch));
        Require(!foreignOutput.TryReadDesired(out _), "Foreign epoch changed desired state.");
        runtime.Start(); Wait(() => runtime.IsConnected); runtime.Stop();
        long revision = Desired(output).Revision;
        Expect<InvalidOperationException>(() => output.Stage(3, true, epoch));
        Require(Desired(output).Revision == revision && Desired(output).Value == 1,
            "Lost eligibility fence mutated desired state.");
        var next = output.CaptureStageEpoch();
        output.Stage(3, true, next);
        Require(next.Value != epoch.Value && Desired(output).Value == 3,
            "Explicit capture could not establish a new output epoch.");
        runtime.Dispose();
        Expect<ObjectDisposedException>(() => output.CaptureStageEpoch());
    }
    public static void InitializationAndOnChange()
    {
        var clock = new Clock(); var transport = new FakeTransport(); using var runtime = Create(transport, clock);
        var definition = Word(0); var output = runtime.BindOutput(definition, Policy(), TimeSpan.FromSeconds(1));
        Require(ReferenceEquals(output, runtime.BindOutput(definition, Policy(), TimeSpan.FromSeconds(1))), "Repeated binding changed identity.");
        Require(!output.TryReadDesired(out var empty) && empty.State == OutputDeliveryState.Uninitialized
            && empty.LastTransfer.Outcome == OutputTransferOutcome.NotAttempted && !empty.LastTransfer.Result.IsSuccess,
            "Unspecified output fabricated a desired value or transfer.");
        runtime.AddMonitor(new(Word(0).Binding, MonitorMode.CyclicRead, TimeSpan.FromHours(1)));
        runtime.Start(); runtime.ReadRaw(new("W", 0, 1));
        Require(transport.Writes == 0, "Startup wrote an unspecified zero.");
        output.Observed!.TryRead(out var observed); Require(observed.IsGood && observed.Value == 0, "Initial readback is missing.");
        transport.BlockAtWrite = 1;
        int caller = Environment.CurrentManagedThreadId;
        var staged = output.Stage(13); Await(transport.Entered);
        Require(staged.EndpointInstanceId == runtime.EndpointInstanceId && staged.SignalId == definition.Id
            && staged.Acceptance == StageAcceptance.Staged && Desired(output).Value == 13 && transport.LastWriteThread != caller,
            "Stage did not preserve local acceptance/worker ownership.");
        output.Observed.TryRead(out var whilePending); Require(whilePending.Value == 0, "Desired value leaked into observations.");
        var repeatedPending = output.Stage(13);
        Require(repeatedPending.Acceptance == StageAcceptance.Unchanged && repeatedPending.Revision == staged.Revision
            && Desired(output).TransferredRevision == 0,
            "Repeated cyclic publication replaced an identical pending revision or acknowledged an incomplete transfer.");
        transport.Release.Set(); Done(output, staged.Revision);
        Require(transport.GetWord(0) == 13 && Desired(output).LastTransfer.Outcome == OutputTransferOutcome.TransportSucceeded,
            "Read-only monitor membership prevented typed delivery.");
        output.Observed.TryRead(out var echo); Require(!echo.IsGood && echo.Source == SignalObservationSource.WriteEcho, "Output fabricated readback.");
        var unchanged = output.Stage(13); clock.Advance(100); Thread.Sleep(20);
        Require(unchanged.Acceptance == StageAcceptance.Unchanged && transport.Writes == 1, "OnChange repeated a clean value.");
        Done(output, output.Stage(14).Revision); Require(transport.Writes == 2, "Changed value was not delivered.");
    }

    public static void Cyclic()
    {
        var clock = new Clock(); var transport = new FakeTransport(); using var runtime = Create(transport, clock);
        var output = runtime.BindOutput(Word(0), Policy(OutputDeliveryMode.Cyclic));
        runtime.Start(); runtime.ReadRaw(new("W", 15, 1)); Require(transport.Writes == 0, "Empty cyclic output wrote zero.");
        Done(output, output.Stage(5).Revision);
        clock.Advance(9); runtime.ReadRaw(new("W", 15, 1)); Thread.Sleep(20);
        Require(transport.Writes == 1, "Cyclic output transmitted before its interval.");
        clock.Advance(1); Wait(() => transport.Writes == 2);
        Require(transport.GetWord(0) == 5 && Desired(output).Revision == 1, "Cyclic did not retransmit the unchanged held value.");
    }

    public static void CyclicRefreshRetainsUnchangedPhysicalReadback()
    {
        var clock = new Clock();
        var transport = new FakeTransport { UnitBytes = 1 };
        transport.Memory[0] = 0x81;
        using var runtime = Create(transport, clock, unitBits: 8);
        var bit = new RegisterDefinition<int>("Command", new(new("W", 0), BuiltInValueTypes.Int32, new(8, 4)),
            RegisterAccess.ReadWrite).Bit(0);
        var input = runtime.BindInput(bit, TimeSpan.FromMilliseconds(30));
        var output = runtime.BindOutput(bit, Policy(OutputDeliveryMode.Cyclic));
        runtime.Start();
        Wait(() => runtime.IsConnected);

        runtime.ReadRaw(new("W", 0, 4));
        Require(input.TryGetValue(out bool initialValue) && initialValue,
            "The command did not start with a qualified provider readback.");

        clock.Advance(3);
        Done(output, output.Stage(true).Revision);
        Require(input.ReadSnapshot().Source == SignalObservationSource.WriteEcho && !input.TryGetValue(out _),
            "A first transmission used the cyclic refresh exemption before delivering its revision.");
        runtime.ReadRaw(new("W", 0, 4));
        var baseline = input.ReadSnapshot();
        Require(baseline.IsGood && baseline.Value && baseline.Source == SignalObservationSource.ReadBack,
            "The first physical read after transfer was not qualified.");

        clock.Advance(10);
        CompleteCyclicWrite(runtime, transport, 2);
        var repeated = input.ReadSnapshot();
        Require(repeated.IsGood && repeated.Value && repeated.Source == SignalObservationSource.ReadBack &&
            repeated.Version == baseline.Version && repeated.ObservedAt == baseline.ObservedAt &&
            repeated.Age == TimeSpan.FromMilliseconds(10),
            "Repeating a held value changed the source, version or freshness of a physical observation.");

        clock.Advance(20);
        CompleteCyclicWrite(runtime, transport, 3);
        Require(!input.TryGetValue(out _), "Cyclic writes kept an overdue observation qualified without a fresh read.");

        runtime.ReadRaw(new("W", 0, 4));
        Require(input.TryGetValue(out bool refreshedValue) && refreshedValue,
            "A new physical read did not requalify the command.");

        transport.Memory[1] = 0x40;
        clock.Advance(10);
        CompleteCyclicWrite(runtime, transport, 4);
        var adjacentChange = input.ReadSnapshot();
        Require(adjacentChange.Value && adjacentChange.Source == SignalObservationSource.WriteEcho &&
            !input.TryGetValue(out _) && transport.Memory[1] == 0x40,
            "A changed byte in the physical write range escaped invalidation or was overwritten.");
        runtime.ReadRaw(new("W", 0, 4));

        transport.Memory[0] = 0x80; // The controller cleared the owned bit after the last physical sample.
        clock.Advance(10);
        CompleteCyclicWrite(runtime, transport, 5);
        Require(transport.Memory[0] == 0x81 && input.ReadSnapshot().Source == SignalObservationSource.WriteEcho &&
            !input.TryGetValue(out _),
            "Restoring a bit after observing physical divergence kept the pre-change readback qualified.");
        runtime.ReadRaw(new("W", 0, 4));

        clock.Advance(10);
        Done(output, output.Stage(false).Revision);
        var changed = input.ReadSnapshot();
        Require(changed.HasValue && !changed.Value && changed.Source == SignalObservationSource.WriteEcho &&
            changed.ObservedAt is null && !input.TryGetValue(out _) && transport.Memory[0] == 0x80,
            "A changed bit stayed qualified, lost its write echo or overwrote an adjacent bit.");
        runtime.ReadRaw(new("W", 0, 4));
        Require(input.TryGetValue(out bool actualValue) && !actualValue,
            "The actual changed value became qualified before or failed to qualify after physical verification.");
    }

    public static void CyclicRefreshNeedsCurrentPhysicalReadback()
    {
        var clock = new Clock();
        var transport = new FakeTransport();
        transport.SetWord(0, 5);
        using var runtime = Create(transport, clock);
        var input = runtime.BindInput(Word(0), TimeSpan.FromSeconds(1));
        var output = runtime.BindOutput(Word(0), Policy(OutputDeliveryMode.Cyclic));
        runtime.Start();
        Wait(() => runtime.IsConnected);

        Done(output, output.Stage(5).Revision);
        Require(input.ReadSnapshot().Source == SignalObservationSource.WriteEcho && !input.TryGetValue(out _),
            "A matching first transfer fabricated a physical observation without any readback.");
        runtime.ReadRaw(new("W", 0, 1));
        Require(input.TryGetValue(out ushort qualified) && qualified == 5, "The fake provider did not confirm readback.");
        long previousGeneration = input.Acquisition.Generation;

        runtime.Stop();
        runtime.Start();
        Wait(() => runtime.IsConnected);
        Done(output, output.Stage(5, restage: true).Revision);
        Require(input.Acquisition.Generation != previousGeneration &&
            input.ReadSnapshot().Source == SignalObservationSource.WriteEcho && !input.TryGetValue(out _),
            "A matching cyclic write revived a prior connection's observation.");
        runtime.ReadRaw(new("W", 0, 1));
        Require(input.TryGetValue(out qualified) && qualified == 5,
            "Reconnect did not qualify the first genuine readback in the new generation.");
    }

    private static void CompleteCyclicWrite(ControllerRuntime runtime, FakeTransport transport, int expectedWrites)
    {
        Wait(() => transport.WritesAt(0) >= expectedWrites);
        runtime.ReadRaw(new("W", 15, 1)); // Worker barrier on an unrelated range. It cannot refresh input under test.
    }

    public static void CyclicFailurePending()
    {
        foreach (var recovery in new[] { OutputRecoveryPolicy.RequireRestage, OutputRecoveryPolicy.ReplayLatest })
        {
            var clock = new Clock(); var transport = new FakeTransport(); using var runtime = Create(transport, clock);
            var output = runtime.BindOutput(Word(0), Policy(OutputDeliveryMode.Cyclic, recovery));
            output.Stage(5); runtime.Start(); Done(output, 1);
            transport.FailWriteOnce = true; clock.Advance(10);
            Wait(() => Desired(output).LastTransfer.Outcome == OutputTransferOutcome.DeliveryUncertain);
            Require(Desired(output).HasPending && Desired(output).TransferredRevision == 1,
                "A failed clean cyclic resend appeared delivered/clean.");
            var renewed = output.Stage(5);
            Require(renewed.Acceptance == StageAcceptance.Staged && renewed.Revision == 2,
                "Same-value staging after cyclic failure was incorrectly suppressed.");
            clock.Advance(10); Done(output, 2);
            Require(!Desired(output).HasPending, "Successful renewed cycle remained pending.");
        }
    }

    public static void Ownership()
    {
        var transport = new FakeTransport(); using var runtime = Create(transport, new Clock());
        var bit0 = runtime.BindOutput(Bit(0), Policy()); runtime.BindOutput(Bit(1), Policy());
        Expect<InvalidOperationException>(() => runtime.BindOutput(Word(0), Policy()));
        Expect<InvalidOperationException>(() => runtime.WriteRaw(new("W", 0, 1), new byte[2], true));
        Expect<InvalidOperationException>(() => runtime.WriteRaw(new("W", 0, 1), new byte[2]));
        Expect<InvalidOperationException>(() => runtime.Write(Word(0).Binding, (ushort)1));
        Expect<InvalidOperationException>(() => runtime.WriteBit(Bit(4).Binding, true));
        long version = runtime.ScanPlan.Snapshot().Version;
        Expect<InvalidOperationException>(() => runtime.AddMonitors(new[] {
            new RegisterMonitor(Word(5).Binding, MonitorMode.CyclicRead, TimeSpan.FromSeconds(1)),
            new RegisterMonitor(Word(0).Binding, MonitorMode.CyclicWrite, TimeSpan.FromSeconds(1)) }));
        Require(runtime.ScanPlan.Snapshot().Version == version, "Rejected ownership batch changed the plan.");
        runtime.Start(); Expect<InvalidOperationException>(() => runtime.BindOutput(Word(5), Policy()));
        // Legacy mutable-plan exposure must fail closed, even when normal registration guards are bypassed.
        runtime.ScanPlan.Add(new(Word(0).Binding, MonitorMode.CyclicWrite, TimeSpan.FromMilliseconds(1)));
        runtime.Store.StageUnits("W", 0, new byte[] { 0xFF, 0xFF });
        Done(bit0, bit0.Stage(true).Revision);
        runtime.ReadRaw(new("W", 15, 1)); Thread.Sleep(20);
        Require(transport.GetWord(0) == 1 && transport.Writes == 1, "Legacy plan bypass overwrote a typed owner.");
    }

    public static void ValidationAndWriteOnly()
    {
        var transport = new FakeTransport(); using var runtime = Create(transport, new Clock(), RegisterAccess.WriteOnly);
        Expect<InvalidOperationException>(() => runtime.BindOutput(Word(0, RegisterAccess.ReadOnly), Policy()));
        Expect<NotSupportedException>(() => runtime.BindOutput(Word(0, RegisterAccess.WriteOnly), Policy() with { Semantics = OutputSemantics.NonIdempotentCommand }));
        Expect<NotSupportedException>(() => runtime.BindOutput(Word(0, RegisterAccess.WriteOnly), Policy() with { Ownership = OutputOwnership.Shared }));
        Expect<ArgumentOutOfRangeException>(() => runtime.BindOutput(Word(0, RegisterAccess.WriteOnly), Policy() with { Interval = TimeSpan.Zero }));
        Expect<NotSupportedException>(() => runtime.BindOutput(new RegisterDefinition<bool>("Partial", Bit(0).Binding, RegisterAccess.WriteOnly), Policy()));
        var output = runtime.BindOutput(Word(0, RegisterAccess.WriteOnly), Policy());
        runtime.Start(); Done(output, output.Stage(0).Revision);
        Require(output.Observed is null && transport.Reads == 0 && transport.Writes == 1, "Write-only output read or failed to deliver explicit zero.");
        runtime.Dispose(); Expect<ObjectDisposedException>(() => output.Stage(1)); Expect<ObjectDisposedException>(() => output.TryReadDesired(out _));
        using var limited = Create(new FakeTransport(), new Clock(), maxWrites: 1);
        Expect<NotSupportedException>(() => limited.BindOutput(new RegisterDefinition<byte[]>("Large",
            new(new("W", 0), BuiltInValueTypes.Bytes, new(16, 2)), RegisterAccess.WriteOnly), Policy()));
    }

    public static void NativeBits()
    {
        var catalog = new RegisterAreaCatalog(); catalog.Register(new("X", RegisterAddressingMode.Bit, 1, 32, RegisterAccess.WriteOnly));
        var transport = new FakeTransport(); transport.Memory[0] = 0x80;
        using var runtime = new ControllerRuntime(catalog, transport);
        var output = runtime.BindOutput(new RegisterDefinition<bool>("X2", new(new("X", 2), BuiltInValueTypes.Bit, new(1, 1)), RegisterAccess.WriteOnly), Policy());
        Expect<InvalidOperationException>(() => runtime.WriteRawBits(new("X", 2, 1), new byte[] { 1 }, true));
        runtime.Start(); Done(output, output.Stage(true).Revision);
        Require(transport.Memory[0] == 0x84 && transport.Reads == 0, "Native bit delivery altered its neighbor or performed readback.");
    }

    public static void MasksAndPadding()
    {
        var transport = new FakeTransport(); transport.SetWord(0, 0x80); using var runtime = Create(transport, new Clock());
        var first = runtime.BindOutput(Bit(0), Policy()); var second = runtime.BindOutput(Bit(1), Policy());
        runtime.Start(); Done(first, first.Stage(true).Revision); Done(second, second.Stage(true).Revision);
        Require(transport.GetWord(0) == 0x83, "Disjoint masked owners lost neighboring bits.");
        var paddedTransport = new FakeTransport { UnitBytes = 4 }; paddedTransport.Memory[0] = 0xAB; paddedTransport.Memory[1] = 0xCD;
        using var paddedRuntime = Create(paddedTransport, new Clock(), unitBits: 32);
        var definition = new RegisterDefinition<ushort>("Padded", new(new("W", 0), BuiltInValueTypes.UInt16, new(32, 1, ByteOrder.Big)), RegisterAccess.ReadWrite);
        var padded = paddedRuntime.BindOutput(definition, Policy()); paddedRuntime.Start(); Done(padded, padded.Stage(0x3344).Revision);
        Require(paddedTransport.Memory.AsSpan(0, 4).SequenceEqual(new byte[] { 0xAB, 0xCD, 0x33, 0x44 }) && Desired(padded).Value == 0x3344,
            "Padded scalar write zeroed an unowned neighbor or decoded desired bytes incorrectly.");
        var splitTransport = new FakeTransport(); using var splitRuntime = Create(splitTransport, new Clock(), maxReads: 1, maxWrites: 4);
        var splitDefinition = new RegisterDefinition<uint>("SplitBaseline", new(new("W", 0), BuiltInValueTypes.UInt32, new(64, 1))
            { PhysicalUnitCountOverride = 4 }, RegisterAccess.ReadWrite);
        var split = splitRuntime.BindOutput(splitDefinition, Policy()); splitRuntime.Start(); Done(split, split.Stage(0x12345678).Revision);
        Require(splitTransport.Reads == 4 && splitTransport.Writes == 1, "RMW baseline exceeded its independent read limit.");
    }

    public static void CapturedRevision()
    {
        var transport = new FakeTransport { BlockAtWrite = 2 }; using var runtime = Create(transport, new Clock());
        var output = runtime.BindOutput(Word(0), Policy());
        transport.BeforeWrite = count => { if (count == 1) { output.Stage(2); output.Stage(1); } };
        output.Stage(1); runtime.Start(); Await(transport.Entered);
        var pending = Desired(output);
        Require(pending.Revision == 3 && pending.TransferredRevision == 1 && pending.HasPending && pending.Value == 1,
            "Completion acknowledged a newer A→B→A stage revision.");
        transport.Release.Set(); Done(output, 3);
        Require(transport.Writes == 2 && Desired(output).LastTransfer.Revision == 3, "Newer revision was not independently delivered.");
    }

    public static void RequireRestageAfterFailure()
    {
        var clock = new Clock(); var transport = new FakeTransport { FailWriteOnce = true }; using var runtime = Create(transport, clock);
        var output = runtime.BindOutput(Word(0), Policy()); runtime.Start(); output.Stage(7);
        Wait(() => Desired(output).State == OutputDeliveryState.AwaitingRestage);
        var failed = Desired(output);
        Require(failed.HasPending && failed.LastTransfer.Outcome == OutputTransferOutcome.DeliveryUncertain
            && failed.LastTransfer.Result.NativeCode == 123 && failed.TransferredRevision == 0, "Failed delivery was acknowledged or lost its provider error.");
        clock.Advance(1000); runtime.ReadRaw(new("W", 15, 1)); Thread.Sleep(20);
        Require(transport.Writes == 1, "RequireRestage silently retried an uncertain output.");
        var restaged = output.Stage(7); Require(restaged.Revision == 2, "Restaging same value did not renew eligible intent."); Done(output, 2);
    }

    public static void ReplayLatestAndReconnect()
    {
        var clock = new Clock(); var transport = new FakeTransport(); using var runtime = Create(transport, clock);
        var manual = runtime.BindOutput(Word(0), Policy()); var held = runtime.BindOutput(Word(1), Policy(recovery: OutputRecoveryPolicy.ReplayLatest));
        manual.Stage(7); held.Stage(8); runtime.Start(); Done(manual, 1); Done(held, 1);
        transport.OfflineAt = 15; Expect<System.IO.IOException>(() => runtime.ReadRaw(new("W", 15, 1)));
        clock.Advance(1000);
        Wait(() => transport.Opens >= 2 && runtime.IsConnected && transport.WritesAt(1) == 2);
        Require(transport.WritesAt(0) == 1 && Desired(manual).State == OutputDeliveryState.AwaitingRestage,
            "Reconnect replayed a RequireRestage output.");
        Done(manual, manual.Stage(7).Revision); Require(transport.WritesAt(0) == 2, "Explicit post-reconnect restage was not delivered.");
    }

    public static void RetryTimingAndShortTransfers()
    {
        var clock = new Clock(); var transport = new FakeTransport { FailReadOnce = true }; using var runtime = Create(transport, clock);
        var output = runtime.BindOutput(Bit(0), Policy(recovery: OutputRecoveryPolicy.ReplayLatest)); runtime.Start(); output.Stage(true);
        Wait(() => Desired(output).LastTransfer.Outcome == OutputTransferOutcome.FailedBeforeWrite);
        Require(transport.Writes == 0 && Desired(output).HasPending, "Baseline failure started a write or lost intent.");
        Thread.Sleep(20); Require(transport.Reads == 1, "Failed first delivery ignored retry interval.");
        clock.Advance(10); Done(output, 1);
        var shortTransport = new FakeTransport { ShortRead = true }; using var shortRuntime = Create(shortTransport, new Clock());
        var shortOutput = shortRuntime.BindOutput(Bit(0), Policy()); shortOutput.Stage(true); shortRuntime.Start();
        Wait(() => Desired(shortOutput).State == OutputDeliveryState.AwaitingRestage);
        Require(shortTransport.Writes == 0 && Desired(shortOutput).LastTransfer.Outcome == OutputTransferOutcome.FailedBeforeWrite,
            "Short successful baseline was used for a write.");
        var shortWrite = new FakeTransport { ShortWrite = true }; using var writer = Create(shortWrite, new Clock());
        var uncertain = writer.BindOutput(Word(0), Policy()); uncertain.Stage(5); writer.Start();
        Wait(() => Desired(uncertain).State == OutputDeliveryState.AwaitingRestage);
        Require(Desired(uncertain).LastTransfer.Outcome == OutputTransferOutcome.DeliveryUncertain
            && Desired(uncertain).TransferredRevision == 0, "Short successful write acknowledged a whole value.");
    }

    public static void Shutdown()
    {
        var transport = new FakeTransport { BlockAtWrite = 1 }; var runtime = Create(transport, new Clock());
        var output = runtime.BindOutput(Word(0), Policy()); output.Stage(7); runtime.Start(); Await(transport.Entered);
        Expect<TimeoutException>(runtime.Dispose);
        Require(transport.Disposals == 0 && transport.Closes == 0, "Blocked typed output lost transport ownership.");
        Expect<ObjectDisposedException>(() => output.Stage(8)); Expect<ObjectDisposedException>(() => output.TryReadDesired(out _));
        transport.Release.Set(); Wait(() => runtime.Health.State == ConnectionState.Disposed);
        Require(transport.Disposals == 1 && !transport.ReleasedWhileActive, "Typed output shutdown released an active native frame.");
        var baseline = new FakeTransport(); using var stopping = Create(baseline, new Clock());
        var bit = stopping.BindOutput(Bit(0), Policy()); baseline.BeforeRead = () => Require(stopping.Stop() == -1, "Self-stop reported immediate exit.");
        bit.Stage(true); stopping.Start(); Wait(() => stopping.Health.State == ConnectionState.Stopped);
        Require(baseline.Writes == 0 && Desired(bit).LastTransfer.Result.Status == IoStatus.Cancelled && Desired(bit).HasPending,
            "Stop between RMW calls wrote or acknowledged the pending output.");
    }

    public static void ConfirmedWriteAcrossStop()
    {
        var transport = new FakeTransport { BlockAtWrite = 1 };
        using var runtime = Create(transport, new Clock());
        var output = runtime.BindOutput(Word(1), Policy(OutputDeliveryMode.ExplicitCommit) with { Interval = TimeSpan.Zero });
        runtime.Start();
        Wait(() => runtime.IsConnected);
        output.Stage(42);
        var pending = output.CommitAsync();
        Await(transport.Entered);
        try { runtime.BeginStop(); }
        finally { transport.Release.Set(); }
        var final = pending.GetAwaiter().GetResult().Completion.GetAwaiter().GetResult();
        runtime.Stop();
        Require(final.Outcome == RegisterCommitOutcome.TransportSucceeded && transport.GetWord(1) == 42,
            "Shutdown lost the confirmed transport result.");
        Require(!runtime.Store.TryReadUnits("W", 1, 1, new byte[2]), "A late write echo populated the stopped cache.");
        runtime.Start();
        Wait(() => runtime.IsConnected);
        Require(transport.WritesAt(1) == 1, "Restart repeated an explicit commit.");
        var baseline = new FakeTransport();
        using var masked = Create(baseline, new Clock());
        var bit = masked.BindOutput(Bit(0), Policy(OutputDeliveryMode.ExplicitCommit) with { Interval = TimeSpan.Zero });
        masked.Start();
        Wait(() => masked.IsConnected);
        baseline.BeforeRead = masked.BeginStop;
        bit.Stage(true);
        var maskedResult = bit.CommitAsync().GetAwaiter().GetResult().Completion.GetAwaiter().GetResult();
        Require(maskedResult.Outcome == RegisterCommitOutcome.NotAttempted && baseline.Writes == 0,
            "Stopping during the baseline read still dispatched a masked write.");
    }

    public static void DiagnosticModeChangesDuringBaseline()
    {
        var transport = new FakeTransport();
        using var runtime = Create(transport, new Clock());
        var definition = Bit(0);
        var output = runtime.BindOutput(definition, Policy(OutputDeliveryMode.ExplicitCommit) with { Interval = TimeSpan.Zero });
        runtime.Start();
        Wait(() => runtime.IsConnected);
        runtime.SetDiagnosticMode(true);
        transport.BeforeRead = () =>
        {
            runtime.SetDiagnosticMode(false);
            runtime.SetDiagnosticMode(true);
        };
        var diagnostic = runtime.WriteDiagnosticAsync(definition, true).GetAwaiter().GetResult();
        Require(diagnostic.Status == IoStatus.Cancelled && transport.Writes == 0,
            "A diagnostic edit crossed into a later IO Test Mode session.");
        runtime.SetDiagnosticMode(false);
        transport.BeforeRead = () =>
        {
            runtime.SetDiagnosticMode(true);
            runtime.SetDiagnosticMode(false);
        };
        output.Stage(true);
        var commit = output.CommitAsync().GetAwaiter().GetResult().Completion.GetAwaiter().GetResult();
        Require(commit.Outcome == RegisterCommitOutcome.NotAttempted && transport.Writes == 0,
            "An explicit output crossed an intervening diagnostic session.");
        transport.BeforeRead = null;
        output.Stage(true, restage: true);
        output.CommitConfirmed();
        Require(transport.Writes == 1, "A fresh explicit commit after mode changes failed.");
    }

    public static void DirectWriteModeOwnership()
    {
        var transport = new FakeTransport { BlockAtWrite = 1 };
        using var runtime = Create(transport, new Clock());
        runtime.Start();
        Wait(() => runtime.IsConnected);
        var active = Task.Run(() => runtime.WriteRaw(new("W", 0, 1), new byte[] { 7, 0 }));
        Await(transport.Entered);
        var queued = Task.Run(() => runtime.WriteRaw(new("W", 1, 1), new byte[] { 9, 0 }));
        try
        {
            Wait(() => runtime.PendingCommandCount == 1);
            runtime.SetDiagnosticMode(true);
            runtime.SetDiagnosticMode(false);
        }
        finally { transport.Release.Set(); }
        active.GetAwaiter().GetResult();
        Expect<IOException>(() => queued.GetAwaiter().GetResult());
        Require(transport.WritesAt(0) == 1 && transport.WritesAt(1) == 0, "Queued direct write crossed mode transition.");

        transport.BeforeRead = () =>
        {
            runtime.SetDiagnosticMode(true);
            runtime.SetDiagnosticMode(false);
        };
        Expect<IOException>(() => runtime.WriteBit(Bit(1).Binding, true, WritePolicy.WriteThrough));
        Require(transport.WritesAt(1) == 0 && transport.Writes == 1, "Direct bit write crossed a mode transition during baseline read.");
        transport.BeforeRead = null;
        runtime.WriteRaw(new("W", 1, 1), new byte[] { 11, 0 });
        Require(transport.GetWord(1) == 11 && transport.WritesAt(1) == 1, "Fresh direct write failed.");
    }

    public static void DiagnosticReadbackAcrossStop()
    {
        var transport = new FakeTransport();
        using var runtime = Create(transport, new Clock());
        var word = Word(1);
        runtime.Start();
        Wait(() => runtime.IsConnected);
        runtime.SetDiagnosticMode(true);
        transport.BeforeRead = () =>
        {
            transport.SetWord(1, 99); // Distinguish late hardware feedback from the successful write.
            runtime.BeginStop();
        };
        var result = runtime.WriteDiagnosticAsync(word, (ushort)42).GetAwaiter().GetResult();
        runtime.Stop();
        var bytes = new byte[2];
        Require(result.IsSuccess && transport.WritesAt(1) == 1 && transport.GetWord(1) == 99,
            "The diagnostic write or its readback did not reach the fake transport.");
        Require(!runtime.Store.TryReadUnits("W", 1, 1, bytes) || bytes[0] != 99,
            "Late diagnostic feedback entered the cache.");
    }

    public static void ScanReadAcrossStop()
    {
        var transport = new FakeTransport();
        var clock = new Clock();
        using var runtime = Create(transport, clock);
        runtime.AddMonitor(new(Word(15).Binding, MonitorMode.CyclicRead, TimeSpan.FromMilliseconds(1)));
        transport.BeforeRead = runtime.BeginStop;
        runtime.Start();
        Wait(() => Volatile.Read(ref transport.FirstScanWrites) >= 0);
        runtime.Stop(); // Join the worker before inspecting the raw cache.
        var data = new byte[2];
        Require(!runtime.Store.TryReadUnits("W", 15, 1, data), "Late scan populated the stopped cache.");
        transport.BeforeRead = null;
        transport.Memory[30] = 42;
        clock.Advance(1000);
        runtime.Start();
        Wait(() => runtime.Store.TryReadUnits("W", 15, 1, data) && data[0] == 42);
    }

    public static void FairnessAndLifetime()
    {
        var transport = new FakeTransport(); using var runtime = Create(transport, new Clock(), budget: 1);
        var outputs = Enumerable.Range(0, 4).Select(i => runtime.BindOutput(Word(i), Policy())).ToArray();
        foreach (var output in outputs) output.Stage(1);
        runtime.AddMonitor(new(Word(15).Binding, MonitorMode.CyclicRead, TimeSpan.FromMilliseconds(1)));
        runtime.Start(); Wait(() => transport.FirstScanWrites >= 0);
        Require(transport.FirstScanWrites <= 1, "Typed output traffic starved the first read scan.");
        foreach (var output in outputs) Done(output, 1);
        runtime.Stop(); outputs[0].Stage(9); runtime.Start(); Done(outputs[0], 2);
        Require(transport.GetWord(0) == 9 && transport.WritesAt(1) == 1, "Explicit stopped staging or RequireRestage restart policy failed.");
    }

    public static void DesiredScalarAllocation()
    {
        using var runtime = Create(new FakeTransport(), new Clock()); var output = runtime.BindOutput(Word(0), Policy()); output.Stage(42);
        for (int i = 0; i < 10000; i++) output.TryReadDesired(out _);
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10000; i++) { var sample = Desired(output); if (sample.Value != 42 || !sample.HasPending) throw new Exception("Bad desired sample."); }
        Require(GC.GetAllocatedBytesForCurrentThread() == before, "Desired scalar snapshots allocated in steady state.");
    }

    public static void PayloadIsolationAndValidation()
    {
        using var runtime = Create(new FakeTransport(), new Clock());
        var binary = runtime.BindOutput(new RegisterDefinition<byte[]>("Payload", new(new("W", 0), BuiltInValueTypes.Bytes, new(16, 2)), RegisterAccess.ReadWrite), Policy());
        byte[] caller = { 1, 2, 3, 4 }; var accepted = binary.Stage(caller); caller[0] = 99;
        var first = Desired(binary); Require(first.Value[0] == 1, "Caller mutation changed the captured desired payload.");
        first.Value[1] = 98; Require(Desired(binary).Value[1] == 2, "Desired snapshot exposed internal mutable storage.");
        Expect<ArgumentException>(() => binary.Stage(new byte[3]));
        Require(Desired(binary).Revision == accepted.Revision && Desired(binary).Value[0] == 1, "Rejected payload changed desired state.");
        var ascii = runtime.BindOutput(new RegisterDefinition<string>("Text", new(new("W", 4), BuiltInValueTypes.Ascii, new(16, 2)), RegisterAccess.ReadWrite), Policy());
        ascii.Stage("AOI"); Expect<ArgumentException>(() => ascii.Stage("TooLong")); Expect<ArgumentException>(() => ascii.Stage("\u4E2D"));
        Require(Desired(ascii).Value == "AOI" && Desired(ascii).Revision == 1, "Rejected ASCII input corrupted prior intent.");
        var date = runtime.BindOutput(new RegisterDefinition<DateTime>("Time", new(new("W", 8), BuiltInValueTypes.DateTime, new(16, 6)), RegisterAccess.ReadWrite), Policy());
        var value = new DateTime(2026, 10, 10, 12, 34, 56); date.Stage(value);
        Require(Desired(date).Value == value, "Typed date desired snapshot changed its wire value.");
    }

    private static void Await(ManualResetEventSlim signal) { if (!signal.Wait(5000)) throw new TimeoutException("Fake transfer was not entered."); }
    private static void Wait(Func<bool> predicate) { if (!SpinWait.SpinUntil(predicate, 5000)) throw new TimeoutException("Expected output state missing."); }
    private static void Require(bool condition, string message) { if (!condition) throw new InvalidOperationException(message); }
    private static void Expect<T>(Action action) where T : Exception { try { action(); } catch (T) { return; } throw new Exception($"Expected {typeof(T).Name}."); }
    private sealed class Clock : TimeProvider
    {
        private long _ticks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        private Action? _nextTimestamp;
        private int _callerThread;
        public void OnNextTimestamp(Action callback)
        {
            _callerThread = Environment.CurrentManagedThreadId;
            _nextTimestamp = callback;
        }
        public override long GetTimestamp()
        {
            if (Environment.CurrentManagedThreadId == _callerThread)
                Interlocked.Exchange(ref _nextTimestamp, null)?.Invoke();
            return Interlocked.Read(ref _ticks);
        }
        public override DateTimeOffset GetUtcNow() => new DateTimeOffset(2026, 10, 10, 0, 0, 0, TimeSpan.Zero).AddTicks(GetTimestamp());
        public void Advance(int milliseconds) => Interlocked.Add(ref _ticks, TimeSpan.FromMilliseconds(milliseconds).Ticks);
    }
    private sealed class FakeTransport : IRegisterTransport
    {
        public readonly byte[] Memory = new byte[256];
        public readonly ManualResetEventSlim Entered = new(), Release = new();
        public int UnitBytes = 2, Writes, Reads, Opens, Closes, Disposals, BlockAtWrite, LastWriteThread, OfflineAt = -1;
        public int FirstScanWrites = -1;
        public bool FailWriteOnce, FailReadOnce, ShortRead, ShortWrite, ReleasedWhileActive;
        public Action<int>? BeforeWrite; public Action? BeforeRead;
        private int _active;
        private readonly int[] _writesAt = new int[32];
        public int WritesAt(int index) => Volatile.Read(ref _writesAt[index]);
        public RegisterTransportCapabilities Capabilities { get; } = new(true, true, true, true);
        public IoResult Open() { Interlocked.Increment(ref Opens); return IoResult.Ok(); }
        public IoResult Close() { ReleasedWhileActive |= _active != 0; Interlocked.Increment(ref Closes); return IoResult.Ok(); }
        public IoResult Probe() => IoResult.Ok(); public IoResult Recover() => IoResult.Ok();
        public IoResult Read(RegisterRange range, Span<byte> destination)
        {
            Interlocked.Increment(ref Reads); Interlocked.Increment(ref _active);
            try
            {
                BeforeRead?.Invoke();
                if (range.StartUnit == OfflineAt) return IoResult.Offline("Injected output reconnect.");
                if (FailReadOnce) { FailReadOnce = false; return IoResult.ProtocolError(message: "Injected baseline failure."); }
                Memory.AsSpan((int)range.StartUnit * UnitBytes, range.UnitCount * UnitBytes).CopyTo(destination);
                if (range.StartUnit == 15) Interlocked.CompareExchange(ref FirstScanWrites, Volatile.Read(ref Writes), -1);
                return IoResult.Ok(ShortRead ? 0 : range.UnitCount);
            }
            finally { Interlocked.Decrement(ref _active); }
        }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source)
        {
            int count = Interlocked.Increment(ref Writes); Interlocked.Increment(ref _active);
            try
            {
                LastWriteThread = Environment.CurrentManagedThreadId; BeforeWrite?.Invoke(count);
                if (count == BlockAtWrite) { Entered.Set(); Await(Release); }
                source.CopyTo(Memory.AsSpan((int)range.StartUnit * UnitBytes)); Interlocked.Increment(ref _writesAt[(int)range.StartUnit]);
                if (FailWriteOnce) { FailWriteOnce = false; return IoResult.ProtocolError(123, "Injected uncertain transfer."); }
                return IoResult.Ok(ShortWrite ? 0 : range.UnitCount);
            }
            finally { Interlocked.Decrement(ref _active); }
        }
        public IoResult ReadBits(RegisterBitRange range, Span<byte> destination) { Interlocked.Increment(ref Reads); destination.Clear(); return IoResult.Ok(range.BitCount); }
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> source)
        {
            Interlocked.Increment(ref Writes);
            for (int i = 0; i < range.BitCount; i++)
            {
                int bit = (int)range.StartBit + i; byte mask = (byte)(1 << (bit % 8));
                if ((source[i / 8] & (1 << (i % 8))) != 0) Memory[bit / 8] |= mask; else Memory[bit / 8] &= (byte)~mask;
            }
            return IoResult.Ok(range.BitCount);
        }
        public void SetWord(int index, ushort value) { Memory[index * 2] = (byte)value; Memory[index * 2 + 1] = (byte)(value >> 8); }
        public ushort GetWord(int index) => (ushort)(Memory[index * 2] | Memory[index * 2 + 1] << 8);
        public void Dispose() { ReleasedWhileActive |= _active != 0; Interlocked.Increment(ref Disposals); }
    }
}
