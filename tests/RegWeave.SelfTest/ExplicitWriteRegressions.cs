using RegWeave.Core;
using RegWeave.Runtime;

internal static class ExplicitWriteRegressions
{
    private static OutputDeliveryPolicy Policy() => new(OutputDeliveryMode.ExplicitCommit, TimeSpan.Zero,
        OutputRecoveryPolicy.RequireRestage, OutputOwnership.Exclusive, OutputSemantics.NonIdempotentCommand);
    private static RegisterDefinition<ushort> Word(int index = 0) => new($"Command{index}",
        new(new("W", index), BuiltInValueTypes.UInt16, new(16, 1)), RegisterAccess.ReadWrite);
    private static RegisterDefinition<bool> Bit(int bit = 0, int unitBits = 16) => new($"Bit{bit}",
        new(new("W", 0), BuiltInValueTypes.Bit, new(unitBits, 1), bit), RegisterAccess.ReadWrite);
    private static ControllerRuntime Runtime(Transport transport, ControllerRuntimeOptions? options = null, int unitBits = 16,
        RegisterAccess access = RegisterAccess.ReadWrite)
    {
        var catalog = new RegisterAreaCatalog(); catalog.Register(new("W", RegisterAddressingMode.Unit, unitBits, 128, access,
            MaxReadUnits: 16, MaxWriteUnits: 16));
        return new(catalog, transport, TimeSpan.FromMilliseconds(1), TimeSpan.FromHours(1), options);
    }
    private static RegisterWriteReceipt Commit<T>(OutputSignal<T> output, CancellationToken token = default)
        => output.CommitAsync(token).GetAwaiter().GetResult();
    private static DesiredSignalSample<T> Desired<T>(OutputSignal<T> output) { output.TryReadDesired(out var result); return result; }
    public static void ExplicitEligibilityAndRearm()
    {
        var transport = new Transport(); using var runtime = Runtime(transport); var definition = Word();
        var output = runtime.BindOutput(definition, Policy());
        Check(ReferenceEquals(output, runtime.BindOutput(definition, Policy())), "Explicit output binding changed identity.");
        Reject<InvalidOperationException>(() => output.CommitAsync());
        runtime.Start(); runtime.ReadRaw(new("W", 100, 1)); Check(transport.Writes == 0, "Unstaged explicit output flushed zeros.");
        var stage = output.Stage(12); runtime.ReadRaw(new("W", 100, 1)); Thread.Sleep(20);
        Check(transport.Writes == 0 && Desired(output).HasPending, "Stage implicitly delivered a command.");
        var receipt = Commit(output); var result = receipt.Result;
        Check(result.IsFinal && result.Outcome == RegisterCommitOutcome.TransportSucceeded && result.ConfirmedUnits == 1
            && result.Revision == stage.Revision && result.SignalId == definition.Id && result.EndpointInstanceId == runtime.EndpointInstanceId
            && receipt.Completion.Result == result && Desired(output).TransferredRevision == stage.Revision,
            "Explicit commit lost transfer/revision/context.");
        Reject<InvalidOperationException>(() => output.CommitAsync());
        runtime.Stop(); runtime.Start(); runtime.ReadRaw(new("W", 100, 1)); Check(transport.Writes == 1, "Restart replayed a command.");
        var same = output.Stage(12); Check(same.Revision == 2 && same.Acceptance == StageAcceptance.Staged, "Same value did not explicitly rearm.");
        Commit(output); Check(transport.Writes == 2, "Restaged explicit output did not deliver.");
    }
    public static void MasksAndBit31()
    {
        var transport = new Transport(); transport.Memory[0] = 128;
        using var runtime = Runtime(transport); var bit = runtime.BindOutput(Bit(), Policy()); bit.Stage(true); runtime.Start();
        Check(Commit(bit).Result.Outcome == RegisterCommitOutcome.TransportSucceeded && transport.Memory[0] == 129
            && transport.Reads == 1 && transport.Writes == 1, "Command bit clobbered neighboring data or used unknown cache baseline.");
        var pmac = new Transport { UnitBytes = 4 }; pmac.Memory[0] = 128;
        using var pmacRuntime = Runtime(pmac, unitBits: 32); var bit31 = pmacRuntime.BindOutput(Bit(31, 32), Policy());
        bit31.Stage(true); pmacRuntime.Start(); Commit(bit31);
        Check(pmac.Memory[0] == 128 && pmac.Memory[3] == 128, "Bit31 command damaged neighboring PMAC bits.");
    }
    public static void CapturedRevisionAndReceiptIsolation()
    {
        var transport = new Transport { BlockAt = 1 }; using var runtime = Runtime(transport);
        var output = runtime.BindOutput(Word(), Policy()); output.Stage(1); runtime.Start();
        var firstTask = output.CommitAsync(); Await(transport.Entered); output.Stage(2); output.Stage(1);
        Reject<InvalidOperationException>(() => output.CommitAsync()); transport.Release.Set(); var first = firstTask.GetAwaiter().GetResult();
        var pending = Desired(output); Check(pending.Revision == 3 && pending.TransferredRevision == 1 && pending.HasPending,
            "Captured completion cleared a later A-B-A edit.");
        var second = Commit(output); Check(second.Result.Revision == 3 && first.Completion.Result.Revision == 1
            && Desired(output).TransferredRevision == 3 && transport.Writes == 2, "New commit overwrote the older receipt or lost its revision.");
    }
    public static void UncertaintyAndExplicitRestage()
    {
        var transport = new Transport { FailAt = 1 }; using var runtime = Runtime(transport);
        var output = runtime.BindOutput(Word(), Policy()); output.Stage(7); runtime.Start(); var failed = Commit(output).Result;
        Check(failed.IsFinal && failed.Outcome == RegisterCommitOutcome.DeliveryUncertain && failed.Result.NativeCode == 777
            && Desired(output).HasPending && Desired(output).TransferredRevision == 0 && transport.Memory[0] == 7,
            "Failed native delivery was silently acknowledged or treated as nondelivery.");
        Reject<InvalidOperationException>(() => output.CommitAsync()); runtime.ReadRaw(new("W", 100, 1)); Thread.Sleep(20);
        Check(transport.Writes == 1, "Uncertain command blindly retried.");
        output.Stage(7); Check(Commit(output).Result.Outcome == RegisterCommitOutcome.TransportSucceeded && transport.Writes == 2,
            "Explicit restage did not rearm uncertain work.");
    }
    public static void NativeDeadlineAndFinalReceipt()
    {
        var transport = new Transport { BlockAt = 1 }; using var runtime = Runtime(transport,
            new() { DirectOperationTimeout = TimeSpan.FromMilliseconds(150) });
        var output = runtime.BindOutput(Word(), Policy()); output.Stage(9); runtime.Start(); var task = output.CommitAsync(); Await(transport.Entered);
        var receipt = task.GetAwaiter().GetResult(); Check(!receipt.Result.IsFinal && receipt.Result.Outcome == RegisterCommitOutcome.DeliveryUncertain
            && receipt.Result.Result.Status == IoStatus.Timeout && !receipt.Completion.IsCompleted && Desired(output).State == OutputDeliveryState.Transferring,
            "Caller deadline claimed native cancellation or allowed another write.");
        Reject<InvalidOperationException>(() => output.CommitAsync()); transport.Release.Set(); var final = receipt.Completion.GetAwaiter().GetResult();
        Check(final.IsFinal && final.Outcome == RegisterCommitOutcome.TransportSucceeded && final.Revision == receipt.Result.Revision
            && Desired(output).TransferredRevision == 1 && transport.Writes == 1, "Late completion lost captured acknowledgement.");
    }
    public static void BoundedAdmissionCancellation()
    {
        var transport = new Transport { BlockAt = 1 }; using var runtime = Runtime(transport, new() { CommandQueueCapacity = 1 });
        var active = runtime.BindOutput(Word(), Policy()); var queued = runtime.BindOutput(Word(1), Policy()); var waiting = runtime.BindOutput(Word(2), Policy());
        active.Stage(1); queued.Stage(2); waiting.Stage(3); runtime.Start(); var activeTask = active.CommitAsync(); Await(transport.Entered);
        using var qCancel = new CancellationTokenSource(); var qTask = queued.CommitAsync(qCancel.Token); Wait(() => runtime.PendingCommandCount == 1);
        using var wCancel = new CancellationTokenSource(); var wTask = waiting.CommitAsync(wCancel.Token); Wait(() => runtime.WaitingCommandCount == 1);
        qCancel.Cancel(); wCancel.Cancel(); var q = qTask.GetAwaiter().GetResult(); var w = wTask.GetAwaiter().GetResult();
        Check(q.Result.IsFinal && w.Result.IsFinal && q.Result.Outcome == RegisterCommitOutcome.NotAttempted
            && w.Result.Outcome == RegisterCommitOutcome.NotAttempted && q.Completion.IsCompletedSuccessfully && w.Completion.IsCompletedSuccessfully
            && Desired(queued).HasPending && Desired(waiting).HasPending, "Cancelled admission/queued command remained eligible or lost intent.");
        transport.Release.Set(); activeTask.GetAwaiter().GetResult(); runtime.ReadRaw(new("W", 100, 1));
        Check(transport.Writes == 1 && runtime.WaitingCommandCount == 0 && runtime.CommandQueueHighWaterMark <= 1, "Cancelled work reached native transport.");
    }
    public static void BaselineDeadlinePreventsWrite()
    {
        var transport = new Transport { BlockRead = true }; using var runtime = Runtime(transport,
            new() { DirectOperationTimeout = TimeSpan.FromMilliseconds(150) });
        var output = runtime.BindOutput(Bit(), Policy()); output.Stage(true); runtime.Start();
        var task = output.CommitAsync(); Await(transport.Entered); var receipt = task.GetAwaiter().GetResult();
        Check(!receipt.Result.IsFinal && !receipt.Completion.IsCompleted && transport.Writes == 0,
            "Blocked baseline read fabricated a final command result.");
        transport.Release.Set(); var final = receipt.Completion.GetAwaiter().GetResult();
        Check(final.IsFinal && final.Outcome == RegisterCommitOutcome.NotAttempted && final.Result.Status == IoStatus.Cancelled
            && transport.Writes == 0 && Desired(output).HasPending && Desired(output).TransferredRevision == 0,
            "Expired baseline deadline still dispatched the command write.");
    }
    public static void BaselineFailureAndShortCounts()
    {
        var transport = new Transport(); using var runtime = Runtime(transport);
        var output = runtime.BindOutput(Bit(), Policy(), TimeSpan.FromSeconds(1)); runtime.Start();
        runtime.ReadRaw(new("W", 0, 1)); transport.FailRead = true; output.Stage(true);
        Check(Commit(output).Result.Outcome == RegisterCommitOutcome.NotAttempted && transport.Writes == 0, "Baseline failure initiated a command write.");
        transport.FailRead = false; runtime.ReadRaw(new("W", 0, 1));
        output.Observed!.TryRead(out var fresh); Check(fresh.IsGood, "Valid readback did not restore input quality.");
        transport.ShortRead = true; output.Stage(true);
        Check(Commit(output).Result.Outcome == RegisterCommitOutcome.NotAttempted && transport.Writes == 0, "Short baseline initiated a command write.");
        output.Observed.TryRead(out var bad); Check(bad.Quality == SignalQuality.CommunicationError, "Short baseline left cached input marked Good.");
        transport.ShortRead = false; transport.ShortWrite = true; output.Stage(true);
        Check(Commit(output).Result.Outcome == RegisterCommitOutcome.DeliveryUncertain && Desired(output).TransferredRevision == 0,
            "Short write acknowledged the complete revision.");
    }
    public static void NativeBitsAndPayloadValidation()
    {
        var transport = new Transport(); var catalog = new RegisterAreaCatalog();
        catalog.Register(new("B", RegisterAddressingMode.Bit, 1, 128, RegisterAccess.ReadWrite));
        using var runtime = new ControllerRuntime(catalog, transport);
        var output = runtime.BindOutput(new RegisterDefinition<bool>("Pulse", new(new("B", 5), BuiltInValueTypes.Bit, new(1, 1)), RegisterAccess.ReadWrite), Policy());
        output.Stage(true); runtime.Start(); var result = Commit(output).Result;
        Check(result.SignalId == "Pulse" && result.ConfirmedUnits == 1 && transport.BitWrites == 1 && transport.Reads == 0
            && (transport.Memory[0] & 32) != 0, "Native one-shot bit used unit RMW or lost its bit address.");
        var payloadTransport = new Transport(); using var payloadRuntime = Runtime(payloadTransport);
        var bytes = payloadRuntime.BindOutput(new RegisterDefinition<byte[]>("Payload", new(new("W", 0), BuiltInValueTypes.Bytes, new(16, 2)), RegisterAccess.ReadWrite), Policy());
        byte[] caller = { 1, 2, 3, 4 }; bytes.Stage(caller); caller[0] = 99; Reject<ArgumentException>(() => bytes.Stage(new byte[3]));
        var text = payloadRuntime.BindOutput(new RegisterDefinition<string>("Text", new(new("W", 4), BuiltInValueTypes.Ascii, new(16, 2)), RegisterAccess.ReadWrite), Policy());
        text.Stage("AOI"); Reject<ArgumentException>(() => text.Stage("TooLong")); Reject<ArgumentException>(() => text.Stage("\u4E2D"));
        payloadRuntime.Start(); Commit(bytes); Commit(text);
        Check(payloadTransport.Memory[0] == 1 && Desired(text).Value == "AOI" && Desired(bytes).Revision == 1, "Rejected/caller-mutated payload corrupted intent.");
    }
    public static void PolicyAndOwnershipValidation()
    {
        using var runtime = Runtime(new Transport());
        Reject<NotSupportedException>(() => runtime.BindOutput(Word(), Policy() with { Recovery = OutputRecoveryPolicy.ReplayLatest }));
        Reject<ArgumentOutOfRangeException>(() => runtime.BindOutput(Word(), Policy() with { Interval = TimeSpan.FromMilliseconds(1) }));
        Reject<NotSupportedException>(() => runtime.BindOutput(Word(), Policy() with { Ownership = OutputOwnership.Shared }));
        var held = runtime.BindOutput(Word(), new(OutputDeliveryMode.OnChange, TimeSpan.FromSeconds(1),
            OutputRecoveryPolicy.RequireRestage, OutputOwnership.Exclusive, OutputSemantics.HeldState));
        held.Stage(1); Reject<InvalidOperationException>(() => held.CommitAsync());
        Reject<InvalidOperationException>(() => runtime.BindOutput(Bit(), Policy()));
        using var bounded = Runtime(new Transport(), new() { MaxCommitBytes = 1 });
        Reject<NotSupportedException>(() => bounded.BindOutput(Word(), Policy()));
        using var writeOnly = Runtime(new Transport(), access: RegisterAccess.WriteOnly);
        Reject<NotSupportedException>(() => writeOnly.BindOutput(new RegisterDefinition<bool>("WriteOnlyBit", Bit().Binding, RegisterAccess.WriteOnly), Policy()));
    }
    public static void ReconnectAndEpochRearm()
    {
        var transport = new Transport { OfflineAt = 1 }; using var runtime = Runtime(transport); var output = runtime.BindOutput(Word(), Policy());
        output.Stage(10); runtime.Start(); Check(Commit(output).Result.Outcome == RegisterCommitOutcome.DeliveryUncertain, "Offline write lost uncertainty.");
        Wait(() => runtime.IsConnected && transport.Opens >= 2); runtime.ReadRaw(new("W", 100, 1)); Check(transport.Writes == 1, "Reconnect replayed a command.");
        Reject<InvalidOperationException>(() => output.CommitAsync()); output.Stage(10); Commit(output);
        output.Stage(11); runtime.Stop(); runtime.Start(); runtime.ReadRaw(new("W", 100, 1));
        Reject<InvalidOperationException>(() => output.CommitAsync()); Check(transport.Writes == 2, "Epoch change delivered stale staged intent.");
        output.Stage(11); Commit(output); Check(transport.Writes == 3, "Post-epoch explicit restage failed.");
    }
    public static void SafeProviderErrorsAndReentrancy()
    {
        var transport = new Transport { ThrowAt = 1 }; using var runtime = Runtime(transport); var output = runtime.BindOutput(Word(), Policy());
        output.Stage(1); runtime.Start(); var failed = Commit(output).Result;
        Check(failed.IsFinal && failed.Outcome == RegisterCommitOutcome.DeliveryUncertain && !failed.Result.Message!.Contains("SECRET"),
            "Provider exception exposed contents or concealed uncertain delivery.");
        var otherTransport = new Transport(); using var otherRuntime = Runtime(otherTransport);
        var first = otherRuntime.BindOutput(Word(), Policy()); var nested = otherRuntime.BindOutput(Word(1), Policy());
        otherTransport.Callback = _ => { nested.Stage(2); Reject<InvalidOperationException>(() => Commit(nested)); };
        first.Stage(1); otherRuntime.Start(); Commit(first);
        Check(otherTransport.Writes == 1 && Desired(nested).State == OutputDeliveryState.AwaitingRestage, "Reentrant submission deadlocked or retained native ownership.");
    }
    public static void NativeActiveDispose()
    {
        var transport = new Transport { BlockAt = 1 }; var runtime = Runtime(transport, new() { ShutdownTimeout = TimeSpan.FromMilliseconds(40) });
        var output = runtime.BindOutput(Word(), Policy()); output.Stage(5); runtime.Start(); var task = output.CommitAsync(); Await(transport.Entered);
        Reject<TimeoutException>(() => runtime.Dispose()); var receipt = task.GetAwaiter().GetResult();
        Check(!receipt.Result.IsFinal && receipt.Result.Outcome == RegisterCommitOutcome.DeliveryUncertain
            && !receipt.Completion.IsCompleted && transport.Disposals == 0, "Dispose released an active native command.");
        Reject<ObjectDisposedException>(() => output.CommitAsync()); transport.Release.Set(); var final = receipt.Completion.GetAwaiter().GetResult();
        Wait(() => transport.Disposals == 1); Check(final.Outcome == RegisterCommitOutcome.TransportSucceeded
            && !transport.ReleasedWhileActive && transport.Writes == 1, "Late command result depended on disposed handle access or native release was premature.");
    }
    private static void Check(bool condition, string message) { if (!condition) throw new Exception(message); }
    private static void Await(ManualResetEventSlim signal) { if (!signal.Wait(5000)) throw new TimeoutException("Native write not entered."); }
    private static void Wait(Func<bool> condition) { if (!SpinWait.SpinUntil(condition, 5000)) throw new TimeoutException("Explicit write state missing."); }
    private static void Reject<T>(Action action) where T : Exception { try { action(); } catch (T) { return; } throw new Exception($"Expected {typeof(T).Name}."); }
    private sealed class Transport : IRegisterTransport
    {
        public byte[] Memory = new byte[512]; public ManualResetEventSlim Entered = new(), Release = new();
        public int UnitBytes = 2, Reads, Writes, BitWrites, Opens, BlockAt, FailAt, OfflineAt, ThrowAt, Disposals, Active;
        public bool FailRead, ShortRead, ShortWrite, ReleasedWhileActive, BlockRead; public Action<int>? Callback;
        public RegisterTransportCapabilities Capabilities { get; } = new(true, true, true, true);
        public IoResult Open() { Interlocked.Increment(ref Opens); return IoResult.Ok(); }
        public IoResult Close() { ReleasedWhileActive |= Active != 0; return IoResult.Ok(); }
        public IoResult Probe() => IoResult.Ok(); public IoResult Recover() => IoResult.Ok();
        public IoResult Read(RegisterRange range, Span<byte> destination)
        {
            Interlocked.Increment(ref Active); Interlocked.Increment(ref Reads);
            try
            {
                if (BlockRead) { Entered.Set(); Await(Release); }
                if (FailRead) return IoResult.ProtocolError();
                Memory.AsSpan((int)range.StartUnit * UnitBytes, range.UnitCount * UnitBytes).CopyTo(destination);
                return IoResult.Ok(ShortRead ? 0 : range.UnitCount);
            }
            finally { Interlocked.Decrement(ref Active); }
        }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> bytes)
        {
            Interlocked.Increment(ref Active); int number = Interlocked.Increment(ref Writes);
            try
            {
                Callback?.Invoke(number); if (number == BlockAt) { Entered.Set(); Await(Release); }
                bytes.CopyTo(Memory.AsSpan((int)range.StartUnit * UnitBytes));
                if (number == ThrowAt) throw new InvalidOperationException("SECRET native command exception");
                return number == OfflineAt ? IoResult.Offline() : number == FailAt ? IoResult.ProtocolError(777, "Injected uncertain command")
                    : IoResult.Ok(ShortWrite ? 0 : range.UnitCount);
            }
            finally { Interlocked.Decrement(ref Active); }
        }
        public IoResult ReadBits(RegisterBitRange range, Span<byte> destination) { destination[0] = (byte)((Memory[0] >> (int)range.StartBit) & 1); return IoResult.Ok(range.BitCount); }
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> source)
        {
            Interlocked.Increment(ref BitWrites); byte mask = (byte)(1 << (int)range.StartBit);
            Memory[0] = (source[0] & 1) != 0 ? (byte)(Memory[0] | mask) : (byte)(Memory[0] & ~mask); return IoResult.Ok(range.BitCount);
        }
        public void Dispose() { ReleasedWhileActive |= Active != 0; Interlocked.Increment(ref Disposals); }
    }
}
