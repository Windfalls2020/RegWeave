using RegWeave.Codecs;
using RegWeave.Core;
using RegWeave.Runtime;

internal static class DirectReadRegressions
{
    private static RegisterDefinition<ushort> Word(int start = 0)
        => new($"Word{start}", new(new("W", start), BuiltInValueTypes.UInt16, new(16, 1)), RegisterAccess.ReadWrite);
    private static ControllerRuntime Runtime(Transport transport, ControllerRuntimeOptions? options = null)
    {
        var catalog = new RegisterAreaCatalog(); catalog.Register(new("W", RegisterAddressingMode.Unit, 16, 128,
            RegisterAccess.ReadWrite, MaxReadUnits: 16, MaxWriteUnits: 16));
        return new(catalog, transport, TimeSpan.FromMilliseconds(1), TimeSpan.FromHours(1), options);
    }
    private static InputSignal<T> Input<T>(ControllerRuntime runtime, RegisterDefinition<T> definition)
        => runtime.BindInput(definition, TimeSpan.FromSeconds(1));
    private static RegisterDirectReadReceipt<T> Read<T>(InputSignal<T> input, CancellationToken token = default)
        => input.ReadAsync(token).GetAwaiter().GetResult();
    public static void TypedWorkerReadAndDesiredIsolation()
    {
        var transport = new Transport(); transport.Memory[0] = 42;
        using var runtime = Runtime(transport); var definition = Word(); var input = Input(runtime, definition);
        runtime.Write(definition.Binding, (ushort)99); runtime.Start();
        int caller = Environment.CurrentManagedThreadId; var receipt = Read(input); var result = receipt.Result;
        Check(result.IsFinal && result.HasValue && result.Value == 42 && result.Quality == SignalQuality.Good
            && result.Result.IsSuccess && result.ConfirmedUnits == 1 && result.RequestedUnits == 1
            && result.EndpointInstanceId == runtime.EndpointInstanceId && result.SignalId == definition.Id
            && result.OperationId != Guid.Empty && result.CompletedAt is not null && transport.LastThread != caller,
            "Explicit read lost typed value, worker ownership or operation context.");
        Check(receipt.Completion.IsCompletedSuccessfully && receipt.Completion.Result.OperationId == result.OperationId,
            "Final receipt did not expose its completed operation.");
        input.TryRead(out var observed); Check(observed.IsGood && observed.Value == 42
            && runtime.Read<ushort>(definition.Binding, ReadPolicy.Desired) == 99, "Read leaked desired data or changed pending intent.");
        Check(Read(input).Result.OperationId != result.OperationId, "Distinct reads reused operation identity.");
    }
    public static void SplitCaptureAndPartialFailure()
    {
        var transport = new Transport(); Array.Fill(transport.Memory, (byte)3);
        using var runtime = Runtime(transport);
        var definition = new RegisterDefinition<byte[]>("Payload", new(new("W", 0), BuiltInValueTypes.Bytes, new(16, 40)), RegisterAccess.ReadOnly);
        var input = Input(runtime, definition); runtime.Start(); var first = Read(input).Result;
        Check(first.HasValue && first.Value.Length == 80 && first.Value.All(b => b == 3)
            && transport.Counts.SequenceEqual(new[] { 16, 16, 8 }), "Read failed request splitting/capture.");
        first.Value[0] = 99; input.TryRead(out var detached); Check(detached.Value[0] == 3, "Result exposed mutable shadow bytes.");
        Array.Fill(transport.Memory, (byte)4); transport.FailAt = 5;
        var failed = Read(input).Result;
        Check(failed.IsFinal && !failed.HasValue && failed.ConfirmedUnits == 16 && failed.Result.NativeCode == 321
            && failed.Quality == SignalQuality.CommunicationError && transport.Reads == 5, "Partial direct read fabricated complete data.");
        input.TryRead(out var retained); Check(retained.Value.All(b => b == 3) && retained.Quality == SignalQuality.CommunicationError,
            "Partial capture overwrote the previous complete payload.");
        Reject<InvalidOperationException>(() => { _ = failed.Value; });
    }
    public static void NativeBitsAndSlices()
    {
        var transport = new Transport(); transport.Memory[0] = 1; transport.Memory[2] = 17;
        var catalog = new RegisterAreaCatalog();
        catalog.Register(new("W", RegisterAddressingMode.Unit, 16, 128, RegisterAccess.ReadWrite));
        catalog.Register(new("B", RegisterAddressingMode.Bit, 1, 128, RegisterAccess.ReadWrite));
        using var runtime = new ControllerRuntime(catalog, transport);
        var bit = Input(runtime, new RegisterDefinition<bool>("NativeBit", new(new("B", 0), BuiltInValueTypes.Bit, new(1, 1)), RegisterAccess.ReadOnly));
        var slice = Input(runtime, new RegisterDefinition<ushort>("Slice", Word().Binding with { PhysicalUnitCountOverride = 2, ValueByteOffset = 2 }, RegisterAccess.ReadOnly));
        runtime.Start(); Check(Read(bit).Result.Value && transport.BitReads == 1, "Native Boolean read used unit addressing.");
        Check(Read(slice).Result.Value == 17, "Typed direct read ignored its physical slice.");
    }
    public static void CyclicShortReadsNeverPublishGood()
    {
        foreach(bool bits in new[]{false,true})
        {
            var transport=new Transport { AlwaysShort=true }; transport.Memory[0]=1;
            var catalog=new RegisterAreaCatalog();
            catalog.Register(new("W",RegisterAddressingMode.Unit,16,128,RegisterAccess.ReadWrite));
            catalog.Register(new("B",RegisterAddressingMode.Bit,1,128,RegisterAccess.ReadWrite));
            using var runtime=new ControllerRuntime(catalog,transport,TimeSpan.FromMilliseconds(1),TimeSpan.FromHours(1));
            if(bits)
            {
                var definition=new RegisterDefinition<bool>("CyclicAck",new(new("B",0),BuiltInValueTypes.Bit,new(1,1)),RegisterAccess.ReadOnly);
                var input=Input(runtime,definition);
                runtime.AddMonitor(new RegisterMonitor(definition.Binding,MonitorMode.CyclicRead,TimeSpan.FromHours(1)));
                runtime.Start();Wait(()=>runtime.Health.ConsecutiveFailures>0);
                input.TryRead(out var sample);Check(!sample.HasValue && !sample.IsGood,"Incomplete ACK read published a good value.");
            }
            else
            {
                var definition=new RegisterDefinition<int>("CyclicStatus",new(new("W",0),BuiltInValueTypes.Int32,new(16,2)),RegisterAccess.ReadOnly);
                var input=Input(runtime,definition);
                runtime.AddMonitor(new RegisterMonitor(definition.Binding,MonitorMode.CyclicRead,TimeSpan.FromHours(1)));
                runtime.Start();Wait(()=>runtime.Health.ConsecutiveFailures>0);
                input.TryRead(out var sample);Check(!sample.HasValue && !sample.IsGood,"Incomplete word read published a good value.");
            }
        }
    }
    public static void InvalidWireDate()
    {
        var transport = new Transport(); using var runtime = Runtime(transport);
        var definition = new RegisterDefinition<DateTime>("Date", new(new("W", 0), BuiltInValueTypes.DateTime, new(16, 6)), RegisterAccess.ReadOnly);
        var input = Input(runtime, definition); runtime.Start(); var invalid = Read(input).Result;
        Check(invalid.Result.IsSuccess && invalid.IsFinal && !invalid.HasValue && invalid.Quality == SignalQuality.InvalidData,
            "Wire decode validity was confused with native transfer success.");
        var date = new DateTime(2026, 10, 10, 12, 34, 56); RegisterCodec.Encode(definition.Binding, date, transport.Memory);
        var valid = Read(input).Result; Check(valid.HasValue && valid.Value == date && valid.Quality == SignalQuality.Good, "Valid date did not recover.");
    }
    public static void NativeDeadlineAndLateCompletion()
    {
        var transport = new Transport { BlockAt = 1 }; transport.Memory[0] = 27;
        using var runtime = Runtime(transport, new() { DirectOperationTimeout = TimeSpan.FromMilliseconds(150) });
        var input = Input(runtime, Word()); runtime.Start(); var task = input.ReadAsync(); Await(transport.Entered);
        var receipt = task.GetAwaiter().GetResult(); var deadline = receipt.Result;
        Check(!deadline.IsFinal && !deadline.HasValue && deadline.Result.Status == IoStatus.Timeout
            && !receipt.Completion.IsCompleted && runtime.DirectOperationTimeoutCount == 1,
            "Caller deadline claimed that active native read was completed.");
        transport.Release.Set(); var final = receipt.Completion.GetAwaiter().GetResult();
        Check(final.IsFinal && final.HasValue && final.Value == 27 && final.OperationId == deadline.OperationId
            && final.Result.IsSuccess, "Late native completion lost value or operation identity.");
    }
    public static void DirectReadAcrossStop()
    {
        var transport = new Transport { BlockAt = 1 };
        transport.Memory[0] = 42;
        using var runtime = Runtime(transport);
        var input = Input(runtime, Word());
        runtime.Start();
        var pending = input.ReadAsync();
        Await(transport.Entered);
        try { runtime.BeginStop(); }
        finally { transport.Release.Set(); }
        var receipt = pending.GetAwaiter().GetResult();
        var final = receipt.Completion.GetAwaiter().GetResult();
        runtime.Stop();
        Check(final.Result.IsSuccess && final.Value == 42 && final.Quality == SignalQuality.Disconnected,
            "The historical transfer lost its value or qualified after shutdown.");
        Check(!runtime.Store.TryReadUnits("W", 0, 1, new byte[2]), "A late explicit read populated the cache.");
    }

    public static void CancellationBetweenReadRequests()
    {
        var transport = new Transport(); using var runtime = Runtime(transport); using var cancel = new CancellationTokenSource();
        var input = Input(runtime, new RegisterDefinition<byte[]>("Block", new(new("W", 0), BuiltInValueTypes.Bytes, new(16, 40)), RegisterAccess.ReadOnly));
        transport.Callback = _ => cancel.Cancel(); runtime.Start(); var receipt = Read(input, cancel.Token);
        var final = receipt.Completion.GetAwaiter().GetResult();
        Check(final.IsFinal && final.Result.Status == IoStatus.Cancelled && final.ConfirmedUnits == 16
            && !final.HasValue && transport.Reads == 1, "Cancellation dispatched remaining requests or exposed a partial typed value.");
    }
    public static void BoundedQueueCancellation()
    {
        var transport = new Transport { BlockAt = 1 }; using var runtime = Runtime(transport, new() { CommandQueueCapacity = 1 });
        var first = Input(runtime, Word()); var queued = Input(runtime, Word(1)); var waiting = Input(runtime, Word(2)); runtime.Start();
        var active = first.ReadAsync(); Await(transport.Entered);
        using var queuedCancel = new CancellationTokenSource(); var queuedTask = queued.ReadAsync(queuedCancel.Token);
        Wait(() => runtime.PendingCommandCount == 1);
        using var waitingCancel = new CancellationTokenSource(); var waitingTask = waiting.ReadAsync(waitingCancel.Token);
        Wait(() => runtime.WaitingCommandCount == 1); queuedCancel.Cancel(); waitingCancel.Cancel();
        var q = queuedTask.GetAwaiter().GetResult(); var w = waitingTask.GetAwaiter().GetResult();
        Check(q.Result.IsFinal && w.Result.IsFinal && q.Result.ConfirmedUnits == 0 && w.Result.ConfirmedUnits == 0
            && q.Completion.IsCompletedSuccessfully && w.Completion.IsCompletedSuccessfully, "Undispatched cancellation left typed results incomplete.");
        transport.Release.Set(); active.GetAwaiter().GetResult(); runtime.ReadRaw(new("W", 100, 1));
        Check(transport.Reads == 2 && runtime.WaitingCommandCount == 0 && runtime.CommandQueueHighWaterMark <= 1, "Cancelled async reads reached native transport.");
    }
    public static void ShortCountsAndSafeExceptions()
    {
        foreach (bool throws in new[] { false, true })
        {
            var transport = new Transport { ShortAt = throws ? 0 : 1, ThrowAt = throws ? 1 : 0 };
            using var runtime = Runtime(transport); var input = Input(runtime, Word()); runtime.Start(); var result = Read(input).Result;
            Check(result.IsFinal && !result.HasValue && !result.Result.IsSuccess && result.ConfirmedUnits == 0
                && !result.Result.Message!.Contains("SECRET"), "Short/exception read exposed invalid bytes or exception contents.");
            input.TryRead(out var sample); Check(!sample.HasValue && sample.Quality == SignalQuality.CommunicationError,
                "Failed read initialized the observed cache.");
        }
    }
    public static void BoundsOfflineAndReentrancy()
    {
        var transport = new Transport(); using var runtime = Runtime(transport, new() { MaxDirectReadBytes = 2, MaxDirectReadRequests = 1 });
        var input = Input(runtime, Word()); Check(Read(input).Result.IsFinal && transport.Reads == 0, "Stopped read initiated transport I/O.");
        var large = Input(runtime, new RegisterDefinition<byte[]>("Large", new(new("W", 0), BuiltInValueTypes.Bytes, new(16, 2)), RegisterAccess.ReadOnly));
        Reject<NotSupportedException>(() => Read(large));
        Reject<ArgumentOutOfRangeException>(() => Runtime(new Transport(), new() { MaxDirectReadBytes = 0 }));
        Reject<ArgumentOutOfRangeException>(() => Runtime(new Transport(), new() { MaxDirectReadRequests = 0 }));
        transport.Offline = true; runtime.Start(); var failed = Read(input);
        Check(failed.Result.IsFinal && !failed.Result.HasValue && failed.Completion.IsCompletedSuccessfully && transport.Reads == 0,
            "Offline dispatch left completion unresolved.");
        var online = new Transport(); using var onlineRuntime = Runtime(online); var onlineInput = Input(onlineRuntime, Word());
        online.Callback = _ => Reject<InvalidOperationException>(() => Read(onlineInput));
        onlineRuntime.Start(); Check(Read(onlineInput).Result.HasValue && online.Reads == 1, "Reentrant async request deadlocked or reached hardware.");
    }
    public static void DisposeWhileReadActive()
    {
        var transport = new Transport { BlockAt = 1 }; transport.Memory[0] = 31;
        var runtime = Runtime(transport, new() { ShutdownTimeout = TimeSpan.FromMilliseconds(40) }); var input = Input(runtime, Word());
        runtime.Start(); var task = input.ReadAsync(); Await(transport.Entered); Reject<TimeoutException>(() => runtime.Dispose());
        var receipt = task.GetAwaiter().GetResult(); Check(!receipt.Result.IsFinal && !receipt.Completion.IsCompleted
            && transport.Disposals == 0, "Dispose released native read ownership or invented completion.");
        Reject<ObjectDisposedException>(() => Read(input)); transport.Release.Set();
        var final = receipt.Completion.GetAwaiter().GetResult(); Wait(() => transport.Disposals == 1);
        Check(final.IsFinal && final.Value == 31 && final.Quality == SignalQuality.Disconnected && !transport.DisposedWhileActive, "Final read receipt depended on disposed cache access.");
    }
    private static void Check(bool condition, string message) { if (!condition) throw new Exception(message); }
    private static void Await(ManualResetEventSlim signal) { if (!signal.Wait(5000)) throw new TimeoutException("Native read not entered."); }
    private static void Wait(Func<bool> condition) { if (!SpinWait.SpinUntil(condition, 5000)) throw new TimeoutException("Read state not reached."); }
    private static void Reject<T>(Action action) where T : Exception { try { action(); } catch (T) { return; } throw new Exception($"Expected {typeof(T).Name}."); }
    private sealed class Transport : IRegisterTransport
    {
        public byte[] Memory = new byte[256]; public List<int> Counts = new();
        public ManualResetEventSlim Entered = new(), Release = new();
        public int Reads, BitReads, BlockAt, FailAt, ShortAt, ThrowAt, Disposals, Active, LastThread;
        public bool Offline, DisposedWhileActive, AlwaysShort; public Action<int>? Callback;
        public RegisterTransportCapabilities Capabilities { get; } = new(true, true, true, true);
        public IoResult Open() => Offline ? IoResult.Offline() : IoResult.Ok();
        public IoResult Close() => IoResult.Ok(); public IoResult Probe() => IoResult.Ok(); public IoResult Recover() => IoResult.Ok();
        public IoResult Read(RegisterRange range, Span<byte> destination)
        {
            Interlocked.Increment(ref Active); int number = Interlocked.Increment(ref Reads);
            try
            {
                LastThread = Environment.CurrentManagedThreadId; Counts.Add(range.UnitCount); Callback?.Invoke(number);
                if (number == BlockAt) { Entered.Set(); Await(Release); }
                Memory.AsSpan((int)range.StartUnit * 2, range.UnitCount * 2).CopyTo(destination);
                if (number == ThrowAt) throw new InvalidOperationException("SECRET read exception contents");
                return number == FailAt ? IoResult.ProtocolError(321, "Injected read failure") : IoResult.Ok(AlwaysShort || number == ShortAt ? 0 : range.UnitCount);
            }
            finally { Interlocked.Decrement(ref Active); }
        }
        public IoResult ReadBits(RegisterBitRange range, Span<byte> destination) { Interlocked.Increment(ref BitReads); destination[0] = Memory[0]; return IoResult.Ok(AlwaysShort ? 0 : range.BitCount); }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source) => IoResult.Ok(range.UnitCount);
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> source) => IoResult.Ok(range.BitCount);
        public void Dispose() { DisposedWhileActive = Active != 0; Interlocked.Increment(ref Disposals); }
    }
}
