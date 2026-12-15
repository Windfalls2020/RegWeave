using System.Collections.Concurrent;
using RegWeave.Core;
using RegWeave.Runtime;

internal static class CyclicTimingContracts
{
    public static void CapturedImageExpires()
    {
        var clock = new Clock();
        var source = new CachedPoint();
        var image = new TaskInputImage(clock);
        var input = image.Bind(source);
        Check(!image.IsQualified(TimeSpan.FromMilliseconds(100), TimeSpan.Zero), "Uncaptured image qualified.");
        image.Capture();
        clock.Advance(79);
        Check(image.IsQualified(TimeSpan.FromMilliseconds(100), TimeSpan.Zero), "Image expired before its age budget.");
        clock.Advance(2);
        Check(!image.IsQualified(TimeSpan.FromMilliseconds(100), TimeSpan.Zero), "Repeated checks refreshed a captured image.");
        Check(input.Sample.Value == 42 && input.Sample.Age == TimeSpan.FromMilliseconds(20), "Qualification mutated the captured value.");
        source.Fail = true;
        try { image.Capture(); } catch (IOException) { }
        Check(!image.IsQualified(TimeSpan.MaxValue, TimeSpan.MaxValue), "A failed capture preserved qualification.");
        source.Fail = false;
        image.Capture();
        Check(image.IsQualified(TimeSpan.FromMilliseconds(100), TimeSpan.Zero), "Fresh capture could not recover.");
        clock.Advance(-1);
        Check(!image.IsQualified(TimeSpan.FromMilliseconds(100), TimeSpan.Zero), "A backwards monotonic clock qualified the image.");
    }

    public static void QueuedDecisionUsesImageClock()
    {
        var clock = new Clock();
        var provider = new Provider();
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        provider.BeforeRead = range => { if (range.StartUnit == 2) { entered.Set(); Check(release.Wait(5000), "Read was never released."); } };
        using var runtime = new ControllerRuntime(Catalog(), provider);
        var source = runtime.BindInput(Word(0), TimeSpan.FromSeconds(1));
        var output = runtime.BindOutput(Word(1), new OutputDeliveryPolicy(OutputDeliveryMode.ExplicitCommit,
            TimeSpan.Zero, OutputRecoveryPolicy.RequireRestage, OutputOwnership.Exclusive, OutputSemantics.NonIdempotentCommand));
        var image = new TaskInputImage(clock);
        image.Bind(source);
        runtime.Start();
        runtime.ReadRaw(new("W", 0, 1));
        var blocker = Task.Run(() => runtime.ReadRaw(new("W", 2, 1)));
        Check(entered.Wait(5000), "Blocking read did not start.");
        Task<RegisterWriteReceipt> queued;
        try
        {
            image.CaptureFor(output);
            clock.Advance(600);
            image.StageDecision(output, (ushort)7, TimeSpan.FromSeconds(1), TimeSpan.Zero);
            queued = output.CommitAsync();
            clock.Advance(401);
        }
        finally { release.Set(); }
        blocker.GetAwaiter().GetResult();
        var final = queued.GetAwaiter().GetResult().Completion.GetAwaiter().GetResult();
        Check(final.Outcome == RegisterCommitOutcome.NotAttempted && provider.Writes == 0, "Expired queued decision reached the transport.");
    }

    public static void CommandsYieldToCyclicReads()
    {
        var clock = new Clock();
        var provider = new Provider();
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var order = new ConcurrentQueue<long>();
        int initial = 0;
        provider.BeforeRead = range =>
        {
            order.Enqueue(range.StartUnit);
            if (range.StartUnit == 0 && Interlocked.Increment(ref initial) == 1)
            {
                entered.Set();
                Check(release.Wait(5000), "Initial scan was never released.");
            }
            else clock.Advance(range.StartUnit == 0 ? 1 : 5);
        };
        using var runtime = new ControllerRuntime(Catalog(), provider, TimeSpan.FromSeconds(1), options: new()
        { TimeProvider = clock, CommandProcessingBudget = TimeSpan.FromMilliseconds(2), MaxCommandsPerCycle = 16 });
        runtime.AddMonitor(new(Word(0).Binding, MonitorMode.CyclicRead, TimeSpan.FromMilliseconds(3)));
        var direct = runtime.BindInput(Word(1), TimeSpan.FromSeconds(1));
        runtime.Start();
        Check(entered.Wait(5000), "Initial cyclic scan did not start.");
        Task<RegisterDirectReadReceipt<ushort>>[] reads;
        try { reads = Enumerable.Range(0, 4).Select(_ => direct.ReadAsync()).ToArray(); }
        finally { release.Set(); }
        Task.WaitAll(reads);
        runtime.Stop();
        var sequence = order.ToArray();
        for (int i = 1; i < sequence.Length; i++)
            Check(sequence[i - 1] != 1 || sequence[i] != 1, "Direct commands monopolized a due scan.");
        Check(reads.All(read => read.Result.Result.Result.IsSuccess), "Cyclic priority starved direct commands.");
        Check(runtime.MaximumCommandDuration == TimeSpan.FromMilliseconds(5), "Command duration used the wrong clock.");
        Check(runtime.MaximumScanDuration >= TimeSpan.FromMilliseconds(1), "Scan duration did not include acquisition.");
    }

    public static void ScansWakeBeforeFallbackInterval()
    {
        var provider = new Provider();
        using var runtime = new ControllerRuntime(Catalog(), provider, TimeSpan.FromSeconds(2));
        runtime.AddMonitor(new(Word(0).Binding, MonitorMode.CyclicRead, TimeSpan.FromMilliseconds(10)));
        runtime.Start();
        Check(SpinWait.SpinUntil(() => Volatile.Read(ref provider.Reads) >= 3, 1000), "Scan waited for the fallback interval instead of its deadline.");
        runtime.Stop();
        var once = new Provider();
        using var oneShot = new ControllerRuntime(Catalog(), once, TimeSpan.FromSeconds(2));
        oneShot.AddMonitor(new(Word(0).Binding, MonitorMode.ReadOnce, TimeSpan.FromMilliseconds(10)));
        oneShot.Start();
        Check(SpinWait.SpinUntil(() => Volatile.Read(ref once.Reads) == 1, 1000), "One-shot scan never started.");
        Thread.Sleep(30);
        oneShot.Stop();
        Check(once.Reads == 1, "A completed one-shot was scheduled again.");

        var outputProvider = new Provider();
        using var outputOnly = new ControllerRuntime(Catalog(), outputProvider, TimeSpan.FromSeconds(2));
        var output = outputOnly.BindOutput(Word(1), new OutputDeliveryPolicy(OutputDeliveryMode.Cyclic,
            TimeSpan.FromMilliseconds(10), OutputRecoveryPolicy.RequireRestage, OutputOwnership.Exclusive, OutputSemantics.HeldState));
        output.Stage(7);
        outputOnly.Start();
        Check(SpinWait.SpinUntil(() => Volatile.Read(ref outputProvider.Writes) >= 3, 1000), "Output-only endpoint ignored its cyclic output deadline.");
    }

    public static void ImmediateOutputBacklogDoesNotInflateWakeLateness()
    {
        var clock = new Clock();
        clock.Advance(4 * 24 * 60 * 60 * 1000);
        var provider = new Provider();
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        using var runtime = new ControllerRuntime(Catalog(), provider, TimeSpan.FromSeconds(1),
            options: new() { TimeProvider = clock, MaxOutputTransfersPerCycle = 1 });
        var outputs = Enumerable.Range(1, 3).Select(index => runtime.BindOutput(Word(index), OutputDeliveryPolicy.HeldState)).ToArray();
        foreach (var output in outputs) output.Stage(1);
        runtime.Start();
        Check(SpinWait.SpinUntil(() => Volatile.Read(ref provider.Writes) == 3, 3000), "Initial output delivery failed.");
        provider.BeforeRead = _ => { entered.Set(); Check(release.Wait(5000), "Read was never released."); };
        var read = Task.Run(() => runtime.ReadRaw(new("W", 0, 1)));
        try
        {
            Check(entered.Wait(3000), "Blocking read did not start.");
            foreach (var output in outputs) output.Stage(2);
        }
        finally { release.Set(); }
        read.GetAwaiter().GetResult();
        Check(SpinWait.SpinUntil(() => Volatile.Read(ref provider.Writes) == 6, 3000), "Output backlog did not drain.");
        runtime.Stop();
        Check(runtime.MaximumWakeLateness < TimeSpan.FromSeconds(1), "An immediate work deadline was reported as a timed wake.");
    }

    public static void LocalOpenAndProbeDoNotResetReconnectBackoff()
    {
        var clock = new Clock();
        var provider = new Provider
        {
            Capabilities = new() { OpenVerifiesPeer = false, ProbeVerifiesPeer = false },
            ReadResult = IoResult.Timeout("No reply from unit 3.")
        };
        using var runtime = new ControllerRuntime(Catalog(), provider, TimeSpan.FromMilliseconds(5),
            TimeSpan.FromMilliseconds(5), new()
            {
                TimeProvider = clock,
                ReconnectInitialDelay = TimeSpan.FromMilliseconds(100),
                ReconnectMaximumDelay = TimeSpan.FromMilliseconds(400)
            });
        var input = runtime.BindInput(Word(0), TimeSpan.FromSeconds(1));
        runtime.Start();
        Check(SpinWait.SpinUntil(() => runtime.IsConnected, 2000), "A local open must allow data exchange.");
        clock.Advance(5);
        Check(SpinWait.SpinUntil(() => Volatile.Read(ref provider.Probes) >= 1, 2000), "The local probe was not attempted.");
        Check(runtime.Health is { IsPeerVerified: false, LastSuccess: null } && !runtime.WaitForReadyAsync().IsCompleted,
            "A local open or probe claimed peer verification or completed readiness.");

        Check(input.ReadAsync().GetAwaiter().GetResult().Result.Result.Status == IoStatus.Timeout, "First I/O timeout was lost.");
        Check(runtime.Health is { State: ConnectionState.Offline, ConsecutiveFailures: 1, IsPeerVerified: false }
            && runtime.Health.NextRetryAt == clock.GetUtcNow().AddMilliseconds(100), "Initial reconnect delay was wrong.");

        clock.Advance(100);
        Check(SpinWait.SpinUntil(() => runtime.IsConnected, 2000), "First reopen was not attempted.");
        int probes = Volatile.Read(ref provider.Probes);
        clock.Advance(5);
        Check(SpinWait.SpinUntil(() => Volatile.Read(ref provider.Probes) > probes, 2000), "The local probe did not run after reopening.");
        Check(runtime.Health is { IsPeerVerified: false, LastSuccess: null, ConsecutiveFailures: 1, LastErrorClass: ErrorClass.Timeout },
            "Local success erased the preceding failure.");
        Check(input.ReadAsync().GetAwaiter().GetResult().Result.Result.Status == IoStatus.Timeout, "Second I/O timeout was lost.");
        Check(runtime.Health is { State: ConnectionState.Offline, ConsecutiveFailures: 2 }
            && runtime.Health.NextRetryAt == clock.GetUtcNow().AddMilliseconds(200), "Repeated timeouts did not back off.");

        clock.Advance(199);
        Check(input.ReadAsync().GetAwaiter().GetResult().Result.Result.Status == IoStatus.Offline,
            "A command woke the worker before its retry deadline and initiated a transfer.");
        Check(provider.Opens == 2 && runtime.ProviderReadCount == 2, "Offline commands reached the provider.");
        clock.Advance(1);
        Check(SpinWait.SpinUntil(() => runtime.IsConnected, 2000), "Second reopen was not attempted.");
        provider.ReadResult = null;
        Check(input.ReadAsync().GetAwaiter().GetResult().Result.Result.IsSuccess, "The peer recovered but its reply was lost.");
        Check(runtime.Health is { IsPeerVerified: true, ConsecutiveFailures: 0, LastErrorClass: ErrorClass.None }
            && runtime.Health.LastSuccess == clock.GetUtcNow() && runtime.WaitForReadyAsync().IsCompletedSuccessfully,
            "A completed transfer did not verify the peer or complete readiness.");

        provider.ReadResult = IoResult.Timeout("No reply from unit 3.");
        input.ReadAsync().GetAwaiter().GetResult();
        Check(runtime.Health is { IsPeerVerified: false, ConsecutiveFailures: 1 }
            && runtime.Health.NextRetryAt == clock.GetUtcNow().AddMilliseconds(100), "Recovery did not reset the retry delay.");
        runtime.Stop();
    }

    public static void ExplicitStagingWakesOnlyWhenCommitted()
    {
        var provider = new Provider();
        using var runtime = new ControllerRuntime(Catalog(), provider, TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5));
        var output = runtime.BindOutput(Word(1), OutputDeliveryPolicy.Command);
        runtime.Start();
        Check(SpinWait.SpinUntil(() => runtime.ScanCount > 0, 2000), "The initial worker pass did not complete.");
        for (ushort value = 1; value <= 100; value++) output.Stage(value);
        Check(!SpinWait.SpinUntil(() => runtime.WorkSignalWakeCount > 0, 75),
            "Explicit staging woke the worker without any eligible output work.");
        Check(runtime.ProviderWriteCount == 0, "Explicit staging reached the provider without a commit.");
        var result = output.CommitAsync().GetAwaiter().GetResult().Result;
        Check(result.Outcome == RegisterCommitOutcome.TransportSucceeded
            && runtime.WorkSignalWakeCount == 1 && runtime.ProviderWriteCount == 1,
            "The explicit commit did not wake the worker and transfer once.");
        runtime.Stop();
    }

    public static void ScanActivityAndCommandDeadlinesAreDistinguished()
    {
        using var entered = new ManualResetEventSlim();
        using var released = new ManualResetEventSlim();
        var provider = new Provider
        {
            BeforeRead = range =>
            {
                if (range.StartUnit == 1)
                {
                    entered.Set();
                    Check(released.Wait(5000), "In-flight provider call was not released.");
                }
            }
        };
        using var runtime = new ControllerRuntime(Catalog(), provider, TimeSpan.FromMilliseconds(10),
            options: new() { DirectOperationTimeout = TimeSpan.FromMilliseconds(500) });
        var queuedInput = runtime.BindInput(Word(2), TimeSpan.FromSeconds(1));
        runtime.Start();
        Check(SpinWait.SpinUntil(() => runtime.EmptyScanPassCount >= 2 && runtime.TimedWakeCount > 0, 2000),
            "Idle passes and timed wakeups were not counted.");
        Check(runtime.ProviderReadCount == 0, "Idle passes were reported as transfer attempts.");
        var direct = Task.Run(() =>
        {
            try { runtime.ReadRaw(new("W", 1, 1)); }
            catch (ControllerOperationTimeoutException) { return; }
            throw new Exception("Blocking direct command did not time out.");
        });
        try
        {
            Check(entered.Wait(2000), "The blocking request was not dispatched.");
            var beforeDispatch = queuedInput.ReadAsync().GetAwaiter().GetResult();
            Check(beforeDispatch.Result.Result.Status == IoStatus.Timeout, "Queued caller did not time out.");
            direct.GetAwaiter().GetResult();
            Check(runtime.ProviderReadCount == 1 && runtime.DirectOperationTimeoutCount == 2
                && runtime.DirectTimeoutBeforeDispatchCount == 1 && runtime.DirectTimeoutAfterDispatchCount == 1,
                "Timeout counters did not distinguish queued and in-flight calls.");
        }
        finally { released.Set(); }

        runtime.AddMonitor(new(Word(0).Binding, MonitorMode.CyclicRead, TimeSpan.FromMilliseconds(10)));
        Check(SpinWait.SpinUntil(() => runtime.ScanCount > runtime.EmptyScanPassCount && runtime.ProviderReadCount > 1, 2000),
            "A work-bearing scan was not counted as a provider read.");
        runtime.Stop();
    }

    private static RegisterAreaCatalog Catalog()
    {
        var result = new RegisterAreaCatalog();
        result.Register(new("W", RegisterAddressingMode.Unit, 16, 4));
        return result;
    }

    private static RegisterDefinition<ushort> Word(int index) => new($"W{index}",
        new(new("W", index), BuiltInValueTypes.UInt16, new(16, 1)), RegisterAccess.ReadWrite);
    private static void Check(bool condition, string message) { if (!condition) throw new Exception(message); }

    private sealed class Clock : TimeProvider
    {
        private long _ticks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => Interlocked.Read(ref _ticks);
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddTicks(GetTimestamp());
        public void Advance(int milliseconds) => Interlocked.Add(ref _ticks, TimeSpan.FromMilliseconds(milliseconds).Ticks);
    }

    private sealed class CachedPoint : ICachedSignal<ushort>
    {
        public bool Fail;
        public string SignalId => "Point";
        public Guid EndpointInstanceId { get; } = Guid.NewGuid();
        public bool TryRead(out SignalSample<ushort> sample)
        {
            if (Fail) throw new IOException("Injected capture failure.");
            sample = SignalSample<ushort>.FromReadBack(42, DateTimeOffset.UnixEpoch, TimeSpan.FromMilliseconds(20), 1);
            return true;
        }
    }

    private sealed class Provider : IRegisterTransport
    {
        public Action<RegisterRange>? BeforeRead;
        public int Opens, Probes, Reads, Writes;
        public IoResult? ReadResult;
        public RegisterTransportCapabilities Capabilities { get; init; } = new(true, true, true, true);
        public IoResult Open() { Interlocked.Increment(ref Opens); return IoResult.Ok(); }
        public IoResult Close() => IoResult.Ok();
        public IoResult Probe() { Interlocked.Increment(ref Probes); return IoResult.Ok(); }
        public IoResult Recover() => IoResult.Ok();
        public IoResult Read(RegisterRange range, Span<byte> data)
        {
            Interlocked.Increment(ref Reads);
            BeforeRead?.Invoke(range);
            data.Clear();
            return ReadResult ?? IoResult.Ok(range.UnitCount);
        }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> data) { Interlocked.Increment(ref Writes); return IoResult.Ok(range.UnitCount); }
        public IoResult ReadBits(RegisterBitRange range, Span<byte> data) { data.Clear(); return IoResult.Ok(range.BitCount); }
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> data) => IoResult.Ok(range.BitCount);
        public void Dispose() { }
    }
}
