using RegWeave.Core;
using RegWeave.Runtime;

internal static class LifecycleRegressions
{
    public static void BeginStopRetainsActiveEvidence()
    {
        var transport = new FakeTransport { BlockWrite = true };
        using var runtime = Create(transport, timeoutMs: 150);
        var policy = new OutputDeliveryPolicy(OutputDeliveryMode.ExplicitCommit, TimeSpan.Zero,
            OutputRecoveryPolicy.RequireRestage, OutputOwnership.Exclusive, OutputSemantics.NonIdempotentCommand);
        var output = runtime.BindOutput(new RegisterDefinition<ushort>("Active", new(new("W", 0), BuiltInValueTypes.UInt16, new(16, 1)), RegisterAccess.ReadWrite), policy);
        output.Stage(7); runtime.Start(); Until(() => runtime.IsConnected);
        var active = output.CommitAsync(); Await(transport.Entered);
        var queued = Task.Run(() => CaptureCancellation(() => runtime.WriteRaw(new("W", 1, 1), new byte[] { 2, 0 })));
        Until(() => runtime.PendingCommandCount == 1);
        try
        {
            runtime.BeginStop(); runtime.BeginStop();
            Require(runtime.Health.State == ConnectionState.Stopping && !runtime.IsConnected && runtime.Start() == -1,
                "Quiescing exposed connected state or admitted a second owner.");
            Require(queued.Wait(3000) && !queued.Result.ExecutionStarted, "Quiescing did not settle queued work before dispatch.");
            var receipt = active.GetAwaiter().GetResult();
            Require(!receipt.Result.IsFinal && !receipt.Completion.IsCompleted && transport.Closes == 0 && transport.Disposals == 0,
                "Quiescing released active ownership or invented final evidence.");
            RejectStage(() => output.Stage(8));
            RejectStage(() => runtime.WriteRaw(new("W", 2, 1), new byte[] { 3, 0 }, stageOnly: true));
            RejectStage(() => runtime.WriteBit(new(new("W", 2), BuiltInValueTypes.Bit, new(16, 1), 0), true));
            RejectStage(() => runtime.WriteBit(new(new("B", 0), BuiltInValueTypes.Bit, new(1, 1)), true));
            RejectStage(() => runtime.WriteRawBits(new("B", 0, 1), new byte[] { 1 }, stageOnly: true));
            RejectStage(() => runtime.ReadRaw(new("W", 2, 1)));
            transport.Release.Set();
            var final = receipt.Completion.GetAwaiter().GetResult();
            Require(final.IsFinal && final.Outcome == RegisterCommitOutcome.TransportSucceeded && transport.Writes == 1,
                "Quiescing lost actual late success or dispatched queued work.");
            Require(runtime.Health.State == ConnectionState.Stopping && transport.Closes == 0, "Active completion released a quiesced owner.");
            Require(runtime.Stop() == 0 && transport.Closes == 1 && !transport.ReleasedWhileActive, "Final Stop failed to release the drained owner.");
            runtime.Start(); Until(() => runtime.IsConnected); Thread.Sleep(20);
            Require(transport.Writes == 1, "Restart replayed retained command intent.");
        }
        finally { transport.Release.Set(); }
    }

    public static void BeginStopDuringOpen()
    {
        var transport = new FakeTransport { BlockOpen = true };
        using var runtime = Create(transport);
        runtime.AddMonitor(new(new(new("W", 1), BuiltInValueTypes.UInt16, new(16, 1)), MonitorMode.CyclicRead, TimeSpan.FromMilliseconds(1)));
        runtime.Start(); Await(transport.Entered);
        try
        {
            runtime.BeginStop(); transport.Release.Set(); Thread.Sleep(50);
            Require(runtime.Health.State == ConnectionState.Stopping && !runtime.IsConnected && transport.Closes == 0
                && transport.Reads == 0 && transport.Writes == 0 && transport.Probes == 0,
                "Late open resumed scheduling or released the retained owner.");
            Require(runtime.Stop() == 0 && transport.Closes == 1, "Final Stop did not clean up late open.");
        }
        finally { transport.Release.Set(); }
    }

    private static void RejectStage(Action action)
    {
        try { action(); }
        catch (InvalidOperationException) { return; }
        throw new Exception("Quiesced runtime admitted new output/direct work.");
    }
    public static void Fairness()
    {
        var transport = new FakeTransport { BlockOpen = true };
        using var runtime = Create(transport, commands: 2, timeoutMs: 3000);
        runtime.AddMonitor(new(new(new("W", 1), BuiltInValueTypes.UInt16, new(16, 1)),
            MonitorMode.CyclicRead, TimeSpan.FromMilliseconds(1)));
        runtime.Start();
        Await(transport.Entered);
        var calls = Enumerable.Range(0, 12).Select(_ => Task.Factory.StartNew(
            () => runtime.ReadRaw(new("W", 0, 1)), TaskCreationOptions.LongRunning)).ToArray();
        Until(() => runtime.PendingCommandCount == 12);
        transport.Release.Set();
        Await(transport.Scan);
        Require(transport.DirectsAtFirstScan <= 2, "Queue drain starved the first scan.");
        Require(Task.WaitAll(calls, 5000), "Queued operations did not settle.");
    }

    public static void CallerDeadline()
    {
        var transport = new FakeTransport { BlockWrite = true };
        using var runtime = Create(transport);
        runtime.Start();
        Until(() => runtime.IsConnected);
        var first = Task.Run(() => CaptureTimeout(() => runtime.WriteRaw(new("W", 0, 1), new byte[] { 1, 0 })));
        Await(transport.Entered);
        var queued = Task.Run(() => CaptureTimeout(() => runtime.WriteRaw(new("W", 1, 1), new byte[] { 2, 0 })));
        Require(first.Wait(3000) && first.Result.ExecutionStarted, "Dispatched timeout lost uncertainty.");
        Require(queued.Wait(3000) && !queued.Result.ExecutionStarted, "Queued timeout was not canceled before dispatch.");
        transport.Release.Set();
        runtime.ReadRaw(new("W", 0, 1));
        Require(transport.Writes == 1, "An expired queued write reached hardware.");
    }

    public static void DeferredDisposal()
    {
        var transport = new FakeTransport { BlockWrite = true };
        var runtime = Create(transport, timeoutMs: 3000);
        runtime.Start();
        Until(() => runtime.IsConnected);
        var running = Task.Run(() => CaptureCancellation(() => runtime.WriteRaw(new("W", 0, 1), new byte[] { 1, 0 })));
        Await(transport.Entered);
        var queued = Task.Run(() => CaptureCancellation(() => runtime.WriteRaw(new("W", 1, 1), new byte[] { 2, 0 })));
        Until(() => runtime.PendingCommandCount == 1);
        try { runtime.Dispose(); throw new Exception("Blocked disposal reported success."); }
        catch (TimeoutException) { }
        Require(transport.Closes == 0 && transport.Disposals == 0, "Resources were released during native access.");
        Require(runtime.Stop() == -1, "A blocked worker reported stopped.");
        try { runtime.Start(); throw new Exception("Disposed runtime restarted."); }
        catch (ObjectDisposedException) { }
        Require(running.Wait(3000) && running.Result.ExecutionStarted, "Shutdown did not bound the active caller wait.");
        Require(queued.Wait(3000) && !queued.Result.ExecutionStarted, "Shutdown did not cancel queued work.");
        transport.Release.Set();
        Until(() => runtime.Health.State == ConnectionState.Disposed);
        Require(transport.Disposals == 1 && transport.Closes == 1 && !transport.ReleasedWhileActive,
            "Deferred cleanup did not preserve single-owner lifetime.");
        Require(transport.Writes == 1, "Shutdown dispatched queued work.");
        runtime.Dispose();
    }

    public static void StopRestartOwnership()
    {
        var transport = new FakeTransport { BlockOpen = true };
        using var runtime = Create(transport);
        runtime.Start();
        Await(transport.Entered);
        Require(runtime.Stop() == -1 && runtime.Start() == -1, "Second owner started while the first worker was blocked.");
        Require(transport.Opens == 1 && transport.Closes == 0, "Stop prematurely closed active transport.");
        transport.Release.Set();
        Until(() => runtime.Health.State == ConnectionState.Stopped);
        // Health is published in the final worker frame; Join establishes actual exit before restart.
        Require(runtime.Stop() == 0, "Exited worker did not settle.");
        Require(runtime.Start() == 0, "Clean stop prevented restart.");
        Until(() => transport.Opens == 2 && runtime.IsConnected);
    }

    public static void ReentrantDisposal()
    {
        var transport = new FakeTransport();
        var runtime = Create(transport);
        transport.OnWrite = runtime.Dispose;
        runtime.Start();
        Until(() => runtime.IsConnected);
        try { runtime.WriteRaw(new("W", 0, 1), new byte[] { 1, 0 }); }
        catch (ControllerOperationCanceledException) { }
        Until(() => runtime.Health.State == ConnectionState.Disposed);
        Require(!transport.ReleasedWhileActive && transport.Disposals == 1, "Self-disposal released the active native frame.");
    }

    public static void StopBetweenRmwCalls()
    {
        var transport = new FakeTransport();
        using var runtime = Create(transport);
        transport.OnRead = () => Require(runtime.Stop() == -1, "Worker self-stop reported immediate exit.");
        runtime.AddMonitor(new(new(new("W", 0), BuiltInValueTypes.UInt16, new(16, 1)),
            MonitorMode.CyclicWrite, TimeSpan.FromMilliseconds(1)));
        runtime.WriteBit(new(new("W", 0), BuiltInValueTypes.Bit, new(16, 1), 0), true);
        runtime.Start();
        Until(() => runtime.Health.State == ConnectionState.Stopped);
        Require(transport.Writes == 0 && runtime.Store.HasDirtyUnits("W", 0, 1),
            "Shutdown started the write half of RMW or acknowledged undelivered intent.");
    }

    public static void CloseFailureOwnership()
    {
        var transport = new FakeTransport { CloseResult = IoResult.Native(731) };
        var runtime = Create(transport);
        runtime.Start(); Until(() => runtime.IsConnected);
        var failure = CleanupError(runtime.Stop);
        Require(failure.Operation == "Close" && failure.Result.NativeCode == 731
            && runtime.CleanupFailure == failure && runtime.Health.State == ConnectionState.Stopping,
            "Close result was lost or shutdown falsely reported stopped.");
        CleanupError(runtime.Start);
        Require(transport.Opens == 1 && transport.Disposals == 0, "Failed close allowed another owner.");
        CleanupError(runtime.Stop);
        transport.CloseResult = IoResult.Ok();
        Require(runtime.Stop() == 0 && runtime.CleanupFailure == null, "Close could not be retried after actual exit.");
        Require(runtime.Start() == 0, "Successful close retry did not allow explicit restart.");
        Until(() => transport.Opens == 2 && runtime.IsConnected);
        runtime.Dispose();
        Require(!transport.ReleasedWhileActive && transport.Disposals == 1, "Cleanup violated transport lifetime.");
    }

    public static void ThrownCloseFailure()
    {
        var transport = new FakeTransport { ThrowClose = true };
        var runtime = Create(transport);
        runtime.Start(); Until(() => runtime.IsConnected);
        var failure = CleanupError(runtime.Stop);
        Require(failure.InnerException is InvalidOperationException
            && !failure.Message.Contains("secret") && runtime.Health.LastError == failure.Message,
            "Thrown cleanup error was hidden or provider detail leaked through health.");
        transport.ThrowClose = false;
        runtime.Stop(); runtime.Dispose();
    }

    public static void DisposalFailureRetry()
    {
        var transport = new FakeTransport { ThrowDispose = true };
        var runtime = Create(transport);
        var failure = CleanupError(() => { runtime.Dispose(); return 0; });
        Require(failure.Operation == "Dispose" && runtime.IsDisposed && runtime.CleanupFailure != null
            && runtime.Health.State == ConnectionState.Stopping,
            "Failed disposal reported success or reopened application access.");
        CleanupError(() => { runtime.Dispose(); return 0; });
        Require(transport.Disposals == 2, "Disposed flag prevented retrying failed native cleanup.");
        transport.ThrowDispose = false;
        runtime.Dispose(); runtime.Dispose();
        Require(transport.Disposals == 3 && runtime.CleanupFailure == null, "Successful disposal was not idempotent.");
    }

    public static void DeferredDisposalFailure()
    {
        var transport = new FakeTransport { BlockWrite = true, ThrowDispose = true };
        var runtime = Create(transport, timeoutMs: 3000);
        runtime.Start(); Until(() => runtime.IsConnected);
        var running = Task.Run(() => CaptureCancellation(() => runtime.WriteRaw(new("W", 0, 1), new byte[] { 1, 0 })));
        Await(transport.Entered);
        try { runtime.Dispose(); throw new Exception("Blocked worker disposal reported success."); }
        catch (TimeoutException) { }
        Require(transport.Disposals == 0 && transport.Closes == 0, "Native cleanup ran during an active call.");
        transport.Release.Set();
        Until(() => runtime.CleanupFailure?.Operation == "Dispose");
        Require(running.Wait(5000) && !transport.ReleasedWhileActive, "Late cleanup lost actual worker ownership.");
        CleanupError(runtime.Stop);
        transport.ThrowDispose = false;
        runtime.Dispose();
        Require(runtime.CleanupFailure == null && transport.Disposals == 2, "Late cleanup failure could not be retried.");
    }

    public static void ReconnectCloseFailure()
    {
        var transport = new FakeTransport { CloseResult = IoResult.Native(731) };
        using var runtime = Create(transport);
        runtime.Start(); Until(() => runtime.IsConnected);
        transport.FailProbe = true;
        Until(() => runtime.CleanupFailure != null);
        int closes = transport.Closes;
        Until(() => transport.Closes > closes);
        Require(transport.Opens == 1 && runtime.Health.State == ConnectionState.Offline,
            "Reconnect opened over an unresolved native handle.");
        transport.FailProbe = false; transport.CloseResult = IoResult.Ok();
        Until(() => transport.Opens == 2 && runtime.IsConnected);
        Require(runtime.CleanupFailure == null, "Successful recovery close left a stale cleanup fault.");
    }

    private static TransportCleanupException CleanupError(Func<int> action)
    {
        try { action(); }
        catch (TransportCleanupException error) { return error; }
        throw new Exception("Cleanup failure was not propagated to the lifetime owner.");
    }
    public static void OptionsValidation()
    {
        foreach (var options in new[] { new ControllerRuntimeOptions { CommandQueueCapacity = 0 }, new ControllerRuntimeOptions { MaxCommandsPerCycle = 0 },
            new ControllerRuntimeOptions { DirectOperationTimeout = TimeSpan.Zero },
            new ControllerRuntimeOptions { ShutdownTimeout = Timeout.InfiniteTimeSpan } })
        {
            try { using var runtime = Create(new FakeTransport(), options: options); }
            catch (ArgumentOutOfRangeException) { continue; }
            throw new Exception("Invalid runtime bounds were accepted.");
        }
    }

    public static void DisposedStorageHelpers()
    {
        var runtime = Create(new FakeTransport());
        runtime.Dispose();
        var binding = new RegisterBinding(new("W", 0), BuiltInValueTypes.UInt16, new(16, 1));
        foreach (Action action in new Action[] {
            () => runtime.ReadObserved(binding, new byte[2]),
            () => runtime.ReadDesired(binding, new byte[2]),
            () => runtime.ReadCached(binding, new byte[2]) })
        {
            try { action(); }
            catch (ObjectDisposedException) { continue; }
            catch (Exception ex) { throw new Exception("Disposed storage helper returned a data error instead of rejecting lifetime access.", ex); }
            throw new Exception("Disposed storage helper accepted access.");
        }
    }

    public static void QueueBackpressure()
    {
        var transport = new FakeTransport { BlockOpen = true };
        using var runtime = Create(transport, options: new()
        { CommandQueueCapacity = 2, DirectOperationTimeout = TimeSpan.FromMilliseconds(500),
            ShutdownTimeout = TimeSpan.FromMilliseconds(40) });
        runtime.Start();
        Await(transport.Entered);
        var calls = Enumerable.Range(0, 4).Select(_ => Task.Factory.StartNew(
            () => CaptureTimeout(() => runtime.WriteRaw(new("W", 0, 1), new byte[] { 1, 0 })),
            TaskCreationOptions.LongRunning)).ToArray();
        Until(() => runtime.PendingCommandCount == 2 && runtime.WaitingCommandCount == 2);
        Require(runtime.CommandQueueHighWaterMark == 2 && runtime.CommandQueueCapacity == 2,
            "Queue pressure metrics exceed/lose configured capacity.");
        Require(Task.WaitAll(calls, 5000) && calls.All(call => !call.Result.ExecutionStarted),
            "Backpressure did not expire callers before dispatch.");
        Require(runtime.DirectOperationTimeoutCount == 4 && runtime.WaitingCommandCount == 0,
            "Deadline/waiter metrics were not settled.");
        transport.Release.Set();
        Until(() => runtime.IsConnected && runtime.PendingCommandCount == 0);
        Require(transport.Writes == 0, "Expired overload work reached hardware.");
    }

    private static ControllerRuntime Create(FakeTransport transport, int commands = 2,
        int timeoutMs = 150, ControllerRuntimeOptions? options = null)
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(new("W", RegisterAddressingMode.Unit, 16, 16, RegisterAccess.ReadWrite));
        catalog.Register(new("B", RegisterAddressingMode.Bit, 1, 16, RegisterAccess.ReadWrite));
        return new(catalog, transport, TimeSpan.FromMilliseconds(1), options: options ?? new()
        { MaxCommandsPerCycle = commands, DirectOperationTimeout = TimeSpan.FromMilliseconds(timeoutMs),
            ShutdownTimeout = TimeSpan.FromMilliseconds(40) });
    }
    private static ControllerOperationTimeoutException CaptureTimeout(Action action)
    {
        try { action(); } catch (ControllerOperationTimeoutException ex) { return ex; }
        throw new Exception("Caller deadline was not enforced.");
    }
    private static ControllerOperationCanceledException CaptureCancellation(Action action)
    {
        try { action(); } catch (ControllerOperationCanceledException ex) { return ex; }
        throw new Exception("Shutdown did not cancel caller wait.");
    }
    private static void Await(ManualResetEventSlim signal)
    { if (!signal.Wait(5000)) throw new TimeoutException("Fake transport event missing."); }
    private static void Until(Func<bool> condition)
    { if (!SpinWait.SpinUntil(condition, 5000)) throw new TimeoutException("Expected runtime state missing."); }
    private static void Require(bool condition, string message)
    { if (!condition) throw new InvalidOperationException(message); }

    private sealed class FakeTransport : IRegisterTransport
    {
        public readonly ManualResetEventSlim Entered = new();
        public readonly ManualResetEventSlim Release = new();
        public readonly ManualResetEventSlim Scan = new();
        public bool BlockOpen, BlockWrite, ReleasedWhileActive;
        public volatile bool ThrowClose, ThrowDispose, FailProbe;
        public IoResult CloseResult = IoResult.Ok();
        public Action? OnWrite, OnRead;
        public int Opens, Closes, Disposals, Writes, Reads, Probes, DirectsAtFirstScan;
        private int _active, _directs;
        public RegisterTransportCapabilities Capabilities { get; } = new();
        public IoResult Open()
        {
            Interlocked.Increment(ref Opens);
            Interlocked.Increment(ref _active);
            try { if (BlockOpen && Opens == 1) { Entered.Set(); Await(Release); } return IoResult.Ok(); }
            finally { Interlocked.Decrement(ref _active); }
        }
        public IoResult Close() { ReleasedWhileActive |= Volatile.Read(ref _active) != 0; Interlocked.Increment(ref Closes); if (ThrowClose) throw new InvalidOperationException("secret endpoint detail"); return CloseResult; }
        public IoResult Probe() { Interlocked.Increment(ref Probes); return FailProbe ? IoResult.Offline() : IoResult.Ok(); }
        public IoResult Recover() => IoResult.Ok();
        public IoResult Read(RegisterRange range, Span<byte> destination)
        {
            Interlocked.Increment(ref _active);
            try
            {
                Interlocked.Increment(ref Reads); OnRead?.Invoke(); destination.Clear();
                if (range.StartUnit == 1 && !Scan.IsSet) { DirectsAtFirstScan = _directs; Scan.Set(); }
                else if (range.StartUnit == 0) Interlocked.Increment(ref _directs);
                return IoResult.Ok(range.UnitCount);
            }
            finally { Interlocked.Decrement(ref _active); }
        }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source)
        {
            Interlocked.Increment(ref Writes); Interlocked.Increment(ref _active);
            try { OnWrite?.Invoke(); if (BlockWrite && Writes == 1) { Entered.Set(); Await(Release); } return IoResult.Ok(range.UnitCount); }
            finally { Interlocked.Decrement(ref _active); }
        }
        public IoResult ReadBits(RegisterBitRange range, Span<byte> destination) => IoResult.Unsupported();
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> source) => IoResult.Unsupported();
        public void Dispose() { ReleasedWhileActive |= Volatile.Read(ref _active) != 0; Interlocked.Increment(ref Disposals); if (ThrowDispose) throw new InvalidOperationException("secret endpoint detail"); }
    }
}
