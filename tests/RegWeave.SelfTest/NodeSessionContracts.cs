using System.Runtime.CompilerServices;
using System.Reactive.Linq;
using System.Reactive.Threading.Tasks;
using RegWeave.Core;
using RegWeave.Runtime;

internal static class NodeSessionContracts
{
    public static void MeasureNativeScale()
    {
        foreach (int count in new[] { 100, 1000, 10000 })
        {
            var provider = new Provider();
            var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingRequests = count + 1, MaximumSubscriptionItems = count });
            session.StartAsync().GetAwaiter().GetResult(); session.WaitForReadyAsync().GetAwaiter().GetResult();
            var streams = new List<IAsyncEnumerator<SignalSample<int>>>(count);
            long allocated = GC.GetTotalAllocatedBytes(true);
            var watch = System.Diagnostics.Stopwatch.StartNew();
            for (int i = 0; i < count; i++)
            {
                var stream = session.ObserveAsync<int>("N" + i).GetAsyncEnumerator();
                if (!stream.MoveNextAsync().AsTask().GetAwaiter().GetResult()) throw new Exception("No initial sample.");
                streams.Add(stream);
            }
            var read = session.ReadAsync<int>(new[] { "Read" }).GetAwaiter().GetResult();
            watch.Stop();
            Console.WriteLine(System.Text.Json.JsonSerializer.Serialize(new { Signals = count,
                ConfiguredRequestBudget = count + 1, SetupMilliseconds = watch.Elapsed.TotalMilliseconds,
                ManagedAllocatedBytes = GC.GetTotalAllocatedBytes(true) - allocated, Outstanding = session.OutstandingCount,
                ReadSucceeded = read[0].IsGood, Scope = "Host-only enumeration/admission baseline; no hardware, UI or observers." }));
            foreach (var stream in streams) stream.DisposeAsync().AsTask().GetAwaiter().GetResult();
            session.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
    }
    private static TaskCompletionSource Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static void Check(bool condition, string message) { if (!condition) throw new Exception(message); }
    private static async Task Throws<T>(Func<Task> action) where T : Exception
    {
        try { await action(); } catch (T) { return; }
        throw new Exception($"Expected {typeof(T).Name}.");
    }
    private static async Task Wait(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!condition()) await Task.Delay(1, deadline.Token);
    }

    private sealed class Provider : INodeTransport<string>
    {
        public NodeCapabilities Capabilities { get; set; } = NodeCapabilities.Read | NodeCapabilities.Write | NodeCapabilities.Subscribe;
        public int MaxBatchSize => 4;
        public int MaxConcurrentRequests => 2;
        public int Opens, Reads, Writes, Disposals, SubscriptionCleanups, Active;
        public TaskCompletionSource? OpenGate, ReadGate, WriteGate, SubscriptionCleanupGate;
        public readonly TaskCompletionSource OpenEntered = Gate(), ReadEntered = Gate(), WriteEntered = Gate(), SubscriptionEntered = Gate();
        public bool ThrowWrite, ShortRead, ShortWrite, InvalidWrite, CancelWrite, FailDisposeOnce, CancelDisposeOnce, FailOpen, FailCancellationCallback;
        private CancellationTokenRegistration _cancellationRegistration;
        public object?[]? LastValues;
        public string[]? LastNodes;
        public NodeWriteResult[]? PerNodeResults;
        public async ValueTask OpenAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Opens); OpenEntered.TrySetResult();
            if (OpenGate is not null) await OpenGate.Task;
            if (FailOpen) throw new IOException("Injected open failure.");
            if (FailCancellationCallback) _cancellationRegistration = cancellationToken.Register(() => throw new InvalidOperationException("Injected callback failure."));
        }
        public async ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<string> nodes, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Reads); Interlocked.Increment(ref Active); ReadEntered.TrySetResult();
            try
            {
                if (ReadGate is not null) await ReadGate.Task;
                var results = new SignalSample<T>[ShortRead ? 0 : nodes.Length];
                for (int i = 0; i < results.Length; i++)
                    results[i] = i == 1 ? SignalSample<T>.Unavailable(SignalQuality.InvalidData).WithSourceMetadata(null, nativeStatusCode: 0xBAD)
                        : SignalSample<T>.FromReadBack((T)(object)(i + 10), DateTimeOffset.UtcNow, TimeSpan.Zero, i + 1);
                return results;
            }
            finally { Interlocked.Decrement(ref Active); }
        }
        public async ValueTask<NodeWriteResult[]> WriteAsync<T>(ReadOnlyMemory<string> nodes, ReadOnlyMemory<T> values, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Writes); Interlocked.Increment(ref Active); WriteEntered.TrySetResult();
            try
            {
                if (WriteGate is not null) await WriteGate.Task;
                if (CancelWrite) await Task.Delay(Timeout.Infinite, cancellationToken);
                if (ThrowWrite) { LastValues = values.ToArray().Select(value => (object?)value).ToArray(); throw new IOException("Sensitive endpoint/password must not appear in result text."); }
                LastNodes = nodes.ToArray(); LastValues = values.ToArray().Select(value => (object?)value).ToArray();
                if (PerNodeResults is not null) return PerNodeResults.ToArray();
                var results = new NodeWriteResult[ShortWrite ? 0 : nodes.Length];
                Array.Fill(results, InvalidWrite ? default : new NodeWriteResult(OutputTransferOutcome.TransportSucceeded, IoResult.Ok(1)));
                return results;
            }
            finally { Interlocked.Decrement(ref Active); }
        }
        public async IAsyncEnumerable<SignalSample<T>> ObserveAsync<T>(string node, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Active); SubscriptionEntered.TrySetResult();
            try
            {
                yield return SignalSample<T>.FromReadBack((T)(object)3, DateTimeOffset.UtcNow, TimeSpan.Zero, 1);
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }
            finally
            {
                if (SubscriptionCleanupGate is not null) await SubscriptionCleanupGate.Task;
                Interlocked.Increment(ref SubscriptionCleanups); Interlocked.Decrement(ref Active);
            }
        }
        public ValueTask DisposeAsync()
        {
            Check(Active == 0, "Session disposed while native operations/subscriptions were active.");
            Interlocked.Increment(ref Disposals);
            if (FailDisposeOnce) { FailDisposeOnce = false; throw new IOException("Injected cleanup failure."); }
            if (CancelDisposeOnce) { CancelDisposeOnce = false; throw new OperationCanceledException("Injected cleanup cancellation."); }
            _cancellationRegistration.Dispose();
            return ValueTask.CompletedTask;
        }
    }

    public static void BatchAndOwnership() => BatchAndOwnershipAsync().GetAwaiter().GetResult();
    private static async Task BatchAndOwnershipAsync()
    {
        var provider = new Provider();
        await using var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumBatchSize = 20, MaximumConcurrentRequests = 10 });
        Check(session.MaximumBatchSize == 4 && session.MaximumConcurrentRequests == 2, "Provider limits were ignored.");
        await Task.WhenAll(session.StartAsync(), session.StartAsync());
        await session.WaitForReadyAsync();
        Check(provider.Opens == 1, "Concurrent start opened duplicate native sessions.");
        var read = await session.ReadAsync<int>(new[] { "A", "B", "C" });
        Check(provider.Reads == 1 && read.Count == 3 && read[0].Value == 10 && !read[1].HasValue && read[1].NativeStatusCode == 0xBAD && read[2].Value == 12,
            "Batch lost order, per-node quality, or was split into per-node tasks.");
        var write = session.SubmitWrite<int>(new[] { "A", "B" }, new[] { 1, 2 });
        var result = await write.Completion;
        Check(result.All(item => item.Outcome == OutputTransferOutcome.TransportSucceeded) && provider.Writes == 1
            && write.EndpointInstanceId == session.EndpointInstanceId && write.DispatchStarted, "Batch write failed.");
        var receiptStream = write.Completion.ToObservable();
        await Task.WhenAll(receiptStream.ToTask(), receiptStream.ToTask());
        Check(provider.Writes == 1, "Observing a completed receipt replayed its physical write.");
        await Throws<ArgumentException>(() => session.ReadAsync<int>(new[] { "A", "A" }));
        await Throws<ArgumentOutOfRangeException>(() => session.ReadAsync<int>(new[] { "A", "B", "C", "D", "E" }));
        await Throws<ArgumentException>(() => { session.SubmitWrite<byte[]>(new[] { "A" }, new[] { new byte[2] }); return Task.CompletedTask; });
        Check(session.OutstandingCount == 0, "Validation failures leaked admission.");
        provider.WriteGate = Gate();
        byte[] original = { 4, 5 };
        string[] nodes = { "Binary" };
        var receipt = session.SubmitWrite<byte[]>(nodes, new[] { original }, value => value.ToArray());
        await Wait(() => receipt.DispatchStarted);
        nodes[0] = "Changed"; original[0] = 99;
        await Throws<InvalidOperationException>(() => { session.SubmitWrite<int>(new[] { "Binary" }, new[] { 1 }); return Task.CompletedTask; });
        provider.WriteGate.SetResult(); await receipt.Completion;
        Check(provider.LastNodes![0] == "Binary" && ((byte[])provider.LastValues![0]!)[0] == 4, "Caller mutation affected submitted data.");
        Check(session.OutstandingCount == 0, "Completed write retained admission.");
    }

    public static void BoundedAdmissionAndCancellation() => BoundedAdmissionAndCancellationAsync().GetAwaiter().GetResult();
    private static async Task BoundedAdmissionAndCancellationAsync()
    {
        var provider = new Provider { WriteGate = Gate() };
        await using var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingRequests = 2 });
        await session.StartAsync();
        await session.WaitForReadyAsync();
        var active = session.SubmitWrite<int>(new[] { "A" }, new[] { 1 });
        await provider.WriteEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var cancel = new CancellationTokenSource();
        var queued = session.SubmitWrite<int>(new[] { "B" }, new[] { 2 }, cancellationToken: cancel.Token);
        await Throws<InvalidOperationException>(() => session.ReadAsync<int>(new[] { "C" }));
        cancel.Cancel();
        var canceled = await queued.Completion;
        Check(!queued.DispatchStarted && canceled[0].Outcome == OutputTransferOutcome.NotAttempted && provider.Writes == 1, "Canceled queued write reached native dispatch.");
        using var waitCanceled = new CancellationTokenSource(); waitCanceled.Cancel();
        await Throws<OperationCanceledException>(() => active.Completion.WaitAsync(waitCanceled.Token));
        Check(session.OutstandingCount == 1 && !active.Completion.IsCompleted, "Canceled caller wait revoked native ownership.");
        provider.WriteGate.SetResult();
        Check((await active.Completion)[0].Outcome == OutputTransferOutcome.TransportSucceeded, "Late final outcome was lost.");
        Check(provider.Writes == 1, "Write was automatically replayed.");
    }

    public static void OutcomesAndProtocolValidation() => OutcomesAndProtocolValidationAsync().GetAwaiter().GetResult();
    private static async Task OutcomesAndProtocolValidationAsync()
    {
        var provider = new Provider();
        await using var session = new NodeSession<string>(provider);
        await session.StartAsync();
        await session.WaitForReadyAsync();
        provider.PerNodeResults = new[]
        {
            new NodeWriteResult(OutputTransferOutcome.TransportSucceeded, IoResult.Ok(1)),
            new NodeWriteResult(OutputTransferOutcome.FailedBeforeWrite, new IoResult(IoStatus.AccessDenied)),
            new NodeWriteResult(OutputTransferOutcome.DeliveryUncertain, IoResult.Timeout())
        };
        var mixed = await session.SubmitWrite<int>(new[] { "A", "B", "C" }, new[] { 1, 2, 3 }).Completion;
        Check(mixed[0].Outcome == OutputTransferOutcome.TransportSucceeded && mixed[1].Outcome == OutputTransferOutcome.FailedBeforeWrite
            && mixed[2].Outcome == OutputTransferOutcome.DeliveryUncertain, "Partial batch outcomes were flattened.");
        provider.PerNodeResults = null; provider.ShortWrite = true;
        var shortResult = await session.SubmitWrite<int>(new[] { "A" }, new[] { 1 }).Completion;
        Check(shortResult[0].Outcome == OutputTransferOutcome.DeliveryUncertain && shortResult[0].Result.Status == IoStatus.ProtocolError, "Short response claimed a known effect.");
        provider.ShortWrite = false; provider.InvalidWrite = true;
        Check((await session.SubmitWrite<int>(new[] { "A" }, new[] { 1 }).Completion)[0].Outcome == OutputTransferOutcome.DeliveryUncertain, "Inconsistent success accepted.");
        provider.InvalidWrite = false; provider.ThrowWrite = true;
        int dispatchesBeforeLostReply = provider.Writes;
        var failed = await session.SubmitWrite<int>(new[] { "A" }, new[] { 1 }).Completion;
        Check(provider.Writes == dispatchesBeforeLostReply + 1 && Equals(provider.LastValues![0], 1), "Lost reply replayed or skipped the applied command.");
        Check(failed[0].Outcome == OutputTransferOutcome.DeliveryUncertain && !failed[0].Result.Message!.Contains("password"), "Dispatch exception claimed non-delivery or leaked raw exception text.");
        provider.ShortRead = true;
        await Throws<InvalidDataException>(() => session.ReadAsync<int>(new[] { "A" }));
        Check(session.OutstandingCount == 0, "Failed response leaked admission.");
    }

    public static void NativeGuardedDispatch() => NativeGuardedDispatchAsync().GetAwaiter().GetResult();
    private static async Task NativeGuardedDispatchAsync()
    {
        foreach (bool outage in new[] { true, false })
        {
            var clock = new DecisionClock();
            var ready = new TaskCompletionSource<Action<SignalSample<int>>>(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var input = SubscriptionSignal<int>.FromCallback("Source", async (publish, token) =>
            {
                ready.SetResult(publish);
                await Task.Delay(Timeout.Infinite, token);
            }, TimeSpan.FromMinutes(1), clock);
            input.Start();
            var publish = await ready.Task.WaitAsync(TimeSpan.FromSeconds(5));
            SignalSample<int> Sample(int value) => SignalSample<int>.FromReadBack(value, DateTimeOffset.UtcNow, TimeSpan.Zero, 1);
            publish(Sample(7));
            var provider = new Provider { WriteGate = Gate() };
            await using var session = new NodeSession<string>(provider);
            var output = session.Output<int>("Command", "CommandNode");
            await session.StartAsync();
            await session.WaitForReadyAsync();
            var image = new TaskInputImage(clock);
            var captured = image.Bind(input.Map(value => value * 2));
            var blocker = session.SubmitWrite<int>(new[] { "Blocker" }, new[] { 1 });
            await provider.WriteEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Task<SignalWriteResult> delivery;
            try
            {
                image.CaptureFor(output);
                image.StageDecision(output, captured.Sample.Value, TimeSpan.FromSeconds(1), TimeSpan.Zero);
                delivery = output.CommitAsync();
                await Wait(() => session.OutstandingCount == 2);
                if (outage) publish(SignalSample<int>.Unavailable(SignalQuality.Disconnected));
                else clock.Advance(2000);
                publish(Sample(9));
                image.CaptureFor(output);
            }
            finally { provider.WriteGate.TrySetResult(); }
            await blocker.Completion;
            var rejected = await delivery;
            Check(rejected.Outcome == OutputTransferOutcome.NotAttempted && provider.Writes == 1,
                "Native decision crossed an outage or expired while queued.");
            image.StageDecision(output, captured.Sample.Value, TimeSpan.FromSeconds(1), TimeSpan.Zero);
            var final = await output.CommitAsync();
            Check(final.Outcome == OutputTransferOutcome.TransportSucceeded && provider.Writes == 2
                && (int)provider.LastValues![0]! == 18, "Fresh native decision failed after rejected dispatch.");
        }
    }

    private sealed class DecisionClock : TimeProvider
    {
        private long _ticks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => Interlocked.Read(ref _ticks);
        public void Advance(int milliseconds) => Interlocked.Add(ref _ticks, TimeSpan.FromMilliseconds(milliseconds).Ticks);
    }

    public static void BoundOutputsAndSnapshots() => BoundOutputsAndSnapshotsAsync().GetAwaiter().GetResult();
    private static async Task BoundOutputsAndSnapshotsAsync()
    {
        var provider = new Provider();
        await using var session = new NodeSession<string>(provider);
        IOutputSignal<int> command = session.Output<int>("Machine.Setpoint", "SetpointNode");
        Check(ReferenceEquals(command, session.Output<int>("Machine.Setpoint", "SetpointNode")), "Repeated binding created another owner.");
        await Throws<InvalidOperationException>(() => { session.Output<int>("Alias", "SetpointNode"); return Task.CompletedTask; });
        await Throws<InvalidOperationException>(() => { session.Output<float>("Machine.Setpoint", "OtherNode"); return Task.CompletedTask; });
        await Throws<ArgumentException>(() => { session.Output<byte[]>("MissingSnapshot", "Bytes"); return Task.CompletedTask; });
        Func<byte[], byte[]> clone = value => value[0] == 255 ? throw new FormatException("Invalid payload.") : (byte[])value.Clone();
        var payload = session.Output("Machine.Payload", "PayloadNode", clone);
        Check(!command.TryReadDesired(out _), "Unstaged output invented desired intent.");
        await Throws<InvalidOperationException>(() => { command.Stage(1); return Task.CompletedTask; });
        await session.StartAsync();
        await session.WaitForReadyAsync();
        await Throws<InvalidOperationException>(() => { session.Output<int>("Late", "LateNode"); return Task.CompletedTask; });
        var staged = command.Stage(42);
        var final = await command.CommitAsync();
        Check(final.Outcome == OutputTransferOutcome.TransportSucceeded && final.Revision == staged.Revision
            && final.SignalId == "Machine.Setpoint" && final.EndpointInstanceId == session.EndpointInstanceId && final.CompletedAt.HasValue,
            "Common native receipt lost delivery or identity.");
        Check(command.TryReadDesired(out var desired) && desired.Value == 42 && !desired.HasPending
            && desired.State == OutputDeliveryState.Transferred, "Confirmed native intent remained pending.");
        await Throws<InvalidOperationException>(() => command.CommitAsync());
        await Throws<InvalidOperationException>(() => session.SubmitWrite<int>(new[] { "SetpointNode" }, new[] { 99 }).Completion);
        Check(provider.Writes == 1 && session.OutstandingCount == 0, "Raw writes bypassed bound ownership or leaked admission.");
        var caller = new byte[] { 1, 2 };
        payload.Stage(caller); caller[0] = 99;
        payload.TryReadDesired(out var first); first.Value[0] = 88;
        payload.TryReadDesired(out var second);
        Check(second.Value[0] == 1, "A caller changed retained native intent.");
        await Throws<FormatException>(() => { payload.Stage(new byte[] { 255 }); return Task.CompletedTask; });
        payload.TryReadDesired(out var unchanged);
        Check(unchanged.Revision == second.Revision && unchanged.Value[0] == 1, "Failed staging mutated the previous intent.");
        await payload.CommitAsync();
        Check(((byte[])provider.LastValues![0]!)[0] == 1, "Committed payload shared caller or reader storage.");
    }

    public static void BoundOutputRetainsInFlightIntent() => BoundOutputRetainsInFlightIntentAsync().GetAwaiter().GetResult();
    private static async Task BoundOutputRetainsInFlightIntentAsync()
    {
        var provider = new Provider { WriteGate = Gate() };
        await using var session = new NodeSession<string>(provider);
        var output = session.Output<int>("Machine.Command", "CommandNode");
        await session.StartAsync();
        await session.WaitForReadyAsync();
        output.Stage(1);
        var first = output.CommitAsync();
        await provider.WriteEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var canceled = new CancellationTokenSource(); canceled.Cancel();
        await Throws<OperationCanceledException>(() => first.WaitAsync(canceled.Token));
        var next = output.Stage(2);
        await Throws<InvalidOperationException>(() => output.CommitAsync());
        Check(!first.IsCompleted && session.OutstandingCount == 1, "Caller wait cancellation released an active write.");
        provider.WriteGate.SetResult();
        var final = await first;
        output.TryReadDesired(out var pending);
        Check(final.Revision == 1 && pending.Revision == next.Revision && pending.Value == 2 && pending.HasPending
            && pending.State == OutputDeliveryState.Pending && pending.TransferredRevision == 1, "Old completion overwrote newer staged intent.");
        await output.CommitAsync();
        provider.ThrowWrite = true;
        output.Stage(3);
        var uncertain = await output.CommitAsync();
        Check(uncertain.Outcome == OutputTransferOutcome.DeliveryUncertain && !uncertain.Result.Message!.Contains("password"),
            "Uncertain native write was reported as undelivered or leaked provider details.");
        await Throws<InvalidOperationException>(() => output.CommitAsync());
        provider.ThrowWrite = false;
        output.Stage(3);
        Check((await output.CommitAsync()).Outcome == OutputTransferOutcome.TransportSucceeded && provider.Writes == 4,
            "Explicitly restaged native command failed or replayed.");
    }

    public static void BoundOutputAdmissionAndShutdown() => BoundOutputAdmissionAndShutdownAsync().GetAwaiter().GetResult();
    private static async Task BoundOutputAdmissionAndShutdownAsync()
    {
        var provider = new Provider { WriteGate = Gate() };
        await using var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingRequests = 1 });
        var output = session.Output<int>("Command", "CommandNode");
        await session.StartAsync();
        await session.WaitForReadyAsync();
        var blocker = session.SubmitWrite<int>(new[] { "BlockerNode" }, new[] { 7 });
        await provider.WriteEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        output.Stage(42);
        var rejected = await output.CommitAsync();
        Check(rejected.Outcome == OutputTransferOutcome.NotAttempted && rejected.Result.Status == IoStatus.Busy
            && provider.Writes == 1, "Bound output bypassed admission limits or lost the Busy result.");
        output.TryReadDesired(out var desired);
        Check(desired.State == OutputDeliveryState.AwaitingRestage, "Rejected native revision remained eligible for replay.");
        provider.WriteGate.SetResult(); await blocker.Completion;
        using var canceled = new CancellationTokenSource(); canceled.Cancel();
        output.Stage(43);
        var canceledWrite = await output.CommitAsync(canceled.Token);
        Check(canceledWrite.Outcome == OutputTransferOutcome.NotAttempted && canceledWrite.Result.Status == IoStatus.Cancelled,
            "Canceled admission wrote or lost its definite result.");
        provider.WriteGate = Gate();
        output.Stage(44);
        var late = output.CommitAsync();
        await Wait(() => provider.Writes == 2);
        var shutdown = session.StopAsync();
        try
        {
            Check(!shutdown.IsCompleted && !late.IsCompleted, "Session freed a retained bound write.");
            await Throws<ObjectDisposedException>(() => { output.Stage(45); return Task.CompletedTask; });
        }
        finally { provider.WriteGate.SetResult(); }
        var confirmed = await late;
        await shutdown;
        Check(confirmed.Outcome == OutputTransferOutcome.TransportSucceeded && provider.Writes == 2 && provider.Disposals == 1,
            "Shutdown lost an actual late write result or repeated the command.");
    }

    public static void LateReadDisqualified() => LateReadDisqualifiedAsync().GetAwaiter().GetResult();
    private static async Task LateReadDisqualifiedAsync()
    {
        var provider = new Provider { ReadGate = Gate() };
        await using var session = new NodeSession<string>(provider);
        await session.StartAsync();
        await session.WaitForReadyAsync();
        var read = session.ReadAsync<int>(new[] { "MeasuredValue" });
        await provider.ReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var shutdown = session.StopAsync();
        try { Check(!shutdown.IsCompleted && provider.Disposals == 0, "Shutdown released a pending native read."); }
        finally { provider.ReadGate.TrySetResult(); }
        var result = await read;
        Check(result[0].HasValue && result[0].Value == 10 && result[0].Version == 1
            && result[0].Quality == SignalQuality.Disconnected,
            "A late native read lost its historical value or remained qualified after stop.");
        await shutdown.WaitAsync(TimeSpan.FromSeconds(5));
    }

    public static void SessionShutdownAndSubscriptions() => SessionShutdownAndSubscriptionsAsync().GetAwaiter().GetResult();
    private static async Task SessionShutdownAndSubscriptionsAsync()
    {
        var provider = new Provider { WriteGate = Gate(), SubscriptionCleanupGate = Gate() };
        var session = new NodeSession<string>(provider);
        var signal = session.Input<int>("Position", "PositionNode", TimeSpan.FromSeconds(10));
        await session.StartAsync();
        await session.WaitForReadyAsync();
        await Wait(() => signal.TryRead(out var sample) && sample.IsGood);
        var write = session.SubmitWrite<int>(new[] { "Command" }, new[] { 8 });
        await provider.WriteEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var canceled = new CancellationTokenSource(); canceled.Cancel();
        await Throws<OperationCanceledException>(() => session.StopAsync(canceled.Token));
        Check(provider.Disposals == 0 && session.OutstandingCount == 2, "Session freed active native resources.");
        await Throws<ObjectDisposedException>(() => session.ReadAsync<int>(new[] { "X" }));
        var shutdown = session.DisposeAsync().AsTask();
        provider.WriteGate.SetResult(); await write.Completion;
        Check(!shutdown.IsCompleted && provider.Disposals == 0, "Session ignored active subscription cleanup.");
        provider.SubscriptionCleanupGate.SetResult();
        await shutdown.WaitAsync(TimeSpan.FromSeconds(5));
        Check(session.State == ConnectionState.Disposed, "Endpoint did not own input cleanup.");
        Check(provider.Disposals == 1 && provider.SubscriptionCleanups == 1 && session.OutstandingCount == 0, "Shared session cleanup did not join all owners.");
        Check(signal.EndpointInstanceId == session.EndpointInstanceId && signal.GetValueOrNull() is null, "Stopped session left healthy observations.");
        await session.DisposeAsync();
        Check(provider.Disposals == 1, "Repeated disposal closed a native session twice.");
    }

    public static void StartupCleanupAndUncertainCancellation() => StartupCleanupAndUncertainCancellationAsync().GetAwaiter().GetResult();
    private static async Task StartupCleanupAndUncertainCancellationAsync()
    {
        var openingProvider = new Provider { OpenGate = Gate() };
        var openingSession = new NodeSession<string>(openingProvider);
        await openingSession.StartAsync();
        var opening = openingSession.WaitForReadyAsync();
        await openingProvider.OpenEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var shutdown = openingSession.StopAsync();
        Check(openingProvider.Disposals == 0 && !shutdown.IsCompleted, "Stop disposed a pending OpenAsync.");
        openingProvider.OpenGate.SetResult();
        await Throws<OperationCanceledException>(() => opening);
        await shutdown;
        Check(openingProvider.Disposals == 1, "Canceled startup did not release the native session.");
        var failedProvider = new Provider { FailOpen = true, FailDisposeOnce = true };
        var failedSession = new NodeSession<string>(failedProvider);
        await failedSession.StartAsync();
        await Throws<IOException>(() => failedSession.WaitForReadyAsync());
        await Throws<IOException>(() => failedSession.DisposeAsync().AsTask());
        await failedSession.DisposeAsync();
        Check(failedProvider.Disposals == 2, "Failed provider disposal was not retryable.");
        var canceledCleanupProvider = new Provider { CancelDisposeOnce = true };
        var canceledCleanupSession = new NodeSession<string>(canceledCleanupProvider);
        await canceledCleanupSession.StartAsync();
        await canceledCleanupSession.WaitForReadyAsync();
        await Throws<OperationCanceledException>(() => canceledCleanupSession.StopAsync());
        await canceledCleanupSession.DisposeAsync();
        Check(canceledCleanupProvider.Disposals == 2, "Canceled provider disposal was not retryable.");
        var provider = new Provider { CancelWrite = true };
        var session = new NodeSession<string>(provider);
        await session.StartAsync();
        await session.WaitForReadyAsync();
        var receipt = session.SubmitWrite<int>(new[] { "Trigger" }, new[] { 1 });
        await provider.WriteEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await session.StopAsync();
        Check((await receipt.Completion)[0].Outcome == OutputTransferOutcome.DeliveryUncertain && provider.Writes == 1,
            "Cancellation after dispatch incorrectly proved non-delivery.");
        var callbackProvider = new Provider { FailCancellationCallback = true };
        var callbackSession = new NodeSession<string>(callbackProvider);
        await callbackSession.StartAsync();
        await callbackSession.WaitForReadyAsync();
        await Throws<AggregateException>(() => callbackSession.StopAsync());
        Check(callbackProvider.Disposals == 1, "Cancellation callback failure bypassed session disposal.");
        await Throws<AggregateException>(() => callbackSession.DisposeAsync().AsTask());
        Check(callbackProvider.Disposals == 1, "Previously successful disposal was repeated after callback failure.");
    }

    public static void ConcurrentRequestsAndCapabilities() => ConcurrentRequestsAndCapabilitiesAsync().GetAwaiter().GetResult();
    private static async Task ConcurrentRequestsAndCapabilitiesAsync()
    {
        var provider = new Provider { ReadGate = Gate() };
        await using var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingRequests = 3, MaximumConcurrentRequests = 2 });
        await session.StartAsync();
        await session.WaitForReadyAsync();
        var first = session.ReadAsync<int>(new[] { "A" });
        var second = session.ReadAsync<int>(new[] { "B" });
        await Wait(() => Volatile.Read(ref provider.Reads) == 2);
        using var cancellation = new CancellationTokenSource();
        var third = session.ReadAsync<int>(new[] { "C" }, cancellation.Token);
        Check(provider.Active == 2 && session.OutstandingCount == 3, "Native concurrency limit was not enforced.");
        cancellation.Cancel(); await Throws<OperationCanceledException>(() => third);
        Check(provider.Reads == 2, "Queued canceled read was dispatched.");
        provider.ReadGate.SetResult(); await Task.WhenAll(first, second);
        await Throws<FormatException>(() =>
        {
            session.SubmitWrite<byte[]>(new[] { "A" }, new[] { new byte[1] }, _ => throw new FormatException());
            return Task.CompletedTask;
        });
        Check(session.OutstandingCount == 0, "Snapshot failure retained a session owner.");
        var readOnlyProvider = new Provider { Capabilities = NodeCapabilities.Read };
        await using var readOnly = new NodeSession<string>(readOnlyProvider);
        await readOnly.StartAsync();
        await readOnly.WaitForReadyAsync();
        await Throws<NotSupportedException>(() => { readOnly.SubmitWrite<int>(new[] { "A" }, new[] { 1 }); return Task.CompletedTask; });
        await Throws<NotSupportedException>(() => { readOnly.Input<int>("A", "A", TimeSpan.FromSeconds(1)); return Task.CompletedTask; });
        Check(readOnly.OutstandingCount == 0 && readOnlyProvider.Writes == 0, "Unsupported service reached native dispatch.");
    }
}
