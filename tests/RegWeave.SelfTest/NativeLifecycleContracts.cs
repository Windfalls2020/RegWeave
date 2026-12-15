using System.Runtime.CompilerServices;
using RegWeave.Core;
using RegWeave.Runtime;

internal static class NativeLifecycleContracts
{
    private static TaskCompletionSource Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static void Check(bool value, string message) { if (!value) throw new Exception(message); }
    private static async Task Wait(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition()) await Task.Delay(1, deadline.Token);
    }
    private static async Task Reject<T>(Func<Task> operation) where T : Exception
    {
        try { await operation(); } catch (T) { return; }
        throw new Exception("Expected " + typeof(T).Name);
    }

    private sealed class Provider : INodeTransport<string>, INodeConnectionSource
    {
        public NodeCapabilities Capabilities => NodeCapabilities.Read | NodeCapabilities.Write | NodeCapabilities.Subscribe;
        public int MaxBatchSize => 16;
        public int MaxConcurrentRequests => 1;
        public event Action<ConnectionState>? ConnectionStateChanged;
        public Action<ConnectionState>? RetainedCallback => ConnectionStateChanged;
        public int Opens, Active, Streams, StreamCleanups, Reads, Writes, Disposals;
        public TaskCompletionSource? OpenGate, ReadGate, WriteGate, CleanupGate;
        public bool FailOpen, FailStreamCleanup, PublishLate, UncertainWrite;
        public void Report(ConnectionState state) => ConnectionStateChanged?.Invoke(state);
        public async ValueTask OpenAsync(CancellationToken token)
        {
            Interlocked.Increment(ref Opens);
            if (OpenGate != null) await OpenGate.Task;
            if (FailOpen) throw new IOException("Opening failed.");
            Report(ConnectionState.Online);
        }
        public async ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<string> nodes, CancellationToken token)
        {
            Interlocked.Increment(ref Reads); Interlocked.Increment(ref Active);
            try
            {
                if (ReadGate != null) await ReadGate.Task;
                return nodes.ToArray().Select(_ => SignalSample<T>.FromReadBack((T)(object)7, DateTimeOffset.UtcNow, TimeSpan.Zero, 1)).ToArray();
            }
            finally { Interlocked.Decrement(ref Active); }
        }
        public async ValueTask<NodeWriteResult[]> WriteAsync<T>(ReadOnlyMemory<string> nodes, ReadOnlyMemory<T> values, CancellationToken token)
        {
            Interlocked.Increment(ref Writes); Interlocked.Increment(ref Active);
            try
            {
                if (WriteGate != null) await WriteGate.Task;
                return nodes.ToArray().Select(_ => UncertainWrite
                    ? new NodeWriteResult(OutputTransferOutcome.DeliveryUncertain, IoResult.Timeout())
                    : new NodeWriteResult(OutputTransferOutcome.TransportSucceeded, IoResult.Ok(1))).ToArray();
            }
            finally { Interlocked.Decrement(ref Active); }
        }
        public async IAsyncEnumerable<SignalSample<T>> ObserveAsync<T>(string node, [EnumeratorCancellation] CancellationToken token)
        {
            Interlocked.Increment(ref Streams); Interlocked.Increment(ref Active);
            try
            {
                yield return SignalSample<T>.FromReadBack((T)(object)7, DateTimeOffset.UtcNow, TimeSpan.Zero, 1);
                bool canceled = false;
                try { await Task.Delay(Timeout.Infinite, token); }
                catch (OperationCanceledException) when (token.IsCancellationRequested) { canceled = true; }
                if (canceled && PublishLate)
                    yield return SignalSample<T>.FromReadBack((T)(object)99, DateTimeOffset.UtcNow, TimeSpan.Zero, 2);
            }
            finally
            {
                if (CleanupGate != null) await CleanupGate.Task;
                Interlocked.Increment(ref StreamCleanups); Interlocked.Decrement(ref Active);
                if (FailStreamCleanup) throw new IOException("Stream cleanup failed.");
            }
        }
        public ValueTask DisposeAsync()
        {
            Check(Volatile.Read(ref Active) == 0, "Provider disposed under live requests/streams.");
            Interlocked.Increment(ref Disposals);
            return ValueTask.CompletedTask;
        }
    }

    public static void OwnedInputsAndIndependentAdmission() => OwnedInputsAndIndependentAdmissionAsync().GetAwaiter().GetResult();
    private static async Task OwnedInputsAndIndependentAdmissionAsync()
    {
        var provider = new Provider();
        var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingRequests = 1, MaximumSubscriptionItems = 1000 });
        var signals = Enumerable.Range(0, 1000).Select(i => session.Input<int>("Input" + i, "N" + i, TimeSpan.FromMinutes(1))).ToArray();
        Check(ReferenceEquals(signals[0], session.Input<int>("Alias", "N0", TimeSpan.FromMinutes(1))), "Compatible alias duplicated acquisition.");
        Check(provider.Opens == 0 && provider.Streams == 0, "Composition acquired hardware.");
        await Reject<InvalidOperationException>(() => { session.Input<float>("WrongType", "N0", TimeSpan.FromMinutes(1)); return Task.CompletedTask; });
        await Reject<InvalidOperationException>(() => { session.Input<int>("WrongAge", "N0", TimeSpan.FromSeconds(1)); return Task.CompletedTask; });
        await Reject<InvalidOperationException>(() => { session.Input<int>("Overflow", "Extra", TimeSpan.FromSeconds(1)); return Task.CompletedTask; });
        await session.StartAsync(); await session.WaitForReadyAsync();
        await Wait(() => session.ActiveSubscriptionCount == 1000 && signals.All(s => s.GetValueOrNull() == 7));
        Check(session.OutstandingRequestCount == 0 && session.OutstandingCount == 1000 && provider.Streams == 1000, "Subscription/request budgets were combined.");
        Check((await session.ReadAsync<int>(new[] { "Read" }))[0].Value == 7, "Subscriptions starved native reads.");
        Check((await session.SubmitWrite<int>(new[] { "Write" }, new[] { 1 }).Completion)[0].Outcome == OutputTransferOutcome.TransportSucceeded,
            "Subscriptions starved native writes.");
        await using (var excess = session.ObserveAsync<int>("Excess").GetAsyncEnumerator())
            await Reject<InvalidOperationException>(() => excess.MoveNextAsync().AsTask());
        await Reject<InvalidOperationException>(() => { session.Input<int>("Late", "N0", TimeSpan.FromMinutes(1)); return Task.CompletedTask; });
        await session.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
        Check(provider.Disposals == 1 && provider.StreamCleanups == 1000 && session.OutstandingCount == 0,
            "Endpoint failed to join all owned inputs.");
        Check(signals.All(s => s.GetValueOrNull() == null), "Disposed owned input retained control eligibility.");
        await session.DisposeAsync(); Check(provider.Disposals == 1, "Successful native disposal repeated.");
    }

    public static void RecoveryFencesQueuedAndStagedWrites() => RecoveryFencesQueuedAndStagedWritesAsync().GetAwaiter().GetResult();
    private static async Task RecoveryFencesQueuedAndStagedWritesAsync()
    {
        var provider = new Provider { WriteGate = Gate(), CleanupGate = Gate(), PublishLate = true };
        var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingRequests = 4 });
        var input = session.Input<int>("Ready", "ReadyNode", TimeSpan.FromMinutes(1));
        var output = session.Output<int>("Command", "CommandNode");
        await session.StartAsync(); await session.WaitForReadyAsync();
        await Wait(() => input.GetValueOrNull() == 7);
        var image = new TaskInputImage(); image.Bind(input); image.CaptureFor(output);
        image.StageDecision(output, 3, TimeSpan.FromMinutes(1), TimeSpan.Zero);
        var blocker = session.SubmitWrite<int>(new[] { "Block" }, new[] { 1 });
        await Wait(() => provider.Writes == 1);
        var queued = output.CommitAsync();
        await Wait(() => session.OutstandingRequestCount == 2);
        provider.Report(ConnectionState.Reconnecting);
        Check(session.State == ConnectionState.Reconnecting && input.GetValueOrNull() == null
            && !image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "Loss left old control decisions eligible.");
        using (var canceled = new CancellationTokenSource())
        {
            var waiting = session.WaitForReadyAsync(canceled.Token);
            Check(!waiting.IsCompleted, "Old readiness survived recovery.");
            canceled.Cancel(); await Reject<OperationCanceledException>(() => waiting);
        }
        provider.Report(ConnectionState.Online);
        await session.WaitForReadyAsync();
        Check(input.GetValueOrNull() == null && provider.Streams == 1, "Access readiness fabricated first data or overlapped old cleanup.");
        provider.UncertainWrite = true; // The fake native client lost its write reply during recovery.
        provider.WriteGate.TrySetResult();
        Check((await blocker.Completion)[0].Outcome == OutputTransferOutcome.DeliveryUncertain, "Unknown physical effect was flattened to success.");
        Check((await queued).Outcome == OutputTransferOutcome.NotAttempted && provider.Writes == 1, "Queued old-generation command reached replacement access.");
        provider.CleanupGate.TrySetResult();
        provider.UncertainWrite = false;
        await Wait(() => provider.Streams == 2 && input.GetValueOrNull() == 7);
        Check(!image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "Identical recovered value revived old capture.");
        Check(output.TryReadDesired(out var desired) && desired.State == OutputDeliveryState.AwaitingRestage,
            "Old intent was not marked for restaging.");
        image.CaptureFor(output); image.StageDecision(output, 4, TimeSpan.FromMinutes(1), TimeSpan.Zero);
        Check((await output.CommitAsync()).Outcome == OutputTransferOutcome.TransportSucceeded && provider.Writes == 2,
            "Fresh recovered decision could not dispatch exactly once.");
        var retained = provider.RetainedCallback;
        await session.StopAsync();
        retained?.Invoke(ConnectionState.Online);
        Check(provider.RetainedCallback == null && session.State == ConnectionState.Disposed && provider.Disposals == 1,
            "Late connection callback revived a stopped endpoint.");
    }

    public static void LateReadAndUndispatchedReadFencing() => LateReadAndUndispatchedReadFencingAsync().GetAwaiter().GetResult();
    private static async Task LateReadAndUndispatchedReadFencingAsync()
    {
        var provider = new Provider { ReadGate = Gate() };
        await using var session = new NodeSession<string>(provider);
        await session.StartAsync(); await session.WaitForReadyAsync();
        var first = session.ReadAsync<int>(new[] { "Old" });
        await Wait(() => provider.Reads == 1);
        var queued = session.ReadAsync<int>(new[] { "Queued" });
        provider.Report(ConnectionState.Offline); provider.Report(ConnectionState.Online);
        provider.ReadGate.TrySetResult();
        var result = (await first)[0];
        Check(result.HasValue && result.Value == 7 && result.Quality == SignalQuality.Disconnected,
            "Old response was relabelled as fresh replacement data.");
        await Reject<InvalidOperationException>(() => queued);
        Check(provider.Reads == 1 && session.OutstandingCount == 0, "Old queued read crossed its connection generation.");
    }

    public static void RecoveryDuringSnapshotDoesNotDispatch() => RecoveryDuringSnapshotDoesNotDispatchAsync().GetAwaiter().GetResult();
    private static async Task RecoveryDuringSnapshotDoesNotDispatchAsync()
    {
        var provider = new Provider();
        await using var session = new NodeSession<string>(provider);
        bool replace = false;
        var output = session.Output<int>("Command", "Command", value =>
        {
            if (replace) { provider.Report(ConnectionState.Offline); provider.Report(ConnectionState.Online); }
            return value;
        });
        await session.StartAsync(); await session.WaitForReadyAsync();
        output.Stage(1); replace = true;
        var result = await output.CommitAsync();
        Check(result.Outcome == OutputTransferOutcome.NotAttempted && provider.Writes == 0,
            "Snapshot/recovery race dispatched an old staged value.");
    }

    public static void StopDuringOpenAndRecoveryJoinsOwnedInputs() => StopDuringOpenAndRecoveryJoinsOwnedInputsAsync().GetAwaiter().GetResult();
    private static async Task StopDuringOpenAndRecoveryJoinsOwnedInputsAsync()
    {
        var provider = new Provider { OpenGate = Gate() };
        var session = new NodeSession<string>(provider);
        var input = session.Input<int>("Input", "Node", TimeSpan.FromMinutes(1));
        await session.StartAsync(); await Wait(() => provider.Opens == 1);
        var shutdown = session.StopAsync();
        Check(!shutdown.IsCompleted && provider.Disposals == 0, "Stop released blocked open ownership.");
        provider.OpenGate.TrySetResult(); await shutdown.WaitAsync(TimeSpan.FromSeconds(5));
        Check(provider.Streams == 0 && input.GetValueOrNull() == null && provider.Disposals == 1, "Stopped opening started native inputs.");
        var recovering = new Provider();
        var second = new NodeSession<string>(recovering);
        second.Input<int>("Input", "Node", TimeSpan.FromMinutes(1));
        await second.StartAsync(); await second.WaitForReadyAsync(); await Wait(() => recovering.Streams == 1);
        recovering.Report(ConnectionState.Reconnecting);
        await Wait(() => recovering.StreamCleanups == 1);
        await second.StopAsync().WaitAsync(TimeSpan.FromSeconds(5));
        Check(recovering.Disposals == 1 && second.OutstandingCount == 0, "Stop failed to join input waiting for recovery.");
    }

    public static void OwnedInputCleanupFaultIsObserved() => OwnedInputCleanupFaultIsObservedAsync().GetAwaiter().GetResult();
    private static async Task OwnedInputCleanupFaultIsObservedAsync()
    {
        var provider = new Provider { FailStreamCleanup = true };
        var session = new NodeSession<string>(provider);
        session.Input<int>("Input", "Node", TimeSpan.FromMinutes(1));
        await session.StartAsync(); await session.WaitForReadyAsync(); await Wait(() => provider.Streams == 1);
        await Reject<IOException>(() => session.StopAsync());
        Check(provider.StreamCleanups == 1 && provider.Disposals == 1 && session.State == ConnectionState.Disposed,
            "Cleanup failure bypassed final ownership join/disposal.");
        await Reject<IOException>(() => session.StopAsync());
        Check(provider.Disposals == 1, "Observed input failure repeated successful provider disposal.");
    }

    public static void FailedOpeningDisposesComposedInputs() => FailedOpeningDisposesComposedInputsAsync().GetAwaiter().GetResult();
    private static async Task FailedOpeningDisposesComposedInputsAsync()
    {
        var provider = new Provider { FailOpen = true };
        var session = new NodeSession<string>(provider);
        var input = session.Input<int>("Input", "Node", TimeSpan.FromMinutes(1));
        await session.StartAsync();
        await Reject<IOException>(() => session.WaitForReadyAsync());
        Check(provider.Streams == 0 && input.GetValueOrNull() == null, "Failed opening fabricated an acquired input.");
        await session.StopAsync();
        Check(provider.Disposals == 1 && session.OutstandingCount == 0, "Failed initial access lost cleanup ownership.");
    }
}
