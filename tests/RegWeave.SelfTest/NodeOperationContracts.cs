using RegWeave.Core;
using RegWeave.Runtime;

internal static class NodeOperationContracts
{
    private static readonly TimeSpan TestDeadline = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan ResponseTimeout = TimeSpan.FromSeconds(15);

    public static void AcceptedWorkAndBusinessCompletion() => RecipeVerificationAsync().GetAwaiter().GetResult();
    public static void OneDispatcherAndGenerationFence() => DispatchOwnershipAsync().GetAwaiter().GetResult();
    public static void DeadlineAndShutdownRetainActualExchange() => RetainedExchangeAsync().GetAwaiter().GetResult();
    public static void PayloadSnapshotsAndMalformedReplies() => PayloadOwnershipAsync().GetAwaiter().GetResult();

    public static void ThrowingCancellationCallbackIsContained() => AssertDeadlineIsolationAsync().GetAwaiter().GetResult();

    private static async Task AssertDeadlineIsolationAsync()
    {
        var clock = new ManualDeadlineClock();
        var provider = new ScriptedPeer { BlockOperation = true, ThrowOnCancellation = true };
        await using var session = new NodeSession<string>(provider, new() { TimeProvider = clock });
        await StartAsync(session);
        var receipt = session.SubmitOperation<int, int>("Calculate", 23, ResponseTimeout);
        try
        {
            await provider.OperationEntered.Task.WaitAsync(TestDeadline);
            clock.Fire();
            await provider.DeadlineObserved.Task.WaitAsync(TestDeadline);
            Check(!receipt.Completion.IsCompleted && session.OutstandingRequestCount == 1 && provider.Disposals == 0,
                "A throwing cancellation callback released the exchange.");
        }
        finally { provider.OperationRelease.TrySetResult(); }
        var result = await receipt.Completion.WaitAsync(TestDeadline);
        Check(result.Outcome == NodeOperationOutcome.Completed && result.Reply == 23 &&
            session.OutstandingRequestCount == 0 && session.OutstandingPayloadBytes == 0 && provider.Calls == 1,
            "A deadline callback failure lost the late reply, leaked ownership or replayed the exchange.");
    }

    private sealed class ManualDeadlineClock : TimeProvider
    {
        private TimerCallback? _callback;
        private object? _state;
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            _callback = callback;
            _state = state;
            return new ManualTimer();
        }
        public void Fire() => _callback!(_state);
        private sealed class ManualTimer : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;
            public void Dispose() { }
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private static async Task RecipeVerificationAsync()
    {
        var provider = new RecipeVerificationPeer();
        await using var session = new NodeSession<string>(provider);
        await StartAsync(session);

        var receipt = session.SubmitOperation<int, Ticket>("VerifyRecipe", 12, ResponseTimeout);
        var accepted = await receipt.Completion.WaitAsync(TestDeadline);
        Check(receipt.EndpointInstanceId == session.EndpointInstanceId && receipt.DispatchStarted &&
            receipt.OperationId == provider.LastOperationId && receipt.SessionGeneration > 0,
            "The operation lost its submission identity.");
        Check(accepted.Outcome == NodeOperationOutcome.Accepted && accepted.HasReply &&
            accepted.Reply.Number == 73 && !provider.VerificationComplete,
            "Acceptance of a recipe verification was treated as completed work.");

        var pending = await session.SubmitOperation<Ticket, Verification>("GetVerification", accepted.Reply, ResponseTimeout)
            .Completion.WaitAsync(TestDeadline);
        Check(pending.Outcome == NodeOperationOutcome.Completed && pending.HasReply && !pending.Reply.Finished,
            "A completed status exchange fabricated a completed verification.");
        provider.VerificationComplete = true;
        var finished = await session.SubmitOperation<Ticket, Verification>("GetVerification", accepted.Reply, ResponseTimeout)
            .Completion.WaitAsync(TestDeadline);
        Check(finished.Outcome == NodeOperationOutcome.Completed && finished.Reply is { Finished: true, Passed: true },
            "A subsequent status query did not return the application's final verification state.");

        var rejected = await session.SubmitOperation<int, Ticket>("VerifyRecipe", -1, ResponseTimeout)
            .Completion.WaitAsync(TestDeadline);
        Check(rejected.Outcome == NodeOperationOutcome.Rejected && !rejected.HasReply && rejected.Result.NativeCode == 41,
            "The peer's explicit rejection was not preserved.");
        Check(provider.Calls == 4 && session.OutstandingCount == 0 && session.OutstandingPayloadBytes == 0,
            "Operation-only transport replayed a call or retained exchange ownership.");
    }

    private static async Task DispatchOwnershipAsync()
    {
        var provider = new ScriptedPeer { BlockReads = true };
        await using var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingRequests = 2 });
        await StartAsync(session);
        var reading = session.ReadAsync<int>(["Value"]);
        try
        {
            await provider.ReadEntered.Task.WaitAsync(TestDeadline);
            using var admission = new CancellationTokenSource();
            var canceled = session.SubmitOperation<int, int>("Calculate", 2, ResponseTimeout, cancellationToken: admission.Token);
            var refused = session.SubmitOperation<int, int>("Calculate", 3, ResponseTimeout);
            Check((await refused.Completion).Result.Status == IoStatus.Busy && !refused.DispatchStarted,
                "Operations did not share the read admission count.");
            admission.Cancel();
            var canceledResult = await canceled.Completion.WaitAsync(TestDeadline);
            Check(canceledResult.Outcome == NodeOperationOutcome.NotDispatched && canceledResult.Result.Status == IoStatus.Cancelled
                && !canceled.DispatchStarted, "A canceled queued operation entered the provider.");

            var stale = session.SubmitOperation<int, int>("Calculate", 4, ResponseTimeout);
            provider.Report(ConnectionState.Reconnecting);
            provider.Report(ConnectionState.Online);
            provider.ReadRelease.TrySetResult();
            await reading.WaitAsync(TestDeadline);
            var staleResult = await stale.Completion.WaitAsync(TestDeadline);
            Check(staleResult.Outcome == NodeOperationOutcome.NotDispatched && !stale.DispatchStarted && provider.Calls == 0,
                "A queued operation crossed into a replacement connection.");

            var current = session.SubmitOperation<int, int>("Calculate", 5, ResponseTimeout);
            var completed = await current.Completion.WaitAsync(TestDeadline);
            Check(current.SessionGeneration != stale.SessionGeneration && completed.Reply == 5 && provider.Calls == 1,
                "Fresh access did not admit the operation exactly once.");
        }
        finally { provider.ReadRelease.TrySetResult(); }
    }

    private static async Task RetainedExchangeAsync()
    {
        var provider = new ScriptedPeer { BlockOperation = true };
        await using (var session = new NodeSession<string>(provider))
        {
            await StartAsync(session);
            var receipt = session.SubmitOperation<int, int>("Calculate", 23, TimeSpan.FromMilliseconds(100));
            try
            {
                await provider.OperationEntered.Task.WaitAsync(TestDeadline);
                using var abandonedWait = new CancellationTokenSource();
                abandonedWait.Cancel();
                await ExpectAsync<OperationCanceledException>(() => receipt.Completion.WaitAsync(abandonedWait.Token));
                await provider.DeadlineObserved.Task.WaitAsync(TestDeadline);
                Check(receipt.DispatchStarted && !receipt.Completion.IsCompleted && session.OutstandingRequestCount == 1 &&
                    session.OutstandingPayloadBytes > 0, "An elapsed deadline released an active physical exchange.");

                provider.Report(ConnectionState.Reconnecting);
                provider.Report(ConnectionState.Online);
                var queued = session.SubmitOperation<int, int>("Calculate", 24, ResponseTimeout);
                var shutdown = session.StopAsync();
                Check(!shutdown.IsCompleted && provider.Disposals == 0,
                    "Stop disposed the provider before its operation completed.");
                provider.OperationRelease.TrySetResult();
                var late = await receipt.Completion.WaitAsync(TestDeadline);
                Check(late.HasReply && late.Reply == 23 && late.Outcome == NodeOperationOutcome.Completed &&
                    queued.SessionGeneration != receipt.SessionGeneration,
                    "A definite late reply was lost or attached to the new generation.");
                Check((await queued.Completion.WaitAsync(TestDeadline)).Outcome == NodeOperationOutcome.NotDispatched,
                    "An operation queued during recovery dispatched after stop.");
                await shutdown.WaitAsync(TestDeadline);
                Check(provider.Calls == 1 && provider.Disposals == 1 && session.OutstandingPayloadBytes == 0,
                    "Shutdown leaked ownership or sent an extra operation.");
            }
            finally { provider.OperationRelease.TrySetResult(); }
        }

        var cooperative = new ScriptedPeer { WaitUntilCanceled = true };
        await using var second = new NodeSession<string>(cooperative);
        await StartAsync(second);
        var timeout = await second.SubmitOperation<int, int>("Calculate", 6, TimeSpan.FromMilliseconds(100))
            .Completion.WaitAsync(TestDeadline);
        Check(timeout.Outcome == NodeOperationOutcome.DeliveryUncertain && timeout.Result.Status == IoStatus.Timeout &&
            !timeout.HasReply && cooperative.Calls == 1, "A lost reply was treated as rejection or replayed.");
    }

    private static async Task PayloadOwnershipAsync()
    {
        var provider = new ScriptedPeer { BlockOperation = true, ReplySize = 257 };
        await using var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingBytes = 520 });
        await StartAsync(session);
        byte[] source = [19];
        var receipt = session.SubmitOperation<byte[], byte[]>("Analyze", source, ResponseTimeout, 256, static data => data.ToArray());
        try
        {
            source[0] = 99;
            await provider.OperationEntered.Task.WaitAsync(TestDeadline);
            int snapshots = 0;
            var busy = session.SubmitOperation<byte[], byte[]>("Analyze", source, ResponseTimeout, 256, data =>
            {
                snapshots++;
                return data.ToArray();
            });
            Check((await busy.Completion).Result.Status == IoStatus.Busy && snapshots == 0 && !busy.DispatchStarted,
                "A reply reservation bypassed the byte budget or invoked a rejected snapshot.");
        }
        finally { provider.OperationRelease.TrySetResult(); }
        var result = await receipt.Completion.WaitAsync(TestDeadline);
        Check(provider.LastRequestByte == 19 && provider.LastReplyBudget == 256 && !result.HasReply &&
            result.Outcome == NodeOperationOutcome.DeliveryUncertain && result.Result.Status == IoStatus.ProtocolError,
            "The provider received mutable caller storage or published an oversized reply.");
        Check(session.RejectedRequestCount == 1 && session.OutstandingCount == 0 && session.OutstandingPayloadBytes == 0,
            "A malformed reply leaked reservation or lost the saturation diagnostic.");

        provider.ReturnDefault = true;
        var malformed = await session.SubmitOperation<int, int>("Calculate", 8, ResponseTimeout)
            .Completion.WaitAsync(TestDeadline);
        Check(malformed.Outcome == NodeOperationOutcome.DeliveryUncertain && !malformed.HasReply,
            "The default provider result was accepted as a definite outcome.");
    }

    private static async Task StartAsync(NodeSession<string> session)
    {
        await session.StartAsync();
        await session.WaitForReadyAsync().WaitAsync(TestDeadline);
    }

    private static async Task ExpectAsync<T>(Func<Task> action) where T : Exception
    {
        try { await action().WaitAsync(TestDeadline); }
        catch (T) { return; }
        throw new InvalidOperationException($"Expected {typeof(T).Name}.");
    }

    private static TaskCompletionSource Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static void Check(bool condition, string message)
    {
        if (!condition) throw new InvalidOperationException(message);
    }

    private readonly record struct Ticket(int Number);
    private readonly record struct Verification(bool Finished, bool Passed);

    private sealed class RecipeVerificationPeer : INodeTransport<string>, INodeOperationTransport<string>
    {
        public NodeCapabilities Capabilities => NodeCapabilities.None;
        public int MaxBatchSize => 1;
        public Guid LastOperationId { get; private set; }
        public int Calls { get; private set; }
        public bool VerificationComplete { get; set; }
        public ValueTask OpenAsync(CancellationToken cancellationToken) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        public ValueTask<NodeOperationResult<TReply>> InvokeAsync<TRequest, TReply>(string operation,
            TRequest request, Guid operationId, int maximumReplyBytes, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Calls++;
            LastOperationId = operationId;
            object response = operation switch
            {
                "VerifyRecipe" when request is int number && number > 0 =>
                    new NodeOperationResult<Ticket>(NodeOperationOutcome.Accepted, IoResult.Ok(), new(73)),
                "VerifyRecipe" => new NodeOperationResult<Ticket>(NodeOperationOutcome.Rejected, IoResult.ProtocolError(41)),
                "GetVerification" when request is Ticket { Number: 73 } =>
                    new NodeOperationResult<Verification>(NodeOperationOutcome.Completed, IoResult.Ok(),
                        new(VerificationComplete, VerificationComplete)),
                _ => throw new InvalidOperationException("Unexpected recipe verification request.")
            };
            return ValueTask.FromResult((NodeOperationResult<TReply>)response);
        }
    }

    private sealed class ScriptedPeer : INodeTransport<string>, INodeOperationTransport<string>, INodeConnectionSource
    {
        public NodeCapabilities Capabilities => NodeCapabilities.Read;
        public int MaxBatchSize => 1;
        public event Action<ConnectionState>? ConnectionStateChanged;
        public readonly TaskCompletionSource ReadEntered = Gate(), ReadRelease = Gate();
        public readonly TaskCompletionSource OperationEntered = Gate(), OperationRelease = Gate(), DeadlineObserved = Gate();
        public bool BlockReads, BlockOperation, WaitUntilCanceled, ReturnDefault, ThrowOnCancellation;
        public int Calls, Disposals, LastRequestByte, LastReplyBudget, ReplySize;
        public void Report(ConnectionState state) => ConnectionStateChanged?.Invoke(state);
        public ValueTask OpenAsync(CancellationToken cancellationToken) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() { Disposals++; return ValueTask.CompletedTask; }

        public async ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<string> nodes, CancellationToken cancellationToken)
        {
            if (BlockReads)
            {
                ReadEntered.TrySetResult();
                await ReadRelease.Task;
            }
            return [SignalSample<T>.FromReadBack(default!, DateTimeOffset.UtcNow, TimeSpan.Zero, 1)];
        }

        public async ValueTask<NodeOperationResult<TReply>> InvokeAsync<TRequest, TReply>(string operation,
            TRequest request, Guid operationId, int maximumReplyBytes, CancellationToken cancellationToken)
        {
            Calls++;
            LastReplyBudget = maximumReplyBytes;
            using var failure = ThrowOnCancellation
                ? cancellationToken.Register(static () => throw new InvalidOperationException("Injected provider cancellation failure."))
                : default;
            if (WaitUntilCanceled) await Task.Delay(Timeout.Infinite, cancellationToken);
            if (BlockOperation)
            {
                using var registration = cancellationToken.Register(() => DeadlineObserved.TrySetResult());
                OperationEntered.TrySetResult();
                await OperationRelease.Task;
            }
            else OperationEntered.TrySetResult();
            if (ReturnDefault) return default;
            if (request is byte[] bytes)
            {
                LastRequestByte = bytes[0];
                return new(NodeOperationOutcome.Completed, IoResult.Ok(), (TReply)(object)new byte[ReplySize]);
            }
            return new(NodeOperationOutcome.Completed, IoResult.Ok(), (TReply)(object)request!);
        }
    }
}
