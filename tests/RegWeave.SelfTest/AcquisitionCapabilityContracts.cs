using System.Collections.Concurrent;
using System.Reactive.Linq;
using System.Threading.Channels;
using RegWeave.Core;
using RegWeave.Runtime;

// Protocol-neutral sources: a pushed process frame, polled configuration and explicit writes.
internal static class AcquisitionCapabilityContracts
{
    private enum Item { Frame, Parameter, SecondParameter, Command }
    private readonly record struct ProcessFrame(long Revision, double Actual, double Target);
    private static void Check(bool condition, string message) { if (!condition) throw new Exception(message); }
    private static async Task Wait(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition()) await Task.Delay(2, timeout.Token);
    }
    private static async Task Reject<T>(Func<Task> action) where T : Exception
    {
        try { await action(); } catch (T) { return; }
        throw new Exception("Expected " + typeof(T).Name);
    }

    public static void SubscriptionOnlyNeedsNoDummyServiceLimits() => SubscriptionOnlyAsync().GetAwaiter().GetResult();
    private static async Task SubscriptionOnlyAsync()
    {
        var source = new Source { Capabilities = NodeCapabilities.Subscribe, CurrentLimits = new(0, 0, 2) };
        await using var session = new NodeSession<Item>(source);
        var frame = session.Input<ProcessFrame>("Frame", Item.Frame, TimeSpan.FromSeconds(1));
        await session.StartAsync(); await session.WaitForReadyAsync();
        await Wait(() => frame.TryGetValue(out _));
        Check(session.EffectiveLimits == new NodeOperationLimits(0, 0, 2), "Unused native services need dummy positive limits.");
        await session.StopAsync();
        Check(source.Opens == 1 && source.Reads == 0 && source.Writes == 0 && source.Disposals == 1 && source.ActiveGroups == 0,
            "Subscription-only ownership required unrelated services or leaked acquisition.");
    }

    public static void OrthogonalServicesAndDefaultLimits() => OrthogonalServicesAsync().GetAwaiter().GetResult();
    private static async Task OrthogonalServicesAsync()
    {
        for (int flags = 0; flags < 8; flags++)
        {
            var capabilities = (NodeCapabilities)flags;
            bool reads = capabilities.HasFlag(NodeCapabilities.Read), writes = capabilities.HasFlag(NodeCapabilities.Write), subscribes = capabilities.HasFlag(NodeCapabilities.Subscribe);
            var limits = new NodeOperationLimits(reads ? 1 : 0, writes ? 1 : 0, subscribes ? 1 : 0);
            var source = new Source { Capabilities = capabilities, CurrentLimits = limits };
            await using var session = new NodeSession<Item>(source);
            IObservableSignal<ProcessFrame>? frame = subscribes ? session.Input<ProcessFrame>("Frame", Item.Frame, TimeSpan.FromSeconds(1)) : null;
            IObservableSignal<long>? parameter = reads ? session.PolledInput<long>("Parameter", Item.Parameter, TimeSpan.FromHours(1), TimeSpan.FromMinutes(1)) : null;
            var output = writes ? session.Output<long>("Command", Item.Command) : null;
            if (!reads) Check(session.EffectiveLimits.ReadNodes == 0, "Unsupported reads were advertised before opening.");
            if (!writes) Check(session.EffectiveLimits.WriteNodes == 0, "Unsupported writes were advertised before opening.");
            if (!subscribes) Check(session.EffectiveLimits.SubscriptionItems == 0, "Unsupported subscriptions were advertised before opening.");
            await session.StartAsync(); await session.WaitForReadyAsync();
            await Wait(() => (frame is null || frame.TryGetValue(out _)) && (parameter is null || parameter.TryGetValue(out _)));
            if (output is not null) { output.Stage(1); await output.CommitAsync(); }
            Check(session.EffectiveLimits == limits && source.Writes == (writes ? 1 : 0), "Service limits/outcomes were not independent.");
            if (!reads) await Reject<NotSupportedException>(() => session.ReadAsync<long>(new[] { Item.Parameter }));
            if (!writes) await Reject<NotSupportedException>(() => session.SubmitWrite<long>(new[] { Item.Command }, new[] { 1L }).Completion);
            await session.StopAsync();
            Check(source.Disposals == 1 && session.OutstandingCount == 0 && source.ActiveGroups == 0 && source.ActiveReads == 0, "Orthogonal service lifetime leaked.");
        }
        var legacy = new Source { Capabilities = NodeCapabilities.Read, CurrentLimits = new(2, 8, 8) };
        await using (var session = new NodeSession<Item>(legacy))
        {
            await session.StartAsync(); await session.WaitForReadyAsync();
            Check(session.EffectiveLimits == new NodeOperationLimits(2, 0, 0), "Legacy unused limits were not normalized.");
        }
        INodeTransport<int> defaults = new DefaultReader();
        Check(defaults.Limits == new NodeOperationLimits(3, 0, 0), "Default provider limits require dummy services.");
        await defaults.DisposeAsync();
    }

    public static void MixedAcquisitionSharesLifetimeAndRejectsConflictingAliases() => MixedAcquisitionAsync().GetAwaiter().GetResult();
    private static async Task MixedAcquisitionAsync()
    {
        var source = new Source();
        await using var session = new NodeSession<Item>(source);
        var frame = session.Input<ProcessFrame>("Frame", Item.Frame, TimeSpan.FromMinutes(1), samplingInterval: TimeSpan.FromHours(1));
        var parameter = session.PolledInput<long>("Parameter", Item.Parameter, TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        var second = session.PolledInput<long>("Second", Item.SecondParameter, TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        Check(ReferenceEquals(parameter, session.PolledInput<long>("Alias", Item.Parameter, TimeSpan.FromHours(1), TimeSpan.FromMinutes(1))), "Compatible polling alias duplicated its cache.");
        await Reject<InvalidOperationException>(() => { session.Input<long>("WrongMode", Item.Parameter, TimeSpan.FromMinutes(1), samplingInterval: TimeSpan.FromHours(1)); return Task.CompletedTask; });
        await Reject<InvalidOperationException>(() => { session.PolledInput<ProcessFrame>("WrongMode", Item.Frame, TimeSpan.FromHours(1), TimeSpan.FromMinutes(1)); return Task.CompletedTask; });
        await Reject<ArgumentOutOfRangeException>(() => { session.PolledInput<long>("BadInterval", Item.Command, TimeSpan.Zero, TimeSpan.FromMinutes(1)); return Task.CompletedTask; });
        Check(source.Opens == 0 && source.Reads == 0 && source.Groups.IsEmpty, "Composition started native I/O.");
        await session.StartAsync(); await session.WaitForReadyAsync();
        await Wait(() => frame.TryGetValue(out _) && parameter.TryGetValue(out _) && second.TryGetValue(out _));
        using var firstView = parameter.Observe().Subscribe(_ => { });
        using var secondView = parameter.Observe().Subscribe(_ => { });
        Check(source.Opens == 1 && source.Reads == 1 && source.Groups.Count == 1
            && source.Groups.Single().Items.SequenceEqual(new[] { Item.Frame })
            && session.ActiveAcquisitionGroupCount == 2 && session.ActiveSubscriptionCount == 3,
            "Mixed inputs polled a native stream, subscribed a poll or created one owner per observer.");
        Check(session.TryGetInputSamplingInterval("Alias", out var requested, out var effective)
            && requested == TimeSpan.FromHours(1) && effective == requested, "Polling interval diagnostics were lost.");
        await session.StopAsync();
        Check(session.OutstandingCount == 0 && source.Disposals == 1 && session.OutstandingPayloadBytes == 0, "Mixed plan leaked resource ownership.");
    }

    public static void MixedRecoveryJoinsLatePollAndFencesOutputs() => MixedRecoveryAsync(false).GetAwaiter().GetResult();
    public static void MixedRecoveryJoinsFailedOldPollAndFencesOutputs() => MixedRecoveryAsync(true).GetAwaiter().GetResult();

    public static void LogicalGroupsShareOneRecoverablePhysicalReceiver() => SharedReceiverAsync().GetAwaiter().GetResult();

    private static async Task SharedReceiverAsync()
    {
        var source = new SharedReceiverSource();
        await using var session = new NodeSession<Item>(source);
        var freshness = TimeSpan.FromMinutes(1);
        var fast = session.Input<long>("Fast", Item.Parameter, freshness, samplingInterval: TimeSpan.FromMilliseconds(10));
        var slow = session.Input<long>("Slow", Item.SecondParameter, freshness, samplingInterval: TimeSpan.FromMilliseconds(100));
        var alias = session.Input<long>("Fast alias", Item.Parameter, freshness, samplingInterval: TimeSpan.FromMilliseconds(10));
        Check(ReferenceEquals(alias, fast), "An alias consumed another binding on the shared receiver.");
        using var firstObserver = fast.Observe().Subscribe(_ => { });
        using var secondObserver = alias.Observe().Subscribe(_ => { });
        await session.StartAsync();
        await session.WaitForReadyAsync().WaitAsync(TimeSpan.FromSeconds(5));
        var old = source.Current!;
        await Wait(() => old.Registrations.Count == 2);
        old.Publish(11);
        await Wait(() => fast.GetValueOrNull() == 11 && slow.GetValueOrNull() == 11);
        Check(source.Starts == 1 && session.ActiveAcquisitionGroupCount == 2, "Logical groups acquired separate physical receivers.");

        // Both logical groups see loss immediately. A provider can hold an old registration
        // during its SDK cleanup and delay replacing the transport resource until it drains.
        Task recovery = source.ReconnectAsync();
        try
        {
            await old.CleanupEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Check(!fast.TryGetValue(out _) && !slow.TryGetValue(out _) && session.State == ConnectionState.Reconnecting &&
                source.Starts == 1 && source.Releases == 0 && !recovery.IsCompleted,
                "The provider replaced a receiver with old registrations or left old data qualified.");
            old.Publish(99);
        }
        finally { old.ReleaseCleanup.TrySetResult(); }
        await recovery.WaitAsync(TimeSpan.FromSeconds(5));
        await session.WaitForReadyAsync().WaitAsync(TimeSpan.FromSeconds(5));
        var current = source.Current!;
        await Wait(() => current.Registrations.Count == 2);
        Check(!fast.TryGetValue(out _) && !slow.TryGetValue(out _) && source.Starts == 2 &&
            source.Releases == 1 && old.Registrations.IsEmpty && session.RecoveryCount == 1,
            "Recovery published stale process data or duplicated resource ownership.");
        current.Publish(22);
        await Wait(() => fast.GetValueOrNull() == 22 && slow.GetValueOrNull() == 22);
        await session.StopAsync().WaitAsync(TimeSpan.FromSeconds(5));
        Check(source.Starts == 2 && source.Releases == 2 && session.OutstandingCount == 0,
            "Final cleanup did not release both physical receiver lifetimes.");
    }

    private static async Task MixedRecoveryAsync(bool failOldPoll)
    {
        var source = new Source { ReadGate = new(TaskCreationOptions.RunContinuationsAsynchronously) };
        await using var session = new NodeSession<Item>(source);
        var frame = session.Input<ProcessFrame>("Frame", Item.Frame, TimeSpan.FromMinutes(1));
        var parameter = session.PolledInput<long>("Parameter", Item.Parameter, TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        var output = session.Output<long>("Command", Item.Command);
        var image = new TaskInputImage(); image.Bind(frame);
        await session.StartAsync(); await session.WaitForReadyAsync();
        await Wait(() => source.ActiveReads == 1 && frame.TryGetValue(out _));
        image.Capture(); output.Stage(1);
        try
        {
            source.Report(ConnectionState.Reconnecting);
            source.Revision = 2; source.CurrentLimits = new(1, 1, 1); source.Report(ConnectionState.Online);
            await session.WaitForReadyAsync();
            source.Groups.Single().Publish();
            Check(!frame.TryGetValue(out _) && source.Groups.Count == 1 && !image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero),
                "Old callbacks/captures survived recovery or bypassed the pending read owner.");
        }
        finally
        {
            var read = source.ReadGate;
            source.ReadGate = null;
            if (failOldPoll) read!.TrySetException(new IOException("Read failed on old connection."));
            else read!.TrySetResult();
        }
        await Wait(() => session.InputCompletion.IsCompleted ||
            (frame.GetValueOrNull()?.Revision == 2 && parameter.GetValueOrNull() == 2));
        Check(session.State == ConnectionState.Online && !session.InputCompletion.IsCompleted,
            "The obsolete poll ended acquisition for the recovered connection.");
        Check(source.Groups.Count == 2 && source.Opens == 1 && source.Reads == 2, "Mixed plan duplicated connection ownership or failed to replan.");
        await Reject<InvalidOperationException>(() => output.CommitAsync());
        Check(source.Writes == 0, "Recovery replayed staged output intent.");
        image.Capture(); Check(image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "Fresh recovered frame could not qualify.");
        await session.StopAsync();
        Check(source.ActiveGroups == 0 && source.ActiveReads == 0 && source.Disposals == 1 && session.OutstandingCount == 0, "Recovered mixed plan leaked.");
    }

    public static void GroupFaultsRespectGenerationAndCleanup() => GroupFaultsAsync().GetAwaiter().GetResult();

    private static async Task GroupFaultsAsync()
    {
        foreach (bool failCleanup in new[] { false, true })
        {
            var failedStream = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var source = new Source { StreamGate = failedStream, FailGroupCleanup = failCleanup };
            var session = new NodeSession<Item>(source);
            var input = session.Input<long>("Stream", Item.Parameter, TimeSpan.FromMinutes(1));
            await session.StartAsync();
            await session.WaitForReadyAsync();
            try
            {
                await Wait(() => source.ActiveGroups == 1 && input.GetValueOrNull() == 1);
                source.Report(ConnectionState.Reconnecting);
                source.Revision = 2;
                source.Report(ConnectionState.Online);
                Check(source.ActiveGroups == 1 && !input.TryGetValue(out _), "Old stream survived generation invalidation.");
            }
            finally { failedStream.TrySetException(new IOException("Stream failed on old connection.")); }

            if (failCleanup)
            {
                await Reject<InvalidDataException>(() => session.InputCompletion.WaitAsync(TimeSpan.FromSeconds(5)));
                await Reject<InvalidDataException>(() => session.StopAsync().WaitAsync(TimeSpan.FromSeconds(5)));
                Check(source.Groups.Count == 1, "A replacement group started after old registration cleanup failed.");
            }
            else
            {
                await Wait(() => session.InputCompletion.IsCompleted || input.GetValueOrNull() == 2);
                Check(!session.InputCompletion.IsCompleted && source.ActiveGroups == 1 && source.Groups.Count == 2,
                    "An obsolete group stopped acquisition or a replacement overlapped the old group.");
                await session.StopAsync().WaitAsync(TimeSpan.FromSeconds(5));
            }
            Check(source.Disposals == 1 && session.OutstandingCount == 0, "Group failure leaked session ownership.");
        }
    }

    public static void CurrentPollContractViolationFailsClosed() => CurrentPollFaultAsync().GetAwaiter().GetResult();
    private static async Task CurrentPollFaultAsync()
    {
        var source = new Source { BadReadCount = true };
        var session = new NodeSession<Item>(source);
        var poll = session.PolledInput<long>("Poll", Item.Parameter, TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        await session.StartAsync();
        await Reject<InvalidDataException>(() => session.InputCompletion.WaitAsync(TimeSpan.FromSeconds(5)));
        Check(session.State == ConnectionState.Offline && !poll.TryGetValue(out _), "A current bad result left qualified input.");
        await Reject<InvalidDataException>(() => session.StopAsync().WaitAsync(TimeSpan.FromSeconds(5)));
        Check(source.Disposals == 1 && session.OutstandingPayloadBytes == 0, "Faulted poll leaked ownership.");
    }

    public static void PolledInputsCoexistWithPerItemStreamFallback() => StreamFallbackAsync().GetAwaiter().GetResult();
    private static async Task StreamFallbackAsync()
    {
        var source = new StreamSource();
        await using var session = new NodeSession<Item>(source);
        var stream = session.Input<long>("Stream", Item.Frame, TimeSpan.FromMinutes(1));
        var poll = session.PolledInput<long>("Poll", Item.Parameter, TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        await session.StartAsync(); await session.WaitForReadyAsync();
        await Wait(() => stream.GetValueOrNull() == 1 && poll.GetValueOrNull() == 1);
        Check(source.Streams == 1 && source.Reads == 1 && source.Opens == 1 && session.ActiveSubscriptionCount == 2,
            "Per-item fallback and polling did not share the endpoint lifetime.");
        await session.StopAsync();
        Check(source.Streams == 0 && source.Disposals == 1 && session.OutstandingCount == 0, "Fallback stream or poll ownership leaked.");
    }

    public static void InvalidPollBudgetDoesNotStartOtherGroups() => InvalidPollBudgetAsync().GetAwaiter().GetResult();
    private static async Task InvalidPollBudgetAsync()
    {
        var source = new Source();
        var session = new NodeSession<Item>(source, new NodeSessionOptions { MaximumOutstandingBytes = 1 });
        session.Input<ProcessFrame>("Frame", Item.Frame, TimeSpan.FromMinutes(1));
        session.PolledInput<long>("Poll", Item.Parameter, TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        await session.StartAsync();
        await Reject<InvalidOperationException>(() => session.InputCompletion);
        await Reject<InvalidOperationException>(() => session.StopAsync());
        Check(source.Groups.IsEmpty && source.Reads == 0 && source.Disposals == 1 && session.OutstandingCount == 0,
            "Invalid polling plan started an unjoined native group or leaked the plan owner.");
    }

    public static void MixedShutdownRetainsUncooperativeRead() => MixedShutdownAsync().GetAwaiter().GetResult();
    private static async Task MixedShutdownAsync()
    {
        var source = new Source { ReadGate = new(TaskCreationOptions.RunContinuationsAsynchronously) };
        var session = new NodeSession<Item>(source);
        var frame = session.Input<ProcessFrame>("Frame", Item.Frame, TimeSpan.FromMinutes(1));
        session.PolledInput<long>("Parameter", Item.Parameter, TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        await session.StartAsync(); await session.WaitForReadyAsync();
        await Wait(() => source.ActiveReads == 1 && frame.TryGetValue(out _));
        var stop = session.StopAsync();
        try
        {
            await Task.Delay(25);
            Check(!stop.IsCompleted && source.Disposals == 0 && !frame.TryGetValue(out _), "Shutdown released a live poll or retained qualified pushed data.");
        }
        finally { source.ReadGate.TrySetResult(); await stop.WaitAsync(TimeSpan.FromSeconds(10)); }
        Check(source.Disposals == 1 && source.ActiveGroups == 0 && source.ActiveReads == 0 && session.OutstandingCount == 0, "Shutdown failed to join both paths.");
    }

    public static void CompleteTypedFramesNeedNoNewFrameAbstraction() => CompleteFrameAsync().GetAwaiter().GetResult();
    private static async Task CompleteFrameAsync()
    {
        var source = new Source { Capabilities = NodeCapabilities.Subscribe, CurrentLimits = new(0, 0, 1) };
        await using var session = new NodeSession<Item>(source);
        var frame = session.Input<ProcessFrame>("Frame", Item.Frame, TimeSpan.FromMinutes(1));
        var actual = frame.Map(static value => value.Actual);
        var target = frame.Map(static value => value.Target);
        var image = new TaskInputImage(); var captured = image.Bind(frame);
        await session.StartAsync(); await session.WaitForReadyAsync(); await Wait(() => frame.TryGetValue(out _));
        image.Capture(); double earlierActual = actual.GetValueOrThrow();
        source.Revision = 2; source.Groups.Single().Publish();
        Check(captured.Sample.Value.Revision == 1 && captured.Sample.Value.Actual == -captured.Sample.Value.Target,
            "A complete captured immutable frame changed under later acquisition.");
        Check(earlierActual != -target.GetValueOrThrow(), "Separate scalar reads unexpectedly promised frame atomicity.");
        image.Capture(); Check(captured.Sample.Value.Revision == 2 && image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "Fresh complete frame did not qualify.");
        for (int i = 0; i < 512; i++) image.Capture();
        long start = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 2048; i++) image.Capture();
        Check(GC.GetAllocatedBytesForCurrentThread() == start, "Warm typed-frame capture allocates per cycle.");
    }

    public static void InvalidSupportedLimitsStillFailClosed() => InvalidLimitsAsync().GetAwaiter().GetResult();
    private static async Task InvalidLimitsAsync()
    {
        foreach (var (capabilities, limits) in new[] {
            (NodeCapabilities.Read, new NodeOperationLimits(0, 0, 0)),
            (NodeCapabilities.Write, new NodeOperationLimits(0, 0, 0)),
            (NodeCapabilities.Subscribe, new NodeOperationLimits(0, 0, 0)),
            (NodeCapabilities.Read, new NodeOperationLimits(9, 0, 0)),
            (NodeCapabilities.Read, new NodeOperationLimits(1, -1, 0)) })
        {
            var source = new Source { Capabilities = capabilities, CurrentLimits = limits };
            var session = new NodeSession<Item>(source);
            await session.StartAsync(); await Reject<InvalidDataException>(() => session.WaitForReadyAsync());
            await session.StopAsync();
            Check(source.Disposals == 1 && source.Reads == 0 && source.ActiveGroups == 0 && session.State == ConnectionState.Disposed, "Invalid limit left usable access or native ownership.");
        }
    }

    // In-memory stand-in for an adapter with one receive pump and multiple typed registrations.
    private sealed class SharedReceiverSource : INodeTransport<Item>, INodeSubscriptionTransport<Item>, INodeConnectionSource
    {
        public NodeCapabilities Capabilities => NodeCapabilities.Subscribe;
        public int MaxBatchSize => 2;
        public event Action<ConnectionState>? ConnectionStateChanged;
        public Receiver? Current { get; private set; }
        public int Starts, Releases;

        public ValueTask OpenAsync(CancellationToken token)
        {
            AttachReceiver();
            return ValueTask.CompletedTask;
        }

        public async Task ReconnectAsync()
        {
            var old = Current!;
            old.PauseCleanup = true;
            ConnectionStateChanged?.Invoke(ConnectionState.Reconnecting);
            await old.Detached.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await CloseReceiverAsync();
            AttachReceiver();
            ConnectionStateChanged?.Invoke(ConnectionState.Online);
        }

        public INodeSubscription<Item> CreateSubscription(TimeSpan samplingInterval) => new Registration(Current!);

        public ValueTask DisposeAsync() => CloseReceiverAsync();

        private void AttachReceiver()
        {
            Starts++;
            Current = new Receiver();
        }

        private async ValueTask CloseReceiverAsync()
        {
            if (Current is not { } receiver) return;
            Check(receiver.Registrations.IsEmpty, "A physical receiver was disposed with live registrations.");
            await receiver.StopAsync();
            Releases++;
            Current = null;
        }

        internal sealed class Receiver
        {
            private readonly Channel<long> _frames = Channel.CreateBounded<long>(1);
            private readonly Task _pump;
            public readonly ConcurrentDictionary<Action<long>, byte> Registrations = new();
            public readonly TaskCompletionSource CleanupEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource ReleaseCleanup = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Detached = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public volatile bool PauseCleanup;

            public Receiver() => _pump = ReceiveAsync();
            public void Publish(long value) => Check(_frames.Writer.TryWrite(value), "Fixture receiver buffer overflowed.");
            public Task StopAsync() { _frames.Writer.Complete(); return _pump; }
            private async Task ReceiveAsync()
            {
                await foreach (long frame in _frames.Reader.ReadAllAsync())
                    foreach (var registration in Registrations)
                        registration.Key(frame);
            }
        }

        private sealed class Registration(Receiver receiver) : INodeSubscription<Item>
        {
            private Action<long>? _publish;
            public void Add<T>(Item node, Action<SignalSample<T>> publish)
            {
                Check(_publish is null, "The fixture expects one binding in each requested interval group.");
                _publish = frame => publish(SignalSample<T>.FromReadBack((T)(object)frame, DateTimeOffset.UtcNow, TimeSpan.Zero, frame));
            }

            public async Task RunAsync(Action<TimeSpan> revised, CancellationToken token)
            {
                Check(receiver.Registrations.TryAdd(_publish!, 0), "A group registered twice on the physical receiver.");
                await Task.Delay(Timeout.Infinite, token);
            }

            public async ValueTask DisposeAsync()
            {
                if (receiver.PauseCleanup)
                {
                    receiver.CleanupEntered.TrySetResult();
                    await receiver.ReleaseCleanup.Task;
                }
                receiver.Registrations.TryRemove(_publish!, out _);
                if (receiver.Registrations.IsEmpty) receiver.Detached.TrySetResult();
            }
        }
    }

    private sealed class Source : INodeTransport<Item>, INodeSubscriptionTransport<Item>, INodeConnectionSource
    {
        public NodeCapabilities Capabilities { get; init; } = NodeCapabilities.Read | NodeCapabilities.Write | NodeCapabilities.Subscribe;
        public int MaxBatchSize => 8;
        public NodeOperationLimits CurrentLimits = new(2, 2, 2);
        public NodeOperationLimits Limits => CurrentLimits;
        public event Action<ConnectionState>? ConnectionStateChanged;
        public readonly ConcurrentQueue<Group> Groups = new();
        public int Opens, Reads, Writes, Disposals, ActiveGroups, ActiveReads;
        public TaskCompletionSource? ReadGate, StreamGate;
        public bool BadReadCount, FailGroupCleanup;
        public long Revision = 1;
        public void Report(ConnectionState state) => ConnectionStateChanged?.Invoke(state);
        public ValueTask OpenAsync(CancellationToken token) { Interlocked.Increment(ref Opens); return ValueTask.CompletedTask; }
        public async ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<Item> nodes, CancellationToken token)
        {
            var gate = ReadGate;
            long revision = Volatile.Read(ref Revision);
            Interlocked.Increment(ref Reads); Interlocked.Increment(ref ActiveReads);
            try
            {
                if (gate is not null) await gate.Task; // Deliberately models a provider that ignores cancellation.
                if (BadReadCount) return [];
                return nodes.ToArray().Select(item => Sample<T>(item, revision)).ToArray();
            }
            finally { Interlocked.Decrement(ref ActiveReads); }
        }
        public ValueTask<NodeWriteResult[]> WriteAsync<T>(ReadOnlyMemory<Item> nodes, ReadOnlyMemory<T> values, CancellationToken token)
        {
            Interlocked.Increment(ref Writes);
            return ValueTask.FromResult(nodes.ToArray().Select(_ => new NodeWriteResult(OutputTransferOutcome.TransportSucceeded, IoResult.Ok(1))).ToArray());
        }
        private SignalSample<T> Sample<T>(Item item) => Sample<T>(item, Volatile.Read(ref Revision));
        private static SignalSample<T> Sample<T>(Item item, long revision)
        {
            object value = item == Item.Frame ? new ProcessFrame(revision, revision, -revision) : revision;
            return SignalSample<T>.FromReadBack((T)value, DateTimeOffset.UtcNow, TimeSpan.Zero, 1);
        }
        public INodeSubscription<Item> CreateSubscription(TimeSpan interval)
        { var group = new Group(this); Groups.Enqueue(group); return group; }
        public ValueTask DisposeAsync()
        {
            Check(ActiveGroups == 0 && ActiveReads == 0, "Transport disposed beneath active acquisition.");
            Interlocked.Increment(ref Disposals); return ValueTask.CompletedTask;
        }
        internal sealed class Group(Source owner) : INodeSubscription<Item>
        {
            private readonly List<Action> _publish = new();
            public readonly List<Item> Items = new();
            public void Add<T>(Item node, Action<SignalSample<T>> publish)
            { Items.Add(node); _publish.Add(() => publish(owner.Sample<T>(node))); }
            public void Publish() { foreach (var publish in _publish) publish(); }
            public async Task RunAsync(Action<TimeSpan> revised, CancellationToken token)
            {
                Interlocked.Increment(ref owner.ActiveGroups);
                var gate = Interlocked.Exchange(ref owner.StreamGate, null);
                try
                {
                    Publish();
                    if (gate is not null) await gate.Task;
                    else await Task.Delay(Timeout.Infinite, token);
                }
                finally { Interlocked.Decrement(ref owner.ActiveGroups); }
            }
            public ValueTask DisposeAsync() => owner.FailGroupCleanup
                ? ValueTask.FromException(new InvalidDataException("Group cleanup failed."))
                : ValueTask.CompletedTask;
        }
    }

    private sealed class DefaultReader : INodeTransport<int>
    {
        public NodeCapabilities Capabilities => NodeCapabilities.Read;
        public int MaxBatchSize => 3;
        public ValueTask OpenAsync(CancellationToken token) => ValueTask.CompletedTask;
        public ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<int> nodes, CancellationToken token)
            => ValueTask.FromResult(nodes.ToArray().Select(_ => SignalSample<T>.Unavailable(SignalQuality.InvalidData)).ToArray());
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class StreamSource : INodeTransport<Item>
    {
        public NodeCapabilities Capabilities => NodeCapabilities.Read | NodeCapabilities.Subscribe;
        public int MaxBatchSize => 2;
        public int Streams, Reads, Opens, Disposals;
        public ValueTask OpenAsync(CancellationToken token) { Opens++; return ValueTask.CompletedTask; }
        public ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<Item> nodes, CancellationToken token)
        { Interlocked.Increment(ref Reads); return ValueTask.FromResult(nodes.ToArray().Select(_ => SignalSample<T>.FromReadBack((T)(object)1L, DateTimeOffset.UtcNow, TimeSpan.Zero, 1)).ToArray()); }
        public async IAsyncEnumerable<SignalSample<T>> ObserveAsync<T>(Item node, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken token)
        {
            Interlocked.Increment(ref Streams);
            try { yield return SignalSample<T>.FromReadBack((T)(object)1L, DateTimeOffset.UtcNow, TimeSpan.Zero, 1); await Task.Delay(Timeout.Infinite, token); }
            finally { Interlocked.Decrement(ref Streams); }
        }
        public ValueTask DisposeAsync()
        { Check(Streams == 0, "Disposed beneath a fallback stream."); Disposals++; return ValueTask.CompletedTask; }
    }
}
