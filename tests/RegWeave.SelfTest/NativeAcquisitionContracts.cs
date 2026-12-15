using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reactive.Linq;
using RegWeave.Core;
using RegWeave.Runtime;

internal static class NativeAcquisitionContracts
{
    private static TaskCompletionSource Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static void Check(bool condition, string message) { if (!condition) throw new Exception(message); }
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
    private static SignalSample<T> Sample<T>(string node, bool oversized = false)
    {
        if (node == "Bad") return SignalSample<T>.Unavailable(SignalQuality.InvalidData).WithSourceMetadata(null, nativeStatusCode: 0x80AB0000);
        object value = typeof(T) == typeof(int) ? int.Parse(node.AsSpan(1)) + 7
            : typeof(T) == typeof(bool) ? true
            : typeof(T) == typeof(float) ? 12.5f
            : typeof(T) == typeof(string) ? oversized ? new string('x', 100) : "OK"
            : throw new NotSupportedException();
        return SignalSample<T>.FromReadBack((T)value, DateTimeOffset.UtcNow, TimeSpan.Zero, 1);
    }

    private sealed class Provider : INodeTransport<string>, INodeConnectionSource, INodeSubscriptionTransport<string>
    {
        public NodeCapabilities Capabilities => NodeCapabilities.Read | NodeCapabilities.Write | NodeCapabilities.Subscribe;
        public int MaxBatchSize => 10000;
        public int MaxConcurrentRequests => 2;
        public NodeOperationLimits CurrentLimits = new(10000, 10000, 10000);
        public NodeOperationLimits Limits { get { Interlocked.Increment(ref LimitQueries); return CurrentLimits; } }
        public event Action<ConnectionState>? ConnectionStateChanged;
        public readonly ConcurrentBag<Group> Groups = new();
        public int Reads, Writes, Active, Cleanups, Disposals, LimitQueries;
        public bool Oversized, CleanupFault, CleanupCanceled, FailCancellationCallback;
        public TaskCompletionSource? CleanupGate, RunCleanupGate, OpenGate;
        public void Report(ConnectionState state) => ConnectionStateChanged?.Invoke(state);
        public async ValueTask OpenAsync(CancellationToken token) { if (OpenGate is not null) await OpenGate.Task; }
        public ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<string> nodes, CancellationToken token)
        { Interlocked.Increment(ref Reads); return ValueTask.FromResult(nodes.ToArray().Select(node => Sample<T>(node)).ToArray()); }
        public ValueTask<NodeWriteResult[]> WriteAsync<T>(ReadOnlyMemory<string> nodes, ReadOnlyMemory<T> values, CancellationToken token)
        {
            Interlocked.Increment(ref Writes);
            return ValueTask.FromResult(nodes.ToArray().Select((_, i) => i switch
            {
                0 => new NodeWriteResult(OutputTransferOutcome.TransportSucceeded, IoResult.Ok(1)),
                1 => new NodeWriteResult(OutputTransferOutcome.DeliveryUncertain, IoResult.Timeout()),
                _ => new NodeWriteResult(OutputTransferOutcome.NotAttempted, IoResult.Cancelled())
            }).ToArray());
        }
        public INodeSubscription<string> CreateSubscription(TimeSpan samplingInterval)
        { var group = new Group(this, samplingInterval); Groups.Add(group); return group; }
        public ValueTask DisposeAsync()
        { Check(Volatile.Read(ref Active) == 0, "Provider disposed under an active group."); Interlocked.Increment(ref Disposals); return ValueTask.CompletedTask; }

        internal sealed class Group(Provider owner, TimeSpan requested) : INodeSubscription<string>
        {
            private readonly List<Action> _publish = new();
            private bool _started;
            private bool _runEnded;
            public readonly TaskCompletionSource Started = Gate();
            public int Count => _publish.Count;
            public TimeSpan Requested => requested;
            public void Add<T>(string node, Action<SignalSample<T>> publish) => _publish.Add(() => publish(Sample<T>(node, owner.Oversized)));
            public void Publish() { foreach (var publish in _publish.AsEnumerable().Reverse()) publish(); }
            public async Task RunAsync(Action<TimeSpan> revised, CancellationToken token)
            {
                _started = true; Interlocked.Increment(ref owner.Active);
                using var registration = owner.FailCancellationCallback ? token.Register(() => throw new IOException("Injected cancellation callback failure.")) : default;
                try
                {
                    revised(requested > TimeSpan.Zero ? requested + TimeSpan.FromMilliseconds(1) : TimeSpan.FromMilliseconds(20));
                    Publish(); Started.TrySetResult();
                    await Task.Delay(Timeout.Infinite, token);
                }
                finally { if (owner.RunCleanupGate is not null) await owner.RunCleanupGate.Task; _runEnded = true; }
            }
            public async ValueTask DisposeAsync()
            {
                Check(!_started || _runEnded, "Group disposed beneath a live acquisition task.");
                if (owner.CleanupGate is not null) await owner.CleanupGate.Task;
                if (_started) Interlocked.Decrement(ref owner.Active);
                Interlocked.Increment(ref owner.Cleanups);
                if (owner.CleanupFault) throw new IOException("Injected group cleanup failure.");
                if (owner.CleanupCanceled) throw new OperationCanceledException("Cleanup cancellation is a failure, not successful disposal.");
            }
        }
    }

    public static void ThousandItemsShareFourGroups() => ThousandItemsShareFourGroupsAsync().GetAwaiter().GetResult();
    private static async Task ThousandItemsShareFourGroupsAsync()
    {
        var provider = new Provider { OpenGate = Gate() };
        await using var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingRequests = 1, MaximumBatchSize = 250, MaximumSubscriptionItems = 1000 });
        var inputs = Enumerable.Range(0, 1000).Select(i => session.Input<int>("Input" + i, "N" + i, TimeSpan.FromMinutes(1))).ToArray();
        await session.StartAsync();
        Check(!session.InputCompletion.IsCompleted && provider.Groups.IsEmpty, "Start did not retain acquisition completion while opening was pending.");
        provider.OpenGate.TrySetResult();
        await session.WaitForReadyAsync(); await Wait(() => inputs.All(input => input.TryGetValue(out _)));
        Check(session.ActiveAcquisitionGroupCount == 4 && provider.Active == 4 && session.ActiveSubscriptionCount == 1000
            && session.OutstandingCount == 1 && session.OutstandingRequestCount == 0, "Acquisition ownership scaled with items rather than groups.");
        Check((await session.ReadAsync<int>(new[] { "N9" }))[0].IsGood, "A thousand shared inputs exhausted explicit request admission.");
    }

    public static void CallbackFailureJoinsRunDespiteCancellationFault() => CallbackFailureJoinsRunDespiteCancellationFaultAsync().GetAwaiter().GetResult();
    private static async Task CallbackFailureJoinsRunDespiteCancellationFaultAsync()
    {
        var provider = new Provider { FailCancellationCallback = true, RunCleanupGate = Gate() };
        var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumValueBytes = 8 });
        var input = session.Input<string>("Text", "Text", TimeSpan.FromMinutes(1));
        await session.StartAsync(); await session.WaitForReadyAsync(); await Wait(() => input.TryGetValue(out _));
        provider.Oversized = true; foreach (var group in provider.Groups) group.Publish();
        await Reject<TimeoutException>(() => session.InputCompletion.WaitAsync(TimeSpan.FromMilliseconds(30)));
        Check(provider.Cleanups == 0 && provider.Disposals == 0 && !input.TryGetValue(out _), "Failing cancellation released a live task or retained control qualification.");
        provider.Report(ConnectionState.Online);
        Check(session.State == ConnectionState.Offline && !input.TryGetValue(out _), "Connection readiness revived a terminal failed acquisition plan.");
        var stop = session.StopAsync(); provider.RunCleanupGate.TrySetResult();
        await Reject<AggregateException>(() => stop);
        Check(provider.Disposals == 1 && provider.Cleanups == 1 && provider.Active == 0, "Cancellation failure bypassed actual run/group cleanup.");
    }

    public static void MixedTypedGroupsAndSeparateAdmission() => MixedTypedGroupsAndSeparateAdmissionAsync().GetAwaiter().GetResult();
    private static async Task MixedTypedGroupsAndSeparateAdmissionAsync()
    {
        var provider = new Provider { CurrentLimits = new(2, 1, 3) };
        var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingRequests = 1 });
        var integer = session.Input<int>("Integer", "N0", TimeSpan.FromMinutes(1));
        var boolean = session.Input<bool>("Boolean", "Flag", TimeSpan.FromMinutes(1));
        var number = session.Input<float>("Number", "Float", TimeSpan.FromMinutes(1));
        var text = session.Input<string>("Text", "Text", TimeSpan.FromMinutes(1));
        var bad = session.Input<int>("Bad", "Bad", TimeSpan.FromMinutes(1));
        var slower = session.Input<int>("Slower", "N1", TimeSpan.FromMinutes(1), samplingInterval: TimeSpan.FromMilliseconds(50));
        int observed = -1;
        using var observation = integer.Observe().Subscribe(sample => { if (sample.IsGood) Volatile.Write(ref observed, sample.Value); });
        Check(ReferenceEquals(integer, session.Input<int>("Alias", "N0", TimeSpan.FromMinutes(1))), "Alias duplicated the native item.");
        Check(provider.Groups.IsEmpty, "Composition started native acquisition.");
        await session.StartAsync(); await session.WaitForReadyAsync();
        await Wait(() => provider.Groups.Count == 3 && integer.GetValueOrNull() == 7 && slower.GetValueOrNull() == 8
            && boolean.GetValueOrNull() == true && number.GetValueOrNull() == 12.5f && text.TryGetValue(out _) && Volatile.Read(ref observed) == 7);
        Check(provider.Groups.Sum(group => group.Count) == 6 && provider.Groups.All(group => group.Count <= 3), "Typed group partition lost items or exceeded the provider limit.");
        Check(text.GetValueOrThrow() == "OK" && !bad.TryGetValue(out _) && bad.ReadSnapshot().NativeStatusCode == 0x80AB0000,
            "Out-of-order/mixed-type publications lost item identity or status.");
        Check(session.ActiveAcquisitionGroupCount == 3 && session.ActiveSubscriptionCount == 6 && session.OutstandingCount == 1,
            "Shared input acquisition retained per-item owners.");
        int queries = provider.LimitQueries;
        Check(session.EffectiveLimits == provider.CurrentLimits && session.TryGetInputSamplingInterval("Slower", out var requested, out var effective)
            && requested == TimeSpan.FromMilliseconds(50) && effective == TimeSpan.FromMilliseconds(51), "Requested/revised sampling settings were lost.");
        Check(provider.LimitQueries == queries, "Diagnostic property invoked the provider.");
        Check((await session.ReadAsync<int>(new[] { "N9", "N8" }))[0].Value == 16, "Input groups exhausted request admission.");
        Check((await session.SubmitWrite<int>(new[] { "Write" }, new[] { 1 }).Completion)[0].Result.IsSuccess, "Input groups exhausted write admission.");
        await session.StopAsync();
        Check(provider.Active == 0 && provider.Cleanups == 3 && provider.Disposals == 1 && session.OutstandingCount == 0, "Shared acquisition was not joined.");
    }

    public static void RevisedLimitsRepartitionAfterCleanup() => RevisedLimitsRepartitionAfterCleanupAsync().GetAwaiter().GetResult();
    private static async Task RevisedLimitsRepartitionAfterCleanupAsync()
    {
        var provider = new Provider { CurrentLimits = new(4, 3, 4), CleanupGate = Gate() };
        var session = new NodeSession<string>(provider);
        var signals = Enumerable.Range(0, 8).Select(i => session.Input<int>("Input" + i, "N" + i, TimeSpan.FromMinutes(1))).ToArray();
        var output = session.Output<int>("Command", "Command");
        await session.StartAsync(); await session.WaitForReadyAsync(); await Wait(() => signals.All(signal => signal.GetValueOrNull() != null));
        var image = new TaskInputImage(); image.Bind(signals[0]); image.Capture();
        output.Stage(1);
        var oldGroups = provider.Groups.ToArray();
        provider.Report(ConnectionState.Reconnecting);
        Check(!image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero) && signals.All(signal => !signal.TryGetValue(out _)), "Recovery retained control eligibility.");
        provider.CurrentLimits = new(2, 1, 2);
        provider.Report(ConnectionState.Online); await session.WaitForReadyAsync();
        Check(session.TryGetInputSamplingInterval("Input0", out _, out var revised) && revised is null, "Recovered access reused old sampling metadata.");
        foreach (var group in oldGroups) group.Publish();
        Check(signals.All(signal => !signal.TryGetValue(out _)) && provider.Groups.Count == 2, "Late old-group callbacks bypassed the generation fence or cleanup was skipped.");
        provider.CleanupGate.TrySetResult();
        await Wait(() => provider.Groups.Count == 6 && signals.All(signal => signal.GetValueOrNull() != null));
        Check(!image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "Equal recovered values revived an old control capture.");
        await Reject<InvalidOperationException>(() => output.CommitAsync());
        Check(provider.Writes == 0 && session.EffectiveLimits.SubscriptionItems == 2, "Recovery replayed a staged output or ignored changed limits.");
        output.Stage(2); await output.CommitAsync();
        Check(provider.Writes == 1, "Fresh restaging did not restore explicit output admission.");
        await session.StopAsync();
        Check(provider.Cleanups == 6 && provider.Disposals == 1, "Replanned groups leaked ownership.");
    }

    public static void StrictOperationLimitsAndWriteOutcomes() => StrictOperationLimitsAndWriteOutcomesAsync().GetAwaiter().GetResult();
    private static async Task StrictOperationLimitsAndWriteOutcomesAsync()
    {
        var provider = new Provider { CurrentLimits = new(2, 3, 1) };
        await using var session = new NodeSession<string>(provider);
        await session.StartAsync(); await session.WaitForReadyAsync();
        await Reject<ArgumentOutOfRangeException>(() => session.ReadAsync<int>(new[] { "N0", "N1", "N2" }));
        await Reject<ArgumentOutOfRangeException>(() => session.SubmitWrite<int>(new[] { "A", "B", "C", "D" }, new[] { 1, 2, 3, 4 }).Completion);
        Check(provider.Reads == 0 && provider.Writes == 0, "Oversized explicit work was partially dispatched.");
        var outcomes = await session.SubmitWrite<int>(new[] { "A", "B", "C" }, new[] { 1, 2, 3 }).Completion;
        Check(outcomes[0].Outcome == OutputTransferOutcome.TransportSucceeded && outcomes[1].Outcome == OutputTransferOutcome.DeliveryUncertain
            && outcomes[2].Outcome == OutputTransferOutcome.NotAttempted && provider.Writes == 1, "Native per-item outcomes were collapsed/retried/split.");
        provider.CurrentLimits = new(1, 1, 1); provider.Report(ConnectionState.Online);
        await Reject<ArgumentOutOfRangeException>(() => session.ReadAsync<int>(new[] { "N0", "N1" }));
        Check(session.EffectiveLimits.ReadNodes == 1, "Online limit revision was not adopted.");
    }

    public static void KnownSizeAdmissionAndCallbackFailure() => KnownSizeAdmissionAndCallbackFailureAsync().GetAwaiter().GetResult();
    private static async Task KnownSizeAdmissionAndCallbackFailureAsync()
    {
        var provider = new Provider();
        var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumValueBytes = 8 });
        var text = session.Input<string>("Text", "Text", TimeSpan.FromMinutes(1));
        int copies = 0;
        var boundBytes = session.Output<byte[]>("BoundBytes", "BoundBytes", value => { copies++; return value.ToArray(); });
        Exception? observedError = null;
        using var observation = text.Observe().Subscribe(_ => { }, error => Volatile.Write(ref observedError, error));
        await session.StartAsync(); await session.WaitForReadyAsync(); await Wait(() => text.TryGetValue(out _));
        await Reject<InvalidDataException>(() => { boundBytes.Stage(new byte[100]); return Task.CompletedTask; });
        await Reject<InvalidDataException>(() => session.SubmitWrite<byte[]>(new[] { "Bytes" }, new[] { new byte[100] }, value => { copies++; return value.ToArray(); }).Completion);
        await Reject<InvalidDataException>(() => session.SubmitWrite<string>(new[] { "TextOut" }, new[] { "12345" }).Completion);
        Check(copies == 0 && provider.Writes == 0 && session.OutstandingRequestCount == 0, "Oversized known-size payload reached copying/dispatch or leaked admission.");
        provider.Oversized = true;
        foreach (var group in provider.Groups) group.Publish(); // Validation must not throw on a vendor callback thread.
        await Wait(() => session.InputCompletion.IsCompleted);
        await Reject<InvalidDataException>(() => session.InputCompletion);
        await Wait(() => Volatile.Read(ref observedError) is InvalidDataException);
        Check(!text.TryGetValue(out _), "Failed shared acquisition retained a healthy cache.");
        await Reject<InvalidDataException>(() => session.StopAsync());
        Check(provider.Disposals == 1 && provider.Active == 0, "Invalid callback bypassed group cleanup.");
    }

    public static void GroupCleanupFaultRemainsVisible() => GroupCleanupFaultRemainsVisibleAsync().GetAwaiter().GetResult();
    private static async Task GroupCleanupFaultRemainsVisibleAsync()
    {
        foreach (bool canceled in new[] { false, true })
        {
            var provider = new Provider { CleanupFault = !canceled, CleanupCanceled = canceled, CleanupGate = Gate() };
            var session = new NodeSession<string>(provider);
            var input = session.Input<int>("Input", "N0", TimeSpan.FromMinutes(1));
            await session.StartAsync(); await session.WaitForReadyAsync(); await Wait(() => input.TryGetValue(out _));
            var stop = session.StopAsync();
            await Reject<TimeoutException>(() => stop.WaitAsync(TimeSpan.FromMilliseconds(30)));
            Check(provider.Disposals == 0 && !input.TryGetValue(out _), "Canceled wait released a live native group.");
            provider.CleanupGate.TrySetResult();
            if (canceled) await Reject<OperationCanceledException>(() => stop); else await Reject<IOException>(() => stop);
            Check(provider.Disposals == 1 && session.State == ConnectionState.Disposed && session.OutstandingCount == 0, "Cleanup failure prevented final provider ownership release.");
            if (canceled) await Reject<OperationCanceledException>(() => session.StopAsync()); else await Reject<IOException>(() => session.StopAsync());
            Check(provider.Disposals == 1 && provider.Cleanups == 1, "Successful physical cleanup was repeated after a retained failure.");
        }
    }

    private sealed class PollProvider : INodeTransport<string>, INodeConnectionSource
    {
        public NodeCapabilities Capabilities => NodeCapabilities.Read;
        public int MaxBatchSize => 8;
        public NodeOperationLimits CurrentLimits = new(2, 1, 1);
        public NodeOperationLimits Limits => CurrentLimits;
        public event Action<ConnectionState>? ConnectionStateChanged;
        public readonly ConcurrentQueue<(Type Type, string[] Nodes)> Batches = new();
        public TaskCompletionSource? ReadGate;
        public bool ShortResponse;
        public int Active, Disposals;
        public void Report(ConnectionState state) => ConnectionStateChanged?.Invoke(state);
        public ValueTask OpenAsync(CancellationToken token) => ValueTask.CompletedTask;
        public async ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<string> nodes, CancellationToken token)
        {
            Interlocked.Increment(ref Active);
            try
            {
                Batches.Enqueue((typeof(T), nodes.ToArray()));
                if (ReadGate is not null) await ReadGate.Task;
                return ShortResponse ? Array.Empty<SignalSample<T>>() : nodes.ToArray().Select(node => Sample<T>(node)).ToArray();
            }
            finally { Interlocked.Decrement(ref Active); }
        }
        public ValueTask DisposeAsync()
        { Check(Active == 0, "Polling provider disposed before read completed."); Interlocked.Increment(ref Disposals); return ValueTask.CompletedTask; }
    }

    public static void PolledInputsUseTypedBoundedBatches() => PolledInputsUseTypedBoundedBatchesAsync().GetAwaiter().GetResult();
    private static async Task PolledInputsUseTypedBoundedBatchesAsync()
    {
        var provider = new PollProvider();
        var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingRequests = 1 });
        await Reject<NotSupportedException>(() => { session.Input<int>("MissingInterval", "N9", TimeSpan.FromMinutes(1)); return Task.CompletedTask; });
        await Reject<ArgumentOutOfRangeException>(() => { session.Input<int>("BusyLoop", "N9", TimeSpan.FromMinutes(1), samplingInterval: TimeSpan.FromTicks(1)); return Task.CompletedTask; });
        var ints = Enumerable.Range(0, 3).Select(i => session.Input<int>("Input" + i, "N" + i, TimeSpan.FromMinutes(1), samplingInterval: TimeSpan.FromHours(1))).ToArray();
        var flag = session.Input<bool>("Flag", "Flag", TimeSpan.FromMinutes(1), samplingInterval: TimeSpan.FromHours(1));
        var bad = session.Input<int>("Bad", "Bad", TimeSpan.FromMinutes(1), samplingInterval: TimeSpan.FromHours(1));
        await session.StartAsync(); await session.WaitForReadyAsync();
        await Wait(() => ints.All(signal => signal.GetValueOrNull() != null) && flag.GetValueOrNull() == true && bad.ReadSnapshot().Quality == SignalQuality.InvalidData);
        Check(provider.Batches.Count == 3 && provider.Batches.All(batch => batch.Nodes.Length <= 2), "Polling did not partition typed inputs under read limits.");
        Check(ints[2].GetValueOrThrow() == 9 && bad.ReadSnapshot().NativeStatusCode == 0x80AB0000, "Polled result association/status changed across a partition.");
        Check(session.ActiveAcquisitionGroupCount == 3 && session.ActiveSubscriptionCount == 5 && session.OutstandingRequestCount == 0, "Polling consumed per-item tasks or request admission.");
        Check((await session.ReadAsync<int>(new[] { "N9" }))[0].Value == 16, "Enrolled polling starved explicit read admission.");
        await session.StopAsync(); Check(provider.Disposals == 1, "Polled acquisition did not stop.");
    }

    public static void RecoveryJoinsLatePollBeforeReplanning() => RecoveryJoinsLatePollBeforeReplanningAsync().GetAwaiter().GetResult();
    private static async Task RecoveryJoinsLatePollBeforeReplanningAsync()
    {
        var provider = new PollProvider { ReadGate = Gate() };
        var session = new NodeSession<string>(provider);
        var ints = Enumerable.Range(0, 4).Select(i => session.Input<int>("Input" + i, "N" + i, TimeSpan.FromMinutes(1), samplingInterval: TimeSpan.FromHours(1))).ToArray();
        await session.StartAsync(); await session.WaitForReadyAsync(); await Wait(() => provider.Active == 1);
        provider.Report(ConnectionState.Reconnecting); provider.CurrentLimits = new(1, 1, 1); provider.Report(ConnectionState.Online);
        await session.WaitForReadyAsync();
        Check(provider.Batches.Count == 1 && ints.All(input => !input.TryGetValue(out _)), "Replanning bypassed a still-owned old poll.");
        provider.ReadGate.TrySetResult();
        await Wait(() => ints.All(input => input.GetValueOrNull() != null));
        Check(provider.Batches.Count == 5 && provider.Batches.Skip(1).All(batch => batch.Nodes.Length == 1), "Canceled old-generation batches were dispatched or new read limits were ignored.");
        await session.StopAsync(); Check(provider.Disposals == 1, "Late polling owner leaked.");
    }

    public static void MalformedPollFailsThePlan() => MalformedPollFailsThePlanAsync().GetAwaiter().GetResult();
    private static async Task MalformedPollFailsThePlanAsync()
    {
        var provider = new PollProvider { ShortResponse = true };
        var session = new NodeSession<string>(provider);
        var input = session.Input<int>("Input", "N0", TimeSpan.FromMinutes(1), samplingInterval: TimeSpan.FromHours(1));
        await session.StartAsync(); await session.WaitForReadyAsync(); await Wait(() => session.InputCompletion.IsCompleted && provider.Batches.Count != 0);
        await Reject<InvalidDataException>(() => session.InputCompletion);
        Check(!input.TryGetValue(out _), "Malformed native read manufactured a healthy default.");
        await Reject<InvalidDataException>(() => session.StopAsync());
        Check(provider.Disposals == 1, "Malformed polling response leaked provider ownership.");
    }

    public static void InvalidEffectiveLimitsFailClosed() => InvalidEffectiveLimitsFailClosedAsync().GetAwaiter().GetResult();
    private static async Task InvalidEffectiveLimitsFailClosedAsync()
    {
        var provider = new Provider { CurrentLimits = new(0, 1, 1) };
        var session = new NodeSession<string>(provider);
        await session.StartAsync(); await Reject<InvalidDataException>(() => session.WaitForReadyAsync()); await session.StopAsync();
        Check(session.State == ConnectionState.Disposed && provider.Disposals == 1, "Invalid initial limits leaked access/ownership.");
        provider = new Provider(); session = new NodeSession<string>(provider);
        await session.StartAsync(); await session.WaitForReadyAsync();
        provider.CurrentLimits = new(1, 1, 10001);
        await Reject<InvalidDataException>(() => { provider.Report(ConnectionState.Online); return Task.CompletedTask; });
        Check(session.State == ConnectionState.Offline, "Invalid recovered limits retained ready access.");
        await Reject<InvalidOperationException>(() => session.ReadAsync<int>(new[] { "N0" }));
        await session.StopAsync();
    }

    public static void MeasureGroupedNativeScale()
    {
        foreach (bool shared in new[] { false, true })
        foreach (int count in new[] { 100, 1000, 10000 })
        {
            // Shared path: four groups at every scale; include cache binding in the allocated/setup total.
            var provider = new Provider();
            var watch = Stopwatch.StartNew(); long allocated = GC.GetTotalAllocatedBytes(true);
            INodeTransport<string> transport = shared ? provider : new StreamProvider();
            var session = new NodeSession<string>(transport, new NodeSessionOptions { MaximumOutstandingRequests = 1, MaximumBatchSize = Math.Max(1, count / 4), MaximumSubscriptionItems = count });
            var signals = Enumerable.Range(0, count).Select(i => session.Input<int>("Input" + i, "N" + i, TimeSpan.FromMinutes(1))).ToArray();
            session.StartAsync().GetAwaiter().GetResult(); session.WaitForReadyAsync().GetAwaiter().GetResult();
            Wait(() => signals.All(signal => signal.TryGetValue(out _))).GetAwaiter().GetResult();
            watch.Stop();
            long bytes = GC.GetTotalAllocatedBytes(true) - allocated;
            Console.WriteLine(System.Text.Json.JsonSerializer.Serialize(new { Shared = shared, Signals = count,
                SetupMilliseconds = watch.Elapsed.TotalMilliseconds, ManagedAllocatedBytes = bytes,
                Groups = session.ActiveAcquisitionGroupCount, RetainedOwners = session.OutstandingCount,
                Scope = "Host-only composition through first samples; allocated bytes, not retained heap or a timing guarantee." }));
            session.StopAsync().GetAwaiter().GetResult();
        }
    }

    private sealed class StreamProvider : INodeTransport<string>
    {
        public NodeCapabilities Capabilities => NodeCapabilities.Subscribe;
        public int MaxBatchSize => 10000;
        public ValueTask OpenAsync(CancellationToken token) => ValueTask.CompletedTask;
        public async IAsyncEnumerable<SignalSample<T>> ObserveAsync<T>(string node, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken token)
        { yield return Sample<T>(node); await Task.Delay(Timeout.Infinite, token); }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
