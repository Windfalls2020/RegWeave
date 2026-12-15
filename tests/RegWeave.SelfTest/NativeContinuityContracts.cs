using System.Collections.Concurrent;
using System.Reactive.Linq;
using RegWeave.Core;
using RegWeave.Runtime;

internal static class NativeContinuityContracts
{
    private static readonly DateTimeOffset Origin = new(2026, 11, 13, 0, 0, 0, TimeSpan.Zero);
    private static TaskCompletionSource Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static void Check(bool value, string message) { if (!value) throw new Exception(message); }
    private static async Task Wait(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition()) await Task.Delay(1, deadline.Token);
    }
    private static void Reject(Action action)
    {
        try { action(); } catch (ArgumentException) { return; }
        throw new Exception("Invalid continuity contract accepted.");
    }
    private static SignalSample<int> Value(int value, ulong sequence, ulong epoch = 1, SignalUpdateKind kind = SignalUpdateKind.Value) =>
        SignalSample<int>.FromReadBack(value, Origin, TimeSpan.Zero, 123).WithSourceMetadata(Origin.AddHours(-1), Origin, 0x80ABCDEF)
            .WithContinuity(kind, epoch, sequence);
    private static SignalSample<int> Verify(ulong sequence, ulong epoch = 1) =>
        SignalSample<int>.VerifiedUnchanged(Origin.AddMinutes(1), TimeSpan.Zero, 999)
            .WithSourceMetadata(null, Origin.AddMinutes(1), 7).WithContinuity(SignalUpdateKind.VerifiedUnchanged, epoch, sequence);

    private sealed class Clock : TimeProvider
    {
        private long _ticks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => Interlocked.Read(ref _ticks);
        public void Advance(int milliseconds) => Interlocked.Add(ref _ticks, TimeSpan.FromMilliseconds(milliseconds).Ticks);
    }

    private sealed class Feed : IAsyncDisposable
    {
        public readonly Clock Clock = new();
        private readonly TaskCompletionSource<Action<SignalSample<int>>> _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly SubscriptionSignal<int> Signal;
        public Action<SignalSample<int>> Publish = null!;
        public Feed() => Signal = SubscriptionSignal<int>.FromCallback("Position", async (publish, token) =>
        {
            _ready.TrySetResult(publish);
            await Task.Delay(Timeout.Infinite, token);
        }, TimeSpan.FromSeconds(1), Clock);
        public async Task Start() { Signal.Start(); Publish = await _ready.Task.WaitAsync(TimeSpan.FromSeconds(10)); }
        public ValueTask DisposeAsync() => Signal.DisposeAsync();
    }

    public static void MetadataValidationAndPropagation() => MetadataValidationAndPropagationAsync().GetAwaiter().GetResult();
    private static async Task MetadataValidationAndPropagationAsync()
    {
        Reject(() => Value(7, 1).WithContinuity(SignalUpdateKind.Value, 0, 1));
        Reject(() => Value(7, 1).WithContinuity(SignalUpdateKind.Value, 1));
        Reject(() => Value(7, 1).WithContinuity((SignalUpdateKind)128));
        Reject(() => Verify(1).WithContinuity(SignalUpdateKind.VerifiedUnchanged | SignalUpdateKind.Resynchronized, 1, 1));
        Check(!Value(7, 1, kind: SignalUpdateKind.Replay).IsGood && !Value(7, 1, kind: SignalUpdateKind.DataLoss).IsGood,
            "A raw replay/loss sample was qualified merely because native quality was Good.");
        await using var feed = new Feed(); await feed.Start();
        feed.Publish(Value(7, 88).WithSourceMetadata(Origin.AddDays(-1), Origin, uint.MaxValue));
        var mapped = feed.Signal.Map(value => value * 2);
        var image = new TaskInputImage(feed.Clock); var captured = image.Bind(mapped); image.Capture();
        var sample = captured.Sample;
        Check(sample.Value == 14 && sample.Version == 1 && sample.SourceEpoch == 1 && sample.SourceSequence == 88
            && (sample.UpdateKind & SignalUpdateKind.Initial) != 0 && sample.NativeStatusCode == uint.MaxValue
            && sample.SourceTimestamp == Origin.AddDays(-1), "Projection/capture lost continuity or confused provider sequence with local version.");
        var received = new TaskCompletionSource<SignalSample<int>>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var observation = mapped.Observe().Subscribe(value => received.TrySetResult(value));
        var observed = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));
        Check(observed.SourceEpoch == sample.SourceEpoch && observed.SourceSequence == sample.SourceSequence
            && observed.UpdateKind == sample.UpdateKind && observed.NativeStatusCode == sample.NativeStatusCode,
            "Observer delivery stripped source evidence.");
    }

    public static void QuietVerificationAndExpiryFence() => QuietVerificationAndExpiryFenceAsync().GetAwaiter().GetResult();
    private static async Task QuietVerificationAndExpiryFenceAsync()
    {
        await using var feed = new Feed(); await feed.Start(); feed.Publish(Value(7, 5));
        var image = new TaskInputImage(feed.Clock); image.Bind(feed.Signal); image.Capture();
        feed.Clock.Advance(1100);
        Check(feed.Signal.GetValueOrNull() is null && !image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero),
            "Reading/holding a quiet input or a long application age budget bypassed source freshness.");
        feed.Publish(Verify(5));
        var current = feed.Signal.ReadSnapshot();
        Check(current.IsGood && current.Value == 7 && current.Age == TimeSpan.Zero && current.SourceTimestamp == Origin.AddHours(-1)
            && current.UpdatedAt == Origin.AddMinutes(1) && current.ServerTimestamp == Origin.AddMinutes(1)
            && current.UpdateKind == SignalUpdateKind.VerifiedUnchanged && current.Version == 2,
            "Item verification changed its value/value timestamp or failed to refresh verified age.");
        Check(!image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "A fresh proof revived a capture made before source expiry.");
        image.Capture(); Check(image.IsQualified(TimeSpan.FromSeconds(1), TimeSpan.Zero), "Fresh capture could not consume verified-unchanged state.");
        feed.Clock.Advance(900); feed.Publish(Verify(5)); feed.Clock.Advance(900);
        Check(feed.Signal.GetValueOrNull() == 7, "Repeated current-item verification did not support a quiet healthy source.");
        feed.Clock.Advance(101); Check(feed.Signal.GetValueOrNull() is null, "Verification gave indefinite freshness.");
    }

    public static void BaselineAndReplayRequireRealData() => BaselineAndReplayRequireRealDataAsync().GetAwaiter().GetResult();
    private static async Task BaselineAndReplayRequireRealDataAsync()
    {
        await using var feed = new Feed(); await feed.Start();
        feed.Publish(Verify(5)); Check(!feed.Signal.TryGetValue(out _), "Verification fabricated the initial value.");
        feed.Publish(Value(7, 5)); Check(feed.Signal.GetValueOrNull() == 7, "Rejected initial verification consumed the source position.");
        feed.Publish(Value(99, 4, kind: SignalUpdateKind.Replay));
        Check(!feed.Signal.TryGetValue(out _) && feed.Signal.ReadSnapshot().Value == 7, "Replay replaced a current value or refreshed eligibility.");
        feed.Publish(Verify(5)); Check(!feed.Signal.TryGetValue(out _), "Verification recovered historical replay without fresh data.");
        feed.Publish(Value(7, 5, kind: SignalUpdateKind.Resynchronized)); Check(feed.Signal.GetValueOrNull() == 7, "Fresh explicit baseline did not recover replay quarantine.");
        await using var initial = new Feed(); await initial.Start(); initial.Publish(Value(7, 1, kind: SignalUpdateKind.Replay));
        Check(!initial.Signal.TryGetValue(out _), "Initial replay was treated as a current baseline.");
        initial.Publish(Value(7, 1, kind: SignalUpdateKind.Resynchronized)); Check(initial.Signal.GetValueOrNull() == 7, "Initial replay could not be resynchronized.");
        await initial.Signal.StopAsync();
        await using var source = SubscriptionSignal<int>.FromCallback("Restart", async (publish, token) =>
        {
            publish(Value(7, 1));
            await Task.Delay(Timeout.Infinite, token);
        }, TimeSpan.FromSeconds(1));
        source.Start(); await Wait(() => source.TryGetValue(out _)); await source.StopAsync();
        source.Start(); await Wait(() => source.TryGetValue(out _));
        Check((source.ReadSnapshot().UpdateKind & SignalUpdateKind.Resynchronized) != 0, "Standalone acquisition restart was not marked as a fresh baseline.");
    }

    public static void DuplicateReorderedAndRollover() => DuplicateReorderedAndRolloverAsync().GetAwaiter().GetResult();
    private static async Task DuplicateReorderedAndRolloverAsync()
    {
        await using var feed = new Feed(); await feed.Start(); feed.Publish(Value(7, ulong.MaxValue - 1));
        feed.Publish(Value(8, ulong.MaxValue)); feed.Publish(Value(9, 0));
        var good = feed.Signal.ReadSnapshot();
        Check(good.IsGood && good.Value == 9 && good.Version == 3 && good.SourceSequence == 0, "Unsigned source rollover was misclassified as loss/reordering.");
        feed.Clock.Advance(900);
        feed.Publish(Value(99, 0)); feed.Publish(Value(99, ulong.MaxValue));
        Check(feed.Signal.ReadSnapshot().Version == good.Version && feed.Signal.GetValueOrNull() == 9, "Duplicate/reordered values overwrote the current cache.");
        feed.Clock.Advance(101); Check(!feed.Signal.TryGetValue(out _), "Duplicate/reordered messages refreshed age.");
        feed.Publish(Value(10, 1)); Check(feed.Signal.GetValueOrNull() == 10, "Contiguous update after rollover did not recover source freshness.");
    }

    public static void GapsAndProducerOverflowRequireResync() => GapsAndProducerOverflowRequireResyncAsync().GetAwaiter().GetResult();
    private static async Task GapsAndProducerOverflowRequireResyncAsync()
    {
        await using var feed = new Feed(); await feed.Start(); feed.Publish(Value(7, 1));
        var image = new TaskInputImage(feed.Clock); image.Bind(feed.Signal); image.Capture();
        feed.Publish(Value(8, 3)); var gap = feed.Signal.ReadSnapshot();
        Check(!gap.IsGood && gap.Value == 8 && gap.Quality == SignalQuality.Uncertain && (gap.UpdateKind & SignalUpdateKind.DataLoss) != 0,
            "Missing source update was silently accepted as a complete stream.");
        feed.Publish(Value(9, 4)); feed.Publish(Verify(4)); Check(!feed.Signal.TryGetValue(out _), "Normal data/verification cleared a known loss latch.");
        feed.Publish(Value(7, 4, kind: SignalUpdateKind.Resynchronized));
        Check(feed.Signal.GetValueOrNull() == 7 && !image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "Equal resynchronized data revived a pre-loss capture.");
        feed.Publish(SignalSample<int>.Unavailable(SignalQuality.Uncertain).WithContinuity(SignalUpdateKind.DataLoss));
        Check(!feed.Signal.TryGetValue(out _), "Producer queue overflow without a position was ignored.");
        feed.Publish(Value(7, 5, kind: SignalUpdateKind.Resynchronized)); Check(feed.Signal.GetValueOrNull() == 7, "Producer loss did not recover from explicit current data.");
        feed.Publish(Value(7, 8, kind: SignalUpdateKind.Resynchronized));
        var resynced = feed.Signal.ReadSnapshot();
        Check(resynced.IsGood && (resynced.UpdateKind & (SignalUpdateKind.DataLoss | SignalUpdateKind.Resynchronized))
            == (SignalUpdateKind.DataLoss | SignalUpdateKind.Resynchronized), "A fresh complete resync hid the preceding known gap.");
        image.Capture(); feed.Publish(Value(7, 9, kind: SignalUpdateKind.Resynchronized));
        Check(!image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "An explicit new baseline revived a capture without a preceding loss notification.");
    }

    public static void SourceRestartAndSchemaChanges() => SourceRestartAndSchemaChangesAsync().GetAwaiter().GetResult();
    private static async Task SourceRestartAndSchemaChangesAsync()
    {
        await using var feed = new Feed(); await feed.Start(); feed.Publish(Value(7, 100));
        feed.Publish(Value(8, 1, epoch: 2)); Check(!feed.Signal.TryGetValue(out _), "A producer restart silently reused previous eligibility.");
        feed.Publish(Value(8, 1, epoch: 2, kind: SignalUpdateKind.Resynchronized)); Check(feed.Signal.GetValueOrNull() == 8, "New source epoch could not establish a baseline.");
        feed.Publish(Value(99, 101, epoch: 1, kind: SignalUpdateKind.Resynchronized)); Check(feed.Signal.GetValueOrNull() == 8, "A retired producer epoch re-entered the cache.");
        feed.Publish(Value(99, 101, epoch: 1, kind: SignalUpdateKind.Replay)); Check(feed.Signal.GetValueOrNull() == 8, "Retired replay poisoned the current producer's cache.");
        feed.Publish(Value(9, 2, epoch: 2, kind: SignalUpdateKind.SchemaChanged));
        Check(!feed.Signal.TryGetValue(out _) && (feed.Signal.ReadSnapshot().UpdateKind & SignalUpdateKind.SchemaChanged) != 0, "Schema change retained normal control eligibility.");
        feed.Publish(Verify(2, 2)); Check(!feed.Signal.TryGetValue(out _), "Verification substituted for schema validation/resynchronization.");
        feed.Publish(Value(9, 2, epoch: 2, kind: SignalUpdateKind.Resynchronized)); Check(feed.Signal.GetValueOrNull() == 9, "Revalidated schema could not resume.");
        feed.Publish(Value(99, 3).WithContinuity(SignalUpdateKind.Value)); Check(feed.Signal.GetValueOrNull() == 9, "Positioned source silently abandoned ordering.");
        feed.Publish(SignalSample<int>.Unavailable(SignalQuality.Disconnected)); Check(!feed.Signal.TryGetValue(out _), "Position-free disconnection status was ignored.");
    }

    private sealed class Provider : INodeTransport<string>, INodeSubscriptionTransport<string>, INodeConnectionSource
    {
        public NodeCapabilities Capabilities => NodeCapabilities.Subscribe | NodeCapabilities.Write;
        public int MaxBatchSize => 8;
        public event Action<ConnectionState>? ConnectionStateChanged;
        public readonly ConcurrentQueue<Group> Groups = new();
        public readonly TaskCompletionSource Cleanup = Gate();
        public TaskCompletionSource? WriteGate;
        public int Writes, Cleanups;
        public bool HoldCleanup;
        public ValueTask OpenAsync(CancellationToken token) => ValueTask.CompletedTask;
        public void Report(ConnectionState state) => ConnectionStateChanged?.Invoke(state);
        public INodeSubscription<string> CreateSubscription(TimeSpan interval) { var group = new Group(this); Groups.Enqueue(group); return group; }
        public async ValueTask<NodeWriteResult[]> WriteAsync<T>(ReadOnlyMemory<string> nodes, ReadOnlyMemory<T> values, CancellationToken token)
        {
            Interlocked.Increment(ref Writes); if (WriteGate is not null) await WriteGate.Task;
            return nodes.ToArray().Select(_ => new NodeWriteResult(OutputTransferOutcome.TransportSucceeded, IoResult.Ok(1))).ToArray();
        }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        internal sealed class Group(Provider owner) : INodeSubscription<string>
        {
            public Action<SignalSample<int>> Publish = null!;
            public void Add<T>(string node, Action<SignalSample<T>> publish) => Publish = (Action<SignalSample<int>>)(object)publish;
            public async Task RunAsync(Action<TimeSpan> revised, CancellationToken token)
            { revised(TimeSpan.FromMilliseconds(20)); Publish(Value(7, 1)); await Task.Delay(Timeout.Infinite, token); }
            public async ValueTask DisposeAsync() { if (owner.HoldCleanup) await owner.Cleanup.Task; Interlocked.Increment(ref owner.Cleanups); }
        }
    }

    public static void ConnectionLossNotifiesBeforeSlowCleanup() => ConnectionLossNotifiesBeforeSlowCleanupAsync().GetAwaiter().GetResult();
    private static async Task ConnectionLossNotifiesBeforeSlowCleanupAsync()
    {
        var provider = new Provider { HoldCleanup = true };
        await using var session = new NodeSession<string>(provider);
        var input = session.Input<int>("Input", "Native.Input", TimeSpan.FromMinutes(1));
        var states = new ConcurrentQueue<SignalQuality>(); using var observation = input.ObserveUpdates(16).Subscribe(sample => states.Enqueue(sample.Quality));
        await session.StartAsync(); await session.WaitForReadyAsync(); await Wait(() => input.TryGetValue(out _));
        provider.Report(ConnectionState.Reconnecting);
        await Wait(() => states.Contains(SignalQuality.Disconnected));
        Check(provider.Cleanups == 0 && !input.TryGetValue(out _), "UI/control invalidation waited for native cleanup.");
        provider.Report(ConnectionState.Online); await session.WaitForReadyAsync();
        provider.Groups.Single().Publish(Verify(1)); Check(!input.TryGetValue(out _), "Old registration verification refreshed recovered access.");
        provider.Cleanup.TrySetResult();
        await Wait(() => provider.Groups.Count == 2 && input.TryGetValue(out _));
        Check((input.ReadSnapshot().UpdateKind & SignalUpdateKind.Resynchronized) != 0, "Recovered input did not distinguish fresh resynchronization.");
    }

    public static void SharedVerificationAndQueuedDecisionFence() => SharedVerificationAndQueuedDecisionFenceAsync().GetAwaiter().GetResult();
    private static async Task SharedVerificationAndQueuedDecisionFenceAsync()
    {
        var provider = new Provider { WriteGate = Gate() };
        await using var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingRequests = 3 });
        var clock = new Clock();
        var input = session.Input<int>("Input", "Native.Input", TimeSpan.FromSeconds(1), clock);
        var output = session.Output<int>("Output", "Native.Output");
        await session.StartAsync(); await session.WaitForReadyAsync(); await Wait(() => input.TryGetValue(out _));
        var group = provider.Groups.Single();
        clock.Advance(900); group.Publish(Verify(1)); clock.Advance(900);
        Check(input.GetValueOrNull() == 7 && provider.Groups.Count == 1, "Shared item verification duplicated acquisition or failed to refresh the same cache.");
        var image = new TaskInputImage(clock); image.Bind(input); image.CaptureFor(output);
        image.StageDecision(output, 2, TimeSpan.FromSeconds(1), TimeSpan.Zero);
        var blocker = session.SubmitWrite<int>(new[] { "Blocker" }, new[] { 1 }); await Wait(() => provider.Writes == 1);
        var queued = output.CommitAsync(); await Wait(() => session.OutstandingRequestCount == 2);
        group.Publish(Value(7, 3)); group.Publish(Value(7, 3, kind: SignalUpdateKind.Resynchronized));
        provider.WriteGate.TrySetResult(); await blocker.Completion;
        Check((await queued).Outcome == OutputTransferOutcome.NotAttempted && provider.Writes == 1,
            "A pre-gap queued decision reached the provider after equal-value resynchronization.");
        image.CaptureFor(output); image.StageDecision(output, 3, TimeSpan.FromSeconds(1), TimeSpan.Zero);
        Check((await output.CommitAsync()).Outcome == OutputTransferOutcome.TransportSucceeded && provider.Writes == 2, "Fresh post-gap decision could not dispatch.");
    }

    public static void LocalCoalescingAndOrderedOverflowAreDifferent() => LocalCoalescingAndOrderedOverflowAreDifferentAsync().GetAwaiter().GetResult();
    private static async Task LocalCoalescingAndOrderedOverflowAreDifferentAsync()
    {
        await using var feed = new Feed(); await feed.Start(); feed.Publish(Value(7, 1));
        var entered = Gate(); var release = Gate();
        var latest = new ConcurrentQueue<SignalSample<int>>();
        using var observer = feed.Signal.Observe().Subscribe(sample =>
        {
            latest.Enqueue(sample);
            if (entered.TrySetResult()) release.Task.GetAwaiter().GetResult();
        });
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        try { feed.Publish(Value(8, 2)); feed.Publish(Value(9, 3)); feed.Publish(Value(10, 4)); }
        finally { release.TrySetResult(); }
        await Wait(() => latest.Any(sample => sample.HasValue && sample.Value == 10));
        var last = latest.Last();
        Check((last.UpdateKind & SignalUpdateKind.Coalesced) != 0 && (last.UpdateKind & SignalUpdateKind.DataLoss) == 0
            && feed.Signal.GetValueOrNull() == 10 && (feed.Signal.ReadSnapshot().UpdateKind & SignalUpdateKind.Coalesced) == 0,
            "Local UI coalescing was hidden, treated as producer loss, or mutated the source cache.");

        var orderedEntered = Gate(); var orderedRelease = Gate();
        var error = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var ordered = feed.Signal.ObserveUpdates(1).Subscribe(_ =>
        { if (orderedEntered.TrySetResult()) orderedRelease.Task.GetAwaiter().GetResult(); }, fault => error.TrySetResult(fault));
        await orderedEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        try { feed.Publish(Value(11, 5)); feed.Publish(Value(12, 6)); }
        finally { orderedRelease.TrySetResult(); }
        Check(await error.Task.WaitAsync(TimeSpan.FromSeconds(10)) is InvalidOperationException && feed.Signal.GetValueOrNull() == 12,
            "Ordered observer overflow was silently coalesced or poisoned control acquisition.");
    }

    public static void WarmContinuityReadsDoNotAllocate() => WarmContinuityReadsDoNotAllocateAsync().GetAwaiter().GetResult();
    private static async Task WarmContinuityReadsDoNotAllocateAsync()
    {
        await using var feed = new Feed(); await feed.Start(); feed.Publish(Value(7, 1)); feed.Publish(Verify(1));
        var mapped = feed.Signal.Map(value => value * 2);
        var image = new TaskInputImage(feed.Clock); image.Bind(mapped);
        for (int i = 0; i < 10000; i++) { image.Capture(); mapped.TryGetValue(out _); }
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10000; i++) { image.Capture(); mapped.TryGetValue(out _); }
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Check(allocated == 0 && image.IsQualified(TimeSpan.FromSeconds(1), TimeSpan.Zero), $"Warm continuity capture/read allocated {allocated} bytes.");
    }
}
