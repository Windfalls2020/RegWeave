using System.Runtime.CompilerServices;
using System.Threading.Channels;
using RegWeave.Core;
using RegWeave.Runtime;

internal static class SubscriptionSignalContracts
{
    private sealed class Clock : TimeProvider
    {
        public long Ticks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => Interlocked.Read(ref Ticks);
    }

    private static void Check(bool condition, string message)
    { if (!condition) throw new Exception(message); }
    private static async Task Wait(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!condition()) await Task.Delay(1, deadline.Token);
    }
    private static async Task Throws<T>(Func<Task> action) where T : Exception
    {
        try { await action(); } catch (T) { return; }
        throw new Exception($"Expected {typeof(T).Name}.");
    }
    private static void Reject(Action action)
    {
        try { action(); } catch (ArgumentException) { return; }
        throw new Exception("Invalid subscription configuration accepted.");
    }

    public static void PublicationAndFreshness() => PublicationAndFreshnessAsync().GetAwaiter().GetResult();
    private static async Task PublicationAndFreshnessAsync()
    {
        var updates = Channel.CreateBounded<SignalSample<int>>(1);
        var clock = new Clock();
        var context = Guid.NewGuid();
        var now = DateTimeOffset.UtcNow;
        await using var signal = new SubscriptionSignal<int>("Speed", token => updates.Reader.ReadAllAsync(token), TimeSpan.FromSeconds(2), clock, context);
        Check(!signal.TryRead(out var initial) && initial.Quality == SignalQuality.Uninitialized, "Initial state fabricated a value.");
        signal.Start();
        int decodes = 0;
        var doubled = signal.Map(value => { Interlocked.Increment(ref decodes); return value * 2; });
        await updates.Writer.WriteAsync(SignalSample<int>.FromReadBack(7, now, TimeSpan.FromSeconds(1), 123)
            .WithSourceMetadata(now.AddMinutes(-1), now.AddSeconds(-1), 55));
        await Wait(() => signal.TryRead(out var sample) && sample.IsGood);
        signal.TryRead(out var good);
        Check(good.Version == 1 && good.SourceTimestamp == now.AddMinutes(-1) && good.ServerTimestamp == now.AddSeconds(-1)
            && good.NativeStatusCode == 55 && signal.EndpointInstanceId == context, "Native metadata or local publication identity lost.");
        Check(doubled.GetValueOrThrow() == 14, "Initial projection failed.");
        Parallel.For(0, 1000, _ => Check(doubled.GetValueOrThrow() == 14, "Torn concurrent read."));
        Check(decodes == 1, "Same publication was decoded repeatedly.");
        Interlocked.Add(ref clock.Ticks, TimeSpan.FromSeconds(2).Ticks);
        Check(signal.TryRead(out var stale) && stale.Quality == SignalQuality.Stale && stale.Age == TimeSpan.FromSeconds(3)
            && doubled.GetValueOrNull() is null, "Reading refreshed source freshness.");
        await updates.Writer.WriteAsync(SignalSample<int>.Unavailable(SignalQuality.InvalidData).WithSourceMetadata(null, nativeStatusCode: 999));
        await Wait(() => { signal.TryRead(out var sample); return sample.Quality == SignalQuality.InvalidData; });
        Check(!signal.TryRead(out var invalid) && invalid.NativeStatusCode == 999, "Bad node became a default value.");
        await updates.Writer.WriteAsync(SignalSample<int>.FromReadBack(8, now, TimeSpan.Zero, 1));
        await Wait(() => signal.TryRead(out var sample) && sample.IsGood && sample.Value == 8);
        Check(doubled.GetValueOrThrow() == 16, "Provider version reuse hid a new local publication.");
        await signal.StopAsync();
        Check(signal.TryRead(out var stopped) && stopped.Quality == SignalQuality.Disconnected, "Stopped subscription remained healthy.");
        signal.Start();
        Check(!signal.TryRead(out _), "Restart exposed previous-run data.");
        await updates.Writer.WriteAsync(SignalSample<int>.FromReadBack(9, now, TimeSpan.Zero, 1));
        await Wait(() => signal.TryRead(out var sample) && sample.IsGood);
        signal.TryRead(out var restarted);
        Check(restarted.Version > stopped.Version && doubled.GetValueOrThrow() == 18, "Restart reused a local version.");
        for (int i = 0; i < 100; i++) signal.TryRead(out _);
        long allocated = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10000; i++) signal.TryRead(out _);
        long readAllocations = GC.GetAllocatedBytesForCurrentThread() - allocated;
        Check(readAllocations == 0, $"Scalar subscription reads allocated {readAllocations} bytes.");
    }

    public static void CallbackGenerationIsolation() => CallbackGenerationIsolationAsync().GetAwaiter().GetResult();
    private static async Task CallbackGenerationIsolationAsync()
    {
        var registrations = Channel.CreateUnbounded<Action<SignalSample<int>>>();
        await using var signal = SubscriptionSignal<int>.FromCallback("Robot.Position", async (publish, token) =>
        {
            await registrations.Writer.WriteAsync(publish, token);
            await Task.Delay(Timeout.Infinite, token);
        }, TimeSpan.FromMinutes(1));
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var oldSample = SignalSample<int>.FromReadBack(17, DateTimeOffset.UtcNow, TimeSpan.Zero, 1);
        signal.Start();
        var previous = await registrations.Reader.ReadAsync(deadline.Token);
        previous(oldSample);
        Check(signal.GetValueOrThrow() == 17, "Initial native callback failed.");
        await signal.StopAsync(deadline.Token);
        signal.Start();
        var current = await registrations.Reader.ReadAsync(deadline.Token);
        previous(oldSample);
        Check(!signal.TryRead(out _), "Old callback qualified an empty new session.");
        current(SignalSample<int>.FromReadBack(29, DateTimeOffset.UtcNow, TimeSpan.Zero, 1));
        signal.TryRead(out var fresh);
        previous(oldSample);
        Check(signal.TryRead(out var remaining) && remaining.IsGood && remaining.Value == 29
            && remaining.Version == fresh.Version, "Old callback replaced fresh data.");
    }

    public static void OwnershipAndCancellation() => OwnershipAndCancellationAsync().GetAwaiter().GetResult();
    private static async Task OwnershipAndCancellationAsync()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int cleanup = 0;
        async IAsyncEnumerable<SignalSample<int>> Blocked([EnumeratorCancellation] CancellationToken token)
        {
            try
            {
                entered.TrySetResult();
                await release.Task; // Deliberately non-cooperative provider.
                yield return SignalSample<int>.FromReadBack(99, DateTimeOffset.UtcNow, TimeSpan.Zero, 1);
            }
            finally { Interlocked.Increment(ref cleanup); }
        }
        var signal = new SubscriptionSignal<int>("Blocked", Blocked, TimeSpan.FromSeconds(1));
        signal.Start(); await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var canceled = new CancellationTokenSource(); canceled.Cancel();
        await Throws<OperationCanceledException>(() => signal.StopAsync(canceled.Token));
        Check(cleanup == 0 && !signal.Completion.IsCompleted, "Caller cancellation revoked provider ownership.");
        await Throws<InvalidOperationException>(() => { signal.Start(); return Task.CompletedTask; });
        var dispose = signal.DisposeAsync().AsTask();
        Check(!dispose.IsCompleted, "Dispose completed while provider was still active.");
        release.SetResult(); await dispose.WaitAsync(TimeSpan.FromSeconds(5));
        Check(cleanup == 1 && signal.Completion.IsCompletedSuccessfully, "Enumerator cleanup was not joined exactly once.");
        await Throws<ObjectDisposedException>(() => { signal.Start(); return Task.CompletedTask; });
        Check(!signal.TryGetValue(out _) && signal.ReadSnapshot().Quality == SignalQuality.Disconnected,
            "Disposed cache access must return unavailable state without invoking its provider.");
        await signal.DisposeAsync();
    }

    public static void FaultsAndIndependentSignals() => FaultsAndIndependentSignalsAsync().GetAwaiter().GetResult();
    private static async Task FaultsAndIndependentSignalsAsync()
    {
        var updates = Channel.CreateBounded<SignalSample<int>>(1);
        await using var healthy = new SubscriptionSignal<int>("Healthy", token => updates.Reader.ReadAllAsync(token), TimeSpan.FromSeconds(30));
        healthy.Start();
        await updates.Writer.WriteAsync(SignalSample<int>.FromReadBack(1, DateTimeOffset.UtcNow, TimeSpan.Zero, 1));
        await Wait(() => healthy.TryRead(out var sample) && sample.IsGood);
        async IAsyncEnumerable<SignalSample<int>> Broken([EnumeratorCancellation] CancellationToken token)
        {
            await Task.Yield();
            yield return SignalSample<int>.FromReadBack(2, DateTimeOffset.UtcNow, TimeSpan.Zero, 1);
            throw new IOException("Disconnected by test.");
        }
        var broken = new SubscriptionSignal<int>("Broken", Broken, TimeSpan.FromSeconds(1));
        broken.Start();
        await Throws<IOException>(() => broken.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
        Check(broken.TryRead(out var failed) && failed.Quality == SignalQuality.CommunicationError, "Acquisition error was not qualified.");
        Check(healthy.GetValueOrThrow() == 1, "One failed signal degraded another signal.");
        await Throws<IOException>(() => broken.StopAsync());
        await Throws<InvalidOperationException>(() => { broken.Start(); return Task.CompletedTask; });
        await Throws<IOException>(() => broken.DisposeAsync().AsTask());

        var cleanupEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async IAsyncEnumerable<SignalSample<int>> FailingCleanup([EnumeratorCancellation] CancellationToken token)
        {
            try
            {
                cleanupEntered.TrySetResult();
                await Task.Delay(Timeout.Infinite, token);
                yield return default;
            }
            finally { throw new IOException("Cleanup failed."); }
        }
        var cleanupFault = new SubscriptionSignal<int>("Cleanup", FailingCleanup, TimeSpan.FromSeconds(1));
        cleanupFault.Start(); await cleanupEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Throws<IOException>(() => cleanupFault.StopAsync());
        await Throws<IOException>(() => cleanupFault.DisposeAsync().AsTask());
        async IAsyncEnumerable<SignalSample<int>> UnexpectedCancellation([EnumeratorCancellation] CancellationToken token)
        {
            await Task.Yield();
            yield return default;
            throw new OperationCanceledException("Unrelated provider cancellation.");
        }
        var canceledSource = new SubscriptionSignal<int>("Unexpected cancellation", UnexpectedCancellation, TimeSpan.FromSeconds(1));
        canceledSource.Start();
        await Throws<OperationCanceledException>(() => canceledSource.Completion);
        await Throws<InvalidOperationException>(() => { canceledSource.Start(); return Task.CompletedTask; });
        await Throws<OperationCanceledException>(() => canceledSource.DisposeAsync().AsTask());
        Reject(() => new SubscriptionSignal<int>(" ", Broken, TimeSpan.FromSeconds(1)));
        Reject(() => new SubscriptionSignal<int>("X", Broken, TimeSpan.Zero));
        Reject(() => new SubscriptionSignal<int>("X", Broken, TimeSpan.FromSeconds(1), deviceContextId: Guid.Empty));
    }

    public static void CancellationFaultAndRestartStress() => CancellationFaultAndRestartStressAsync().GetAwaiter().GetResult();
    private static async Task CancellationFaultAndRestartStressAsync()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int disposed = 0;
        async IAsyncEnumerable<SignalSample<int>> CallbackFailure([EnumeratorCancellation] CancellationToken token)
        {
            using var registration = token.Register(() => throw new InvalidOperationException("Cancellation callback failed."));
            try
            {
                entered.TrySetResult();
                await Task.Delay(Timeout.Infinite, token);
                yield return default;
            }
            finally { Interlocked.Increment(ref disposed); }
        }
        var faulty = new SubscriptionSignal<int>("Callback", CallbackFailure, TimeSpan.FromSeconds(1));
        faulty.Start(); await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Throws<AggregateException>(() => faulty.StopAsync());
        Check(disposed == 1 && faulty.Completion.IsCompleted, "Cancellation callback failure bypassed acquisition cleanup.");
        await Throws<AggregateException>(() => faulty.DisposeAsync().AsTask());

        int active = 0, cleanup = 0;
        async IAsyncEnumerable<SignalSample<int>> Source([EnumeratorCancellation] CancellationToken token)
        {
            Check(Interlocked.Increment(ref active) == 1, "Overlapping enumerator owners.");
            try
            {
                yield return SignalSample<int>.FromReadBack(5, DateTimeOffset.UtcNow, TimeSpan.Zero, 1);
                await Task.Delay(Timeout.Infinite, token);
            }
            finally { Interlocked.Decrement(ref active); Interlocked.Increment(ref cleanup); }
        }
        await using var signal = new SubscriptionSignal<int>("Restart", Source, TimeSpan.FromSeconds(30));
        long version = 0;
        for (int i = 0; i < 100; i++)
        {
            signal.Start();
            await Wait(() => signal.TryRead(out var sample) && sample.IsGood);
            signal.TryRead(out var sample);
            Check(sample.Version > version, "Restart publication identity regressed."); version = sample.Version;
            await Task.WhenAll(signal.StopAsync(), signal.StopAsync());
            Check(active == 0 && cleanup == i + 1, "Concurrent stops double-disposed or leaked acquisition.");
        }
    }
}
