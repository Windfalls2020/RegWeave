using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Reactive.Linq;
using System.Reactive.Threading.Tasks;
using System.Threading.Channels;
using RegWeave.Core;
using RegWeave.Runtime;
using RegWeave.Devices;
using RegWeave.Transports;

internal static class ReactiveSignalContracts
{
    private sealed class Clock : TimeProvider
    {
        private long _ticks;
        private readonly List<Timer> _timers = new();
        public int Created;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => Interlocked.Read(ref _ticks);
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new Timer(this, callback, state);
            lock (_timers) { _timers.Add(timer); Created++; }
            timer.Change(dueTime, period); return timer;
        }
        public void Advance(TimeSpan duration)
        {
            Interlocked.Add(ref _ticks, duration.Ticks);
            Timer[] timers; lock (_timers) timers = _timers.ToArray();
            foreach (var timer in timers) timer.Fire();
        }
        private sealed class Timer(Clock clock, TimerCallback callback, object? state) : ITimer
        {
            private long _due = long.MaxValue;
            public bool Change(TimeSpan dueTime, TimeSpan period)
            { Interlocked.Exchange(ref _due, dueTime == Timeout.InfiniteTimeSpan ? long.MaxValue : clock.GetTimestamp() + dueTime.Ticks); return true; }
            public void Fire()
            { if (Interlocked.Read(ref _due) <= clock.GetTimestamp()) { Interlocked.Exchange(ref _due, long.MaxValue); callback(state); } }
            public void Dispose() => Interlocked.Exchange(ref _due, long.MaxValue);
            public ValueTask DisposeAsync() { Dispose(); return ValueTask.CompletedTask; }
        }
    }

    public static void SharedDeadlines() => SharedDeadlinesAsync().GetAwaiter().GetResult();
    private static async Task SharedDeadlinesAsync()
    {
        var clock = new Clock();
        var channels = Enumerable.Range(0, 2).Select(_ => Channel.CreateUnbounded<SignalSample<int>>()).ToArray();
        var signals = channels.Select(c => new SubscriptionSignal<int>("Clock", t => c.Reader.ReadAllAsync(t), TimeSpan.FromSeconds(2), clock)).ToArray();
        int staleSignals = 0;
        // A queued Good observation can age to Stale before delivery, followed by the expiry notification.
        // Verify every signal expires, independently of how many stale notifications are delivered.
        var observers = signals.Select((s, index) => s.ObserveUpdates(8).Subscribe(sample =>
        { if (sample.Quality == SignalQuality.Stale) Interlocked.Or(ref staleSignals, 1 << index); })).ToArray();
        try
        {
            for (int i = 0; i < 2; i++) { signals[i].Start(); await channels[i].Writer.WriteAsync(Sample(i + 1)); }
            await Wait(() => signals.All(s => s.TryRead(out var sample) && sample.IsGood));
            Check(clock.Created == 1, "Each signal allocated its own freshness timer.");
            clock.Advance(TimeSpan.FromSeconds(2));
            await Wait(() => Volatile.Read(ref staleSignals) == 3);
        }
        finally
        {
            foreach (var observer in observers) observer.Dispose();
            foreach (var signal in signals) await signal.DisposeAsync();
        }
    }
    private static void Check(bool condition, string message)
    { if (!condition) throw new Exception(message); }
    private static async Task Wait(Func<bool> predicate)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!predicate()) await Task.Delay(1, timeout.Token);
    }
    private static SignalSample<int> Sample(int value) => SignalSample<int>.FromReadBack(value, DateTimeOffset.UtcNow, TimeSpan.Zero, value);

    public static void RacesAndPayloads() => RacesAndPayloadsAsync().GetAwaiter().GetResult();
    private static async Task RacesAndPayloadsAsync()
    {
        var channel = Channel.CreateUnbounded<SignalSample<byte[]>>();
        await using var source = new SubscriptionSignal<byte[]>("Bytes", t => channel.Reader.ReadAllAsync(t), TimeSpan.FromMinutes(1));
        int mutations = 0;
        using var mutate = source.Observe().Subscribe(s => { if (s.HasValue) { s.Value[0] = 99; Interlocked.Increment(ref mutations); } });
        var read = new ConcurrentQueue<byte>();
        using var inspect = source.Observe().Subscribe(s => { if (s.HasValue) read.Enqueue(s.Value[0]); });
        source.Start();
        await channel.Writer.WriteAsync(SignalSample<byte[]>.FromReadBack(new byte[] { 7 }, DateTimeOffset.UtcNow, TimeSpan.Zero, 1));
        await Wait(() => mutations > 0 && !read.IsEmpty);
        Check(read.All(b => b == 7) && source.GetValueOrThrow()[0] == 7, "One observer mutated another publication or cache.");
        await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            for (int i = 0; i < 100; i++)
            {
                using var subscription = source.Observe().Subscribe(_ => { });
                await Task.Yield();
            }
        }))).WaitAsync(TimeSpan.FromSeconds(10));
        Check(source.Completion.IsCompleted == false, "Unsubscribe stopped native acquisition.");
    }

    public static void Lifecycle() => LifecycleAsync().GetAwaiter().GetResult();
    private static async Task LifecycleAsync()
    {
        var channel = Channel.CreateUnbounded<SignalSample<int>>();
        int acquisitions = 0, completed = 0;
        await using var source = new SubscriptionSignal<int>("Reactive", token =>
        { Interlocked.Increment(ref acquisitions); return channel.Reader.ReadAllAsync(token); }, TimeSpan.FromMilliseconds(120));
        var states = new ConcurrentQueue<SignalSample<int>>();
        using var sub = source.ObserveUpdates(64).Subscribe(states.Enqueue, error => throw error, () => Interlocked.Increment(ref completed));
        using var projected = SignalExtensions.Map(source, value => value * 2).Observe().Subscribe(_ => { });
        await Wait(() => !states.IsEmpty);
        Check(acquisitions == 0, "Observation started acquisition.");
        source.Start();
        var timestamp = DateTimeOffset.UtcNow.AddSeconds(-1);
        await channel.Writer.WriteAsync(Sample(10).WithSourceMetadata(timestamp, timestamp, 123));
        await Wait(() => states.Any(s => s.IsGood && s.Value == 10));
        await Wait(() => states.Any(s => s.Quality == SignalQuality.Stale));
        var stale = states.Last(s => s.Quality == SignalQuality.Stale);
        Check(stale.SourceTimestamp == timestamp && stale.NativeStatusCode == 123, "Freshness lost source metadata.");
        // Staleness above was delivered without any cache read by the consumer.
        SignalSample<int>? replay = null;
        using var late = source.Observe().Subscribe(s => replay = s);
        await Wait(() => replay.HasValue);
        Check(replay.GetValueOrDefault().Quality == SignalQuality.Stale, "Late replay revived stale data.");
        await source.StopAsync();
        await Wait(() => states.Any(s => s.Quality == SignalQuality.Disconnected));
        Check(completed == 0 && acquisitions == 1, "Stop terminated observers or duplicated acquisition.");
        source.Start();
        await channel.Writer.WriteAsync(Sample(11));
        await Wait(() => states.Any(s => s.IsGood && s.Value == 11));
        await source.DisposeAsync();
        await Wait(() => completed == 1);
        Check(acquisitions == 2, "Subscriptions altered acquisition ownership.");
    }

    public static void BoundedDelivery() => BoundedDeliveryAsync().GetAwaiter().GetResult();
    private static async Task BoundedDeliveryAsync()
    {
        var channel = Channel.CreateUnbounded<SignalSample<int>>();
        await using var source = new SubscriptionSignal<int>("Slow", t => channel.Reader.ReadAllAsync(t), TimeSpan.FromMinutes(1));
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var delivered = new ConcurrentQueue<int>();
        Exception? overflow = null;
        using var ordered = source.ObserveUpdates(2).Subscribe(s =>
        { if (!entered.IsSet) { entered.Set(); release.Wait(TimeSpan.FromSeconds(10)); } }, e => overflow = e);
        await Wait(() => entered.IsSet);
        using var latestEntered = new ManualResetEventSlim();
        using var latest = source.Observe().Subscribe(s =>
        {
            if (!latestEntered.IsSet) { latestEntered.Set(); release.Wait(TimeSpan.FromSeconds(10)); }
            if (s.HasValue) delivered.Enqueue(s.Value);
        });
        await Wait(() => latestEntered.IsSet);
        long failures = 0;
        using var diagnostics = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            { if (instrument.Meter.Name == "RegWeave.Observation") listener.EnableMeasurementEvents(instrument); }
        };
        diagnostics.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
        { if (instrument.Name == "regweave.observation.callback_failures") Interlocked.Exchange(ref failures, value); });
        diagnostics.Start(); diagnostics.RecordObservableInstruments();
        long baseline = failures;
        using var broken = source.Observe().Subscribe(_ => throw new Exception("Observer fault"));
        await Wait(() => { diagnostics.RecordObservableInstruments(); return failures > baseline; });
        source.Start();
        for (int i = 1; i <= 1000; i++) await channel.Writer.WriteAsync(Sample(i));
        await Wait(() => source.TryRead(out var s) && s.Value == 1000);
        release.Set();
        await Wait(() => overflow is not null && delivered.Contains(1000));
        Check(overflow is InvalidOperationException && delivered.Count <= 2, "Queue was unbounded or overflow was silent.");
    }

    public static void RxInterop() => RxInteropAsync().GetAwaiter().GetResult();
    public static void RegisterPublications() => RegisterPublicationsAsync().GetAwaiter().GetResult();
    private static async Task RegisterPublicationsAsync()
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(new("W", RegisterAddressingMode.Unit, 16, 32));
        using var device = new ControllerDevice("Reactive registers", catalog, new InMemoryRegisterTransport(catalog));
        var input = device.Input(new RegisterDefinition<ushort>("Word", new(new("W", 0), BuiltInValueTypes.UInt16, new(16, 1)), RegisterAccess.ReadOnly));
        var measurement = device.Input(new RegisterDefinition<float>("Measurement", new(new("W", 2), BuiltInValueTypes.Real32, new(16, 2)), RegisterAccess.ReadOnly));
        device.Store.PublishUnits("W", 2, BitConverter.GetBytes(230f));
        Check(measurement.GetValueOrThrow() == 230f, "Full measurement was not decoded.");
        device.Store.PublishUnits("W", 3, new byte[2]);
        Check(!measurement.TryRead(out var partial) && partial.Quality == SignalQuality.InvalidData,
            "Partial update fabricated a scalar from different publications.");
        device.Store.PublishUnits("W", 2, BitConverter.GetBytes(12f));
        Check(measurement.GetValueOrThrow() == 12f, "Full read did not restore qualification.");
        var fast = new TaskInputImage();
        var slow = new TaskInputImage();
        var fastWord = fast.Bind(input);
        var slowWord = slow.Bind(input);
        device.Store.PublishUnits("W", 0, BitConverter.GetBytes((ushort)0));
        fast.Capture();
        slow.Capture();
        var values = new ConcurrentQueue<ushort>();
        int ended = 0;
        using var sub = input.ObserveUpdates(128).Subscribe(s => { if (s.HasValue) values.Enqueue(s.Value); }, error => throw error, () => ended++);
        using var dashboardEntered = new ManualResetEventSlim();
        using var releaseDashboard = new ManualResetEventSlim();
        using var dashboard = input.Observe().Subscribe(_ =>
        {
            dashboardEntered.Set();
            releaseDashboard.Wait(TimeSpan.FromSeconds(10));
        });
        Check(dashboardEntered.Wait(TimeSpan.FromSeconds(5)), "Dashboard failed to subscribe.");
        for (ushort i = 1; i <= 100; i++) device.Store.PublishUnits("W", 0, BitConverter.GetBytes(i));
        await Wait(() => values.Contains((ushort)100));
        Check(values.Where(v => v != 0).SequenceEqual(Enumerable.Range(1, 100).Select(i => (ushort)i)), "Register publications lost ordering or capture atomicity.");
        fast.Capture();
        Check(fastWord.Sample.Value == 100 && slowWord.Sample.Value == 0, "One task changed another task image.");
        slow.Capture();
        Check(slowWord.Sample.Version == fastWord.Sample.Version, "Tasks did not share the cached publication.");
        using var other = new ControllerDevice("Decision destination", catalog, new InMemoryRegisterTransport(catalog));
        var command = other.Output(new RegisterDefinition<ushort>("Command", new(new("W", 1), BuiltInValueTypes.UInt16, new(16, 1)), RegisterAccess.WriteOnly),
            OutputDeliveryPolicy.HeldState with { Mode = OutputDeliveryMode.ExplicitCommit, Interval = TimeSpan.Zero });
        var budget = TimeSpan.FromSeconds(5);
        fast.CaptureFor(command);
        fast.StageDecision(command, (ushort)17, budget, budget);
        fast.CaptureFor(command);
        device.Start();
        try
        {
            fast.StageDecision(command, (ushort)99, budget, budget);
            throw new Exception("Input generation change admitted an obsolete command.");
        }
        catch (InvalidOperationException) { }
        Check(command.TryReadDesired(out var desired) && desired.Value == 17, "Rejected decision changed output intent.");
        releaseDashboard.Set();
        device.Dispose();
        await Wait(() => ended == 1);
    }

    public static void ExternalObservationContract()
    {
        IObservableSignal<int> external = new ExternalPoint();
        int latest = 0, ordered = 0, projected = 0;
        using var first = external.Observe().Subscribe(sample => latest = sample.Value);
        using var second = external.ObserveUpdates(4).Subscribe(sample => ordered = sample.Value);
        using var third = SignalExtensions.Map(external, value => value * 2).Observe().Subscribe(sample => projected = sample.Value);
        if (latest != 7 || ordered != 7 || projected != 14)
            throw new Exception("External observation capability failed through the normal extension methods.");
    }

    private sealed class ExternalPoint : IObservableSignal<int>
    {
        public string SignalId => "External.Temperature";
        public Guid EndpointInstanceId { get; } = Guid.NewGuid();
        public bool TryRead(out SignalSample<int> sample)
        {
            sample = SignalSample<int>.FromReadBack(7, DateTimeOffset.UtcNow, TimeSpan.Zero, 1);
            return true;
        }
        public IObservable<SignalSample<int>> Observe(int? capacity = null, long maximumBufferedBytes = 4_194_304)
        {
            TryRead(out var sample);
            return Observable.Return(sample);
        }
    }

    public static async Task MeasureEndpointAsync(int repetitions = 1)
    {
        const int points = 64, samples = 500;
        var period = TimeSpan.FromMilliseconds(10);
        if (repetitions is < 1 or > 10) throw new ArgumentOutOfRangeException(nameof(repetitions));
        for (int run = 1; run <= repetitions; run++)
        foreach (int observers in new[] { 0, 3 })
        {
            var catalog = new RegisterAreaCatalog();
            catalog.Register(new("W", RegisterAddressingMode.Unit, 16, points + 1));
            using var device = new ControllerDevice("EndpointTiming", catalog, new InMemoryRegisterTransport(catalog), period);
            var image = new TaskInputImage();
            var inputs = new TaskInputImage.Input<ushort>[points];
            var subscriptions = new List<IDisposable>();
            int deliveries = 0;
            using var stop = new CancellationTokenSource();
            Task traffic = Task.CompletedTask;
            var latency = new List<double>();
            var ages = new double[samples];
            try
            {
                for (int i = 0; i < points; i++)
                {
                    var signal = device.Input(new RegisterDefinition<ushort>($"W{i}",
                        new(new("W", i), BuiltInValueTypes.UInt16, new(16, 1)), RegisterAccess.ReadOnly), period, TimeSpan.FromSeconds(1));
                    inputs[i] = image.Bind(signal);
                    for (int j = 0; j < observers; j++)
                        subscriptions.Add(signal.Observe().Subscribe(s => { if (s.IsGood) Interlocked.Increment(ref deliveries); }));
                }
                device.Start();
                if (!SpinWait.SpinUntil(() => { image.Capture(); return image.IsQualified(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1)); }, 5000))
                    throw new TimeoutException("Initial cyclic image was unavailable.");
                long initialMisses = device.Runtime.MissedScanPeriods;
                var duration = System.Diagnostics.Stopwatch.StartNew();
                traffic = Task.Run(async () =>
                {
                    using var commandTimer = new PeriodicTimer(period);
                    for (int command = 0; command < samples; command++)
                    {
                        await commandTimer.WaitForNextTickAsync(stop.Token).ConfigureAwait(false);
                        long start = System.Diagnostics.Stopwatch.GetTimestamp();
                        device.Runtime.ReadRaw(new("W", points, 1));
                        latency.Add(System.Diagnostics.Stopwatch.GetElapsedTime(start).TotalMilliseconds);

                    }
                });
                using var timer = new PeriodicTimer(period);
                for (int i = 0; i < samples; i++)
                {
                    await timer.WaitForNextTickAsync();
                    image.Capture();
                    if (!image.IsQualified(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1)))
                        throw new InvalidOperationException("Unqualified input image during endpoint measurement.");
                    ages[i] = inputs.Max(input => input.Sample.Age!.Value.TotalMilliseconds);
                }
                await traffic;
                duration.Stop();
                Array.Sort(ages);
                latency.Sort();
                Console.WriteLine($"Run {run}, {duration.Elapsed.TotalSeconds:F2} s, 64 words, {observers} observers/word, 10 ms scan: skipped block periods {device.Runtime.MissedScanPeriods - initialMisses}, " +
                    $"endpoint max lateness {device.Runtime.MaximumScanLateness.TotalMilliseconds:F2} ms, oldest input p99 {ages[494]:F2} ms, " +
                    $"{latency.Count} direct reads, receipt p99 {latency[(int)Math.Ceiling(.99 * latency.Count) - 1]:F2} ms, {deliveries} good notifications; " +
                    $"maximum wake lateness {device.Runtime.MaximumWakeLateness.TotalMilliseconds:F2} ms, " +
                    $"maximum command duration {device.Runtime.MaximumCommandDuration.TotalMilliseconds:F2} ms, " +
                    $"maximum scan duration {device.Runtime.MaximumScanDuration.TotalMilliseconds:F2} ms.");
            }
            finally
            {
                stop.Cancel();
                try { await traffic; } catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
                finally { foreach (var subscription in subscriptions) subscription.Dispose(); }
            }
        }
    }

    public static void MeasureControlImage()
    {
        const int points = 64, cycles = 4096;
        foreach (int observerDelay in new[] { -1, 0, 1 })
        {
            var catalog = new RegisterAreaCatalog();
            catalog.Register(new("W", RegisterAddressingMode.Unit, 16, points));
            using var device = new ControllerDevice("Timing", catalog, new InMemoryRegisterTransport(catalog));
            var image = new TaskInputImage();
            var delivered = new long[points];
            var oldest = new long[points];
            var finalSeen = new bool[points];
            var subscriptions = new List<IDisposable>();
            for (int i = 0; i < points; i++)
            {
                var input = device.Input(new RegisterDefinition<ushort>($"W{i}",
                    new(new("W", i), BuiltInValueTypes.UInt16, new(16, 1)), RegisterAccess.ReadOnly));
                image.Bind(input);
                if (observerDelay >= 0)
                {
                    int index = i;
                    subscriptions.Add(input.Observe().Subscribe(sample =>
                    {
                        if (!sample.HasValue) return;
                        delivered[index]++;
                        oldest[index] = Math.Max(oldest[index], sample.Age.GetValueOrDefault().Ticks);
                        if (sample.Value == cycles) Volatile.Write(ref finalSeen[index], true);
                        if (observerDelay > 0) Thread.Sleep(observerDelay);
                    }));
                }
            }
            var payload = new byte[points * 2];
            var durations = new long[cycles];
            try
            {
                long allocated = 0;
                for (int cycle = -128; cycle < cycles; cycle++)
                {
                    if (cycle == 0) allocated = GC.GetAllocatedBytesForCurrentThread();
                    var start = System.Diagnostics.Stopwatch.GetTimestamp();
                    ushort value = (ushort)Math.Max(0, cycle + 1);
                    for (int i = 0; i < points; i++)
                        System.Buffers.Binary.BinaryPrimitives.WriteUInt16LittleEndian(payload.AsSpan(i * 2), value);
                    device.Store.PublishUnits("W", 0, payload);
                    image.Capture();
                    if (cycle >= 0) durations[cycle] = System.Diagnostics.Stopwatch.GetTimestamp() - start;
                }
                allocated = GC.GetAllocatedBytesForCurrentThread() - allocated;
                if (observerDelay >= 0 && !SpinWait.SpinUntil(() => Enumerable.Range(0, points).All(i => Volatile.Read(ref finalSeen[i])), 5000))
                    throw new TimeoutException("Final publication did not reach every observer.");
                Console.WriteLine($"Delivered {delivered.Sum()} samples including warm-up, maximum callback sample age {TimeSpan.FromTicks(oldest.Max()).TotalMilliseconds:F2} ms.");
                Array.Sort(durations);
                double Microseconds(double percentile) => durations[(int)Math.Ceiling(percentile * cycles) - 1]
                    * 1_000_000.0 / System.Diagnostics.Stopwatch.Frequency;
                Console.WriteLine($"64-word publish + capture, observer delay {observerDelay} ms (-1 = disabled): p50 {Microseconds(.5):F1}, p99 {Microseconds(.99):F1}, p99.9 {Microseconds(.999):F1}, max {Microseconds(1):F1} us; publisher {allocated / cycles} bytes/cycle");
            }
            finally { foreach (var subscription in subscriptions) subscription.Dispose(); }
        }
    }

    public static void Scale()
    {
        foreach (int count in new[] { 100, 1000, 10000 })
        {
            var catalog = new RegisterAreaCatalog(); catalog.Register(new("W", RegisterAddressingMode.Unit, 16, count));
            using var device = new ControllerDevice("Scale", catalog, new InMemoryRegisterTransport(catalog));
            var signals = Enumerable.Range(0, count).Select(i => device.Input(new RegisterDefinition<ushort>("W" + i,
                new(new("W", i), BuiltInValueTypes.UInt16, new(16, 1)), RegisterAccess.ReadOnly))).ToArray();
            var watch = System.Diagnostics.Stopwatch.StartNew();
            long before = GC.GetTotalAllocatedBytes();
            var subscriptions = signals.Select(s => s.Observe().Subscribe(_ => { })).ToArray();
            long subscriptionBytes = GC.GetTotalAllocatedBytes() - before;
            var compositionMs = watch.Elapsed.TotalMilliseconds;
            var image = new byte[count * 2];
            device.Store.PublishUnits("W", 0, image); // Compile interval lookup before measuring steady publication.
            watch.Restart(); before = GC.GetTotalAllocatedBytes();
            for (int scan = 0; scan < 10; scan++) device.Store.PublishUnits("W", 0, image);
            Console.WriteLine($"METRIC reactive {count} signals: subscribe {compositionMs:F2} ms/{subscriptionBytes} bytes; 10 images {watch.Elapsed.TotalMilliseconds:F2} ms/{GC.GetTotalAllocatedBytes() - before} process allocated bytes (includes concurrent delivery).");
            foreach (var subscription in subscriptions) subscription.Dispose();
        }
    }

    private static async Task RxInteropAsync()
    {
        var channel = Channel.CreateUnbounded<SignalSample<int>>();
        await using var source = new SubscriptionSignal<int>("Rx", t => channel.Reader.ReadAllAsync(t), TimeSpan.FromMinutes(1));
        var batches = new ConcurrentQueue<IList<int>>();
        using var subscription = source.ObserveUpdates(64).Where(s => s.IsGood)
            .Select(s => s.Value).DistinctUntilChanged().Buffer(3).Subscribe(batches.Enqueue);
        source.Start();
        foreach (int value in new[] { 1, 1, 2, 3 }) await channel.Writer.WriteAsync(Sample(value));
        await Wait(() => !batches.IsEmpty);
        Check(batches.First().SequenceEqual(new[] { 1, 2, 3 }), "Standard Rx composition failed.");
        var sampled = source.Observe().Sample(TimeSpan.FromMilliseconds(10)).FirstAsync(s => s.IsGood).ToTask();
        Check((await sampled.WaitAsync(TimeSpan.FromSeconds(5))).Value == 3, "Rx Sample failed.");
        var combined = source.Observe().CombineLatest(source.Observe(), (a, b) => (a, b))
            .FirstAsync(pair => pair.a.IsGood && pair.b.IsGood).ToTask();
        var pair = await combined.WaitAsync(TimeSpan.FromSeconds(5));
        Check(pair.a.Version == pair.b.Version, "CombineLatest lost sample identity.");
        var completion = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var receiptStream = completion.Task.ToObservable();
        var first = receiptStream.ToTask(); var second = receiptStream.ToTask();
        completion.SetResult(7);
        Check(await first == 7 && await second == 7, "Task observation changed completion ownership.");
        Check(!typeof(InputSignal<>).Assembly.GetReferencedAssemblies().Any(a => a.Name == "System.Reactive"), "Core DLL depends on Rx.");
    }
}
