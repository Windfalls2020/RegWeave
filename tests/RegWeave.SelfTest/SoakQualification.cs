using System.Diagnostics;
using System.Reactive.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Runtime;

// Qualification-only fixtures. No sockets, native drivers, application services or controller commands.
internal static class SoakQualification
{
    private const int WriteAttemptsPerBurst = 32;

    internal sealed record Profile
    {
        public required int DurationSeconds { get; init; }
        public required int WarmupSeconds { get; init; }
        public required int ItemsPerEndpoint { get; init; }
        public required int CycleMilliseconds { get; init; }
        public required int PublicationMilliseconds { get; init; }
        public required int SlowObserverMilliseconds { get; init; }
        public bool EnableObserver { get; init; } = true;
        public required int OutageEveryMilliseconds { get; init; }
        public required int OutageMilliseconds { get; init; }
        public required int WriteDelayMilliseconds { get; init; }
        public required Limits Acceptance { get; init; }

        public void Validate()
        {
            if (DurationSeconds is < 2 or > 604800 || WarmupSeconds < 0 || WarmupSeconds >= DurationSeconds
                || ItemsPerEndpoint is < 4 or > 10000 || CycleMilliseconds is < 1 or > 1000
                || PublicationMilliseconds is < 1 or > 1000 || SlowObserverMilliseconds is < 1 or > 10000
                || OutageEveryMilliseconds < 100 || OutageMilliseconds < PublicationMilliseconds * 2
                || OutageEveryMilliseconds < OutageMilliseconds * 4L || WriteDelayMilliseconds is < 1 or > 1000
                || DurationSeconds * 1000L < OutageEveryMilliseconds * 2L)
                throw new InvalidDataException("Invalid soak duration/workload; include at least two outage opportunities and bound all intervals/counts.");
            ArgumentNullException.ThrowIfNull(Acceptance);
            Acceptance.Validate();
        }
    }

    internal sealed record Limits
    {
        public required double CaptureP99Microseconds { get; init; }
        public required double DispatchP99Milliseconds { get; init; }
        public double? CommandDispatchP99Milliseconds { get; init; }
        public double? CommandProviderP99Milliseconds { get; init; }
        public required double AcquisitionAgeP99Milliseconds { get; init; }
        public required double RecoveryMilliseconds { get; init; }
        public required double CleanupMilliseconds { get; init; }
        public required double ManagedGrowthMiB { get; init; }
        public required double PrivateGrowthMiB { get; init; }
        public required double AllocatedMiBPerSecond { get; init; }
        public required double MinimumCyclesPerSecond { get; init; }
        public required double MinimumQualifiedFraction { get; init; }
        public required double CpuPercentOfOneCore { get; init; }
        public required double AcquisitionGapP99Milliseconds { get; init; }

        public void Validate()
        {
            double[] values = [CaptureP99Microseconds, DispatchP99Milliseconds, AcquisitionAgeP99Milliseconds,
                RecoveryMilliseconds, CleanupMilliseconds, ManagedGrowthMiB, PrivateGrowthMiB,
                AllocatedMiBPerSecond, MinimumCyclesPerSecond, MinimumQualifiedFraction, CpuPercentOfOneCore, AcquisitionGapP99Milliseconds];
            if (values.Any(value => !double.IsFinite(value) || value <= 0)
                || CommandDispatchP99Milliseconds is double dispatch && (!double.IsFinite(dispatch) || dispatch <= 0)
                || CommandProviderP99Milliseconds is double provider && (!double.IsFinite(provider) || provider <= 0))
                throw new InvalidDataException("Every configured acceptance limit must be explicit, positive and finite.");
            if (MinimumQualifiedFraction > 1) throw new InvalidDataException("Qualified fraction cannot exceed one.");
        }
    }

    private static readonly JsonSerializerOptions Json = new() { WriteIndented = true, UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow };
    internal static Profile ReadProfile(string path)
    {
        var profile = JsonSerializer.Deserialize<Profile>(File.ReadAllText(path), Json) ?? throw new InvalidDataException("Missing soak profile.");
        profile.Validate();
        return profile;
    }

    public static int Run(string profilePath, string directory)
    {
        var profile = ReadProfile(profilePath);
        using var cancellation = new CancellationTokenSource();
        ConsoleCancelEventHandler handler = (_, args) => { args.Cancel = true; cancellation.Cancel(); };
        Console.CancelKeyPress += handler;
        try { return RunAsync(profile, directory, cancellation.Token).GetAwaiter().GetResult(); }
        finally { Console.CancelKeyPress -= handler; }
    }

    private static async Task<int> RunAsync(Profile profile, string directory, CancellationToken cancellationToken)
    {
        // Refuse to overwrite prior evidence, including partially failed runs.
        Directory.CreateDirectory(directory);
        using var samples = new StreamWriter(new FileStream(Path.Combine(directory, "samples.jsonl"), FileMode.CreateNew));
        File.WriteAllText(Path.Combine(directory, "profile.json"), JsonSerializer.Serialize(profile, Json));
        var startedAt = DateTimeOffset.UtcNow;
        var failures = new List<string>();
        var capture = new Histogram(); var observerDispatch = new Histogram(); var ages = new Histogram(); var gaps = new Histogram();
        var commandDispatch = new Histogram();
        var commandProvider = new Histogram();
        var rangeProvider = new RangeProvider();
        var nativeProvider = new NativeProvider(profile.WriteDelayMilliseconds, commandDispatch, commandProvider);
        Func<int, int> markAdmission = nativeProvider.RecordAdmission;
        var catalog = new RegisterAreaCatalog();
        catalog.Register(RegisterAreaDescriptor.Bytes("Data", profile.ItemsPerEndpoint * 8L));
        var interval = TimeSpan.FromMilliseconds(profile.PublicationMilliseconds);
        var freshness = TimeSpan.FromSeconds(2);
        var range = new ControllerDevice("qualification-range", catalog, rangeProvider, interval, new ControllerRuntimeOptions {
            MaxDirectReadBytes = Math.Max(65536, profile.ItemsPerEndpoint * 8), MaxDirectReadRequests = 64,
            ReconnectInitialDelay = interval, ReconnectMaximumDelay = interval });
        var native = new NodeSession<string>(nativeProvider, new NodeSessionOptions {
            MaximumOutstandingRequests = 8, MaximumConcurrentRequests = 1,
            MaximumBatchSize = profile.ItemsPerEndpoint, MaximumSubscriptionItems = profile.ItemsPerEndpoint });
        var image = new TaskInputImage();
        var rangeInputs = Enumerable.Range(0, profile.ItemsPerEndpoint).Select(i => range.Input(range.Define<long>("R" + i, "Data", i * 8L), interval, freshness)).ToArray();
        foreach (var input in rangeInputs) image.Bind(input);
        var busy = native.Input<long>("Busy", "Busy", freshness, samplingInterval: interval);
        image.Bind(busy);
        image.Bind(native.Input<Position>("Position", "Position", freshness, samplingInterval: interval));
        image.Bind(native.Input<bool>("Quiet", "Quiet", freshness, samplingInterval: interval));
        int nativePolledInputs = 0;
        IObservableSignal<long>? firstPolled = null;
        for (int i = 3; i < profile.ItemsPerEndpoint; i++)
        {
            if (i % 4 == 3)
            {
                var polled = native.PolledInput<long>("N" + i, "N" + i, interval, freshness);
                firstPolled ??= polled;
                image.Bind(polled);
                nativePolledInputs++;
            }
            else image.Bind(native.Input<long>("N" + i, "N" + i, freshness, samplingInterval: interval));
        }
        var guarded = native.Output<int>("Guarded", "Guarded");
        long cycles = 0, qualified = 0, accepted = 0, uncertain = 0, rejections = 0, observations = 0;
        long measuredAdmissions = 0;
        int outages = 0, staleIntentsRejected = 0, callbacks = 0;
        double recoveryMaximum = 0, cleanupMilliseconds = 0;
        long shutdownStart = 0;
        long peakOutstandingBytes = 0, peakRequests = 0, previousPublication = 0;
        long allocationStart = 0, allocationEnd = 0, managedStart = 0, managedEnd = 0, privateStart = 0, privateEnd = 0;
        double measuredSeconds = 0;
        double cpuStart = 0, cpuEnd = 0;
        int[] gcStart = new int[3], gcEnd = new int[3];
        var plateau = new Trend();
        IDisposable? observer = null;
        using var process = Process.GetCurrentProcess();
        try
        {
            if (profile.EnableObserver)
            {
                observer = busy.Observe().Subscribe(sample =>
                {
                    Interlocked.Increment(ref callbacks);
                    try
                    {
                        if (sample.IsGood)
                        {
                            observerDispatch.Add(Stopwatch.GetElapsedTime(sample.Value).TotalMicroseconds);
                            Interlocked.Increment(ref observations);
                            Thread.Sleep(profile.SlowObserverMilliseconds);
                        }
                    }
                    finally { Interlocked.Decrement(ref callbacks); }
                }, error => { lock (failures) failures.Add("Observe: " + error.GetType().Name); });
            }
            await range.StartAsync(); await native.StartAsync();
            await Wait(() => rangeInputs[0].TryGetValue(out _) && busy.TryGetValue(out _));
            var elapsed = Stopwatch.StartNew();
            double nextOutage = profile.OutageEveryMilliseconds, nextPressure = 250, nextSample = 0;
            bool measuring = false;
            while (elapsed.Elapsed.TotalSeconds < profile.DurationSeconds)
            {
                cancellationToken.ThrowIfCancellationRequested();
                double milliseconds = elapsed.Elapsed.TotalMilliseconds;
                if (native.InputCompletion.IsFaulted) await native.InputCompletion;
                if (!measuring && elapsed.Elapsed.TotalSeconds >= profile.WarmupSeconds)
                {
                    measuring = true;
                    process.Refresh(); managedStart = GC.GetTotalMemory(false); privateStart = process.PrivateMemorySize64;
                    cpuStart = process.TotalProcessorTime.TotalMilliseconds;
                    allocationStart = GC.GetTotalAllocatedBytes(false);
                    for (int i = 0; i < 3; i++) gcStart[i] = GC.CollectionCount(i);
                    capture.Clear(); observerDispatch.Clear(); ages.Clear(); gaps.Clear();
                }
                if (milliseconds >= nextOutage)
                {
                    var recovery = Stopwatch.StartNew();
                    guarded.Stage(outages + 1);
                    rangeProvider.Offline = true; nativeProvider.Report(ConnectionState.Reconnecting);
                    await Task.Delay(profile.OutageMilliseconds, cancellationToken);
                    if (busy.TryGetValue(out _) || rangeInputs[0].TryGetValue(out _)) throw new InvalidOperationException("Outage retained qualified data.");
                    rangeProvider.Offline = false; nativeProvider.Report(ConnectionState.Online);
                    await Wait(() => rangeInputs[0].TryGetValue(out _) && busy.TryGetValue(out _));
                    try { await guarded.CommitAsync(); throw new InvalidDataException("Recovered old output intent was accepted."); }
                    catch (InvalidOperationException) { staleIntentsRejected++; }
                    recoveryMaximum = Math.Max(recoveryMaximum, recovery.Elapsed.TotalMilliseconds);
                    outages++; nextOutage += profile.OutageEveryMilliseconds;
                }
                if (milliseconds >= nextPressure)
                {
                    // Distinct nodes avoid confusing ownership rejection with queue saturation.
                    var work = new List<Task<IReadOnlyList<NodeWriteResult>>>(8);
                    for (int i = 0; i < WriteAttemptsPerBurst; i++)
                    {
                        try
                        {
                            var receipt = native.SubmitWrite<int>(new[] { "Write" + i }, new[] { i }, measuring ? markAdmission : null);
                            work.Add(receipt.Completion);
                            accepted++;
                            if (measuring) measuredAdmissions++;
                        }
                        catch (InvalidOperationException) { rejections++; }
                    }
                    peakRequests = Math.Max(peakRequests, native.OutstandingRequestCount);
                    peakOutstandingBytes = Math.Max(peakOutstandingBytes, native.OutstandingPayloadBytes);
                    foreach (var results in await Task.WhenAll(work))
                    {
                        if (results.Count != 1) throw new InvalidDataException("Write result count changed.");
                        if (results[0].Outcome == OutputTransferOutcome.DeliveryUncertain) uncertain++;
                        else if (results[0].Outcome != OutputTransferOutcome.TransportSucceeded) throw new InvalidDataException("Unexpected write outcome.");
                    }
                    nextPressure += 1000;
                }
                long begin = Stopwatch.GetTimestamp(); image.Capture();
                if (measuring) capture.Add(Stopwatch.GetElapsedTime(begin).TotalMicroseconds);
                if (image.IsQualified(freshness, freshness)) qualified++;
                cycles++;
                var latest = busy.ReadSnapshot();
                if (measuring && latest.IsGood)
                {
                    double rangeAge = rangeInputs[0].ReadSnapshot().Age?.TotalMicroseconds ?? freshness.TotalMicroseconds;
                    double polledAge = firstPolled?.ReadSnapshot().Age?.TotalMicroseconds ?? freshness.TotalMicroseconds;
                    ages.Add(Math.Max(polledAge, Math.Max(latest.Age!.Value.TotalMicroseconds, rangeAge)));
                    if (previousPublication != 0 && latest.Value > previousPublication)
                        gaps.Add(Stopwatch.GetElapsedTime(previousPublication, latest.Value).TotalMicroseconds);
                    previousPublication = latest.Value;
                }
                if (milliseconds >= nextSample)
                {
                    process.Refresh(); managedEnd = GC.GetTotalMemory(false); privateEnd = process.PrivateMemorySize64;
                    if (elapsed.Elapsed.TotalSeconds >= (profile.DurationSeconds + profile.WarmupSeconds) / 2.0)
                        plateau.Add(elapsed.Elapsed.TotalSeconds, privateEnd);
                    await samples.WriteLineAsync(JsonSerializer.Serialize(new { Seconds = elapsed.Elapsed.TotalSeconds,
                        ManagedBytes = managedEnd, PrivateBytes = privateEnd, AllocatedBytes = GC.GetTotalAllocatedBytes(false),
                        CpuMilliseconds = process.TotalProcessorTime.TotalMilliseconds,
                        ProcessHandles = OperatingSystem.IsWindows() ? process.HandleCount : (int?)null,
                        ProcessThreads = OperatingSystem.IsWindows() ? process.Threads.Count : (int?)null,
                        Requests = native.OutstandingRequestCount, PayloadBytes = native.OutstandingPayloadBytes,
                        Groups = native.ActiveAcquisitionGroupCount, native.RecoveryCount, Cycles = cycles, Qualified = qualified }));
                    await samples.FlushAsync(); nextSample += 1000;
                }
                await Task.Delay(profile.CycleMilliseconds, cancellationToken);
            }
            measuredSeconds = elapsed.Elapsed.TotalSeconds - profile.WarmupSeconds;
            allocationEnd = GC.GetTotalAllocatedBytes(false);
            process.Refresh(); managedEnd = GC.GetTotalMemory(false); privateEnd = process.PrivateMemorySize64;
            cpuEnd = process.TotalProcessorTime.TotalMilliseconds;
            for (int i = 0; i < 3; i++) gcEnd[i] = GC.CollectionCount(i);
            if (accepted != nativeProvider.Writes || uncertain == 0 || rejections == 0 ||
                (profile.EnableObserver ? observations == 0 : observations != 0) ||
                outages == 0 || staleIntentsRejected != outages || nativePolledInputs == 0 || nativeProvider.Reads == 0)
                throw new InvalidDataException("Required workload/no-replay evidence is missing.");
            if (measuredAdmissions == 0 || commandDispatch.Count != measuredAdmissions || commandProvider.Count != measuredAdmissions)
                throw new InvalidDataException("Measured commands did not each produce one dispatch and provider completion sample.");

            // Stop while an actual fake-provider call ignores cancellation; ownership must be retained.
            nativeProvider.WriteGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
            var pending = native.SubmitWrite<int>(new[] { "StopWrite" }, new[] { 1 });
            await Wait(() => nativeProvider.ActiveWrites == 1);
            shutdownStart = Stopwatch.GetTimestamp();
            var stop = native.StopAsync();
            await Task.Delay(20);
            if (stop.IsCompleted || nativeProvider.Disposals != 0) throw new InvalidDataException("Stop released an in-flight provider.");
            nativeProvider.WriteGate.TrySetResult();
            await pending.Completion; await stop;
        }
        catch (Exception error) { lock (failures) failures.Add(error.ToString()); }
        finally
        {
            if (shutdownStart == 0) shutdownStart = Stopwatch.GetTimestamp();
            observer?.Dispose();
            nativeProvider.WriteGate?.TrySetResult();
            try { await Task.WhenAll(native.StopAsync(), range.StopAsync()).WaitAsync(TimeSpan.FromSeconds(10)); }
            catch (Exception error) { failures.Add("Cleanup: " + error); }
            try { await Wait(() => Volatile.Read(ref callbacks) == 0); }
            catch (Exception error) { failures.Add("Observer cleanup: " + error); }
            cleanupMilliseconds = Stopwatch.GetElapsedTime(shutdownStart).TotalMilliseconds;
            if (native.OutstandingCount != 0 || native.OutstandingPayloadBytes != 0 || native.ActiveAcquisitionGroupCount != 0
                || native.ActiveSubscriptionCount != 0 || nativeProvider.Groups.Count != 0 || nativeProvider.Disposals != 1)
                failures.Add("Native ownership did not return to baseline.");
            try { await range.DisposeAsync(); }
            catch (Exception error) { failures.Add("Range disposal: " + error); }
            if (rangeProvider.Disposals != 1) failures.Add("Range provider was not disposed exactly once.");
        }
        double mib = 1024.0 * 1024;
        var metrics = new Dictionary<string, double> {
            [nameof(Limits.CaptureP99Microseconds)] = capture.P99UpperMicroseconds,
            [nameof(Limits.CommandDispatchP99Milliseconds)] = commandDispatch.P99UpperMicroseconds / 1000,
            [nameof(Limits.CommandProviderP99Milliseconds)] = commandProvider.P99UpperMicroseconds / 1000,
            [nameof(Limits.AcquisitionAgeP99Milliseconds)] = ages.P99UpperMicroseconds / 1000,
            [nameof(Limits.RecoveryMilliseconds)] = recoveryMaximum,
            [nameof(Limits.CleanupMilliseconds)] = cleanupMilliseconds,
            [nameof(Limits.ManagedGrowthMiB)] = Math.Max(0, managedEnd - managedStart) / mib,
            [nameof(Limits.PrivateGrowthMiB)] = Math.Max(0, privateEnd - privateStart) / mib,
            [nameof(Limits.AllocatedMiBPerSecond)] = (allocationEnd - allocationStart) / mib / Math.Max(.001, measuredSeconds),
            [nameof(Limits.CpuPercentOfOneCore)] = (cpuEnd - cpuStart) / Math.Max(1, measuredSeconds * 1000) * 100,
            [nameof(Limits.AcquisitionGapP99Milliseconds)] = gaps.P99UpperMicroseconds / 1000,
            [nameof(Limits.MinimumCyclesPerSecond)] = cycles / Math.Max(1, profile.DurationSeconds),
            [nameof(Limits.MinimumQualifiedFraction)] = qualified / (double)Math.Max(1, cycles) };
        if (profile.EnableObserver) metrics[nameof(Limits.DispatchP99Milliseconds)] = observerDispatch.P99UpperMicroseconds / 1000;
        if (capture.Count == 0 || ages.Count == 0 || gaps.Count == 0 || (profile.EnableObserver && observerDispatch.Count == 0))
            failures.Add("Missing capture, age, gap or enabled observer evidence.");
        foreach (var property in typeof(Limits).GetProperties())
        {
            if (property.GetValue(profile.Acceptance) is not double limit || !metrics.TryGetValue(property.Name, out double actual))
                continue;
            if (property.Name.StartsWith("Minimum", StringComparison.Ordinal) ? actual < limit : actual > limit)
                failures.Add($"{property.Name}: measured {actual:G6}, limit {limit:G6}.");
        }
        var summary = new { Status = failures.Count == 0 ? "passed" : "failed", Scope = "Synthetic range/native host workload; includes fixture allocations. Not hardware or a hard-real-time guarantee.",
            StartedAt = startedAt, FinishedAt = DateTimeOffset.UtcNow, Profile = profile, Metrics = metrics,
            Runtime = Environment.Version.ToString(), ProcessorCount = Environment.ProcessorCount,
            CaptureSamples = capture.Count, DispatchSamples = observerDispatch.Count, AgeSamples = ages.Count,
            CommandDispatchSamples = commandDispatch.Count, CommandProviderSamples = commandProvider.Count, MeasuredCommandAdmissions = measuredAdmissions,
            CommandDispatchP95UpperMilliseconds = commandDispatch.PercentileUpperMicroseconds(.95) / 1000,
            CommandDispatchMaxUpperMilliseconds = commandDispatch.PercentileUpperMicroseconds(1) / 1000,
            CommandProviderP95UpperMilliseconds = commandProvider.PercentileUpperMicroseconds(.95) / 1000,
            CommandProviderMaxUpperMilliseconds = commandProvider.PercentileUpperMicroseconds(1) / 1000,
            AcquisitionGapP99UpperMilliseconds = gaps.P99UpperMicroseconds / 1000,
            PrivateMemorySecondHalfSlopeBytesPerSecond = plateau.Slope,
            Cycles = cycles, Qualified = qualified, Outages = outages, AcceptedWrites = accepted, UncertainWrites = uncertain,
            NativePolledInputs = nativePolledInputs, NativeReadBatches = nativeProvider.Reads,
            CapacityRejections = rejections, StaleIntentsRejected = staleIntentsRejected, Observations = observations,
            PeakRequests = peakRequests, PeakOutstandingBytes = peakOutstandingBytes, native.PeakOutstandingPayloadBytes,
            GarbageCollections = gcEnd.Zip(gcStart, (end, start) => end - start).ToArray(), Failures = failures };
        File.WriteAllText(Path.Combine(directory, "summary.json"), JsonSerializer.Serialize(summary, Json));
        Console.WriteLine($"Soak {summary.Status}: {cycles} captures, {outages} outages, {uncertain} uncertain writes, {rejections} capacity rejections. Report: {Path.GetFullPath(directory)}");
        return failures.Count == 0 ? 0 : 1;
    }

    private static async Task Wait(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition()) await Task.Delay(2, timeout.Token);
    }

    private readonly record struct Position(double Millimeters, long CapturedAt);

    private sealed class RangeProvider : IRegisterTransport
    {
        public volatile bool Offline;
        public int Disposals;
        public RegisterTransportCapabilities Capabilities => new(true, true, false, false);
        public IoResult Open() => Offline ? IoResult.Offline() : IoResult.Ok();
        public IoResult Close() => IoResult.Ok();
        public IoResult Probe() => Open();
        public IoResult Recover() => Open();
        public IoResult Read(RegisterRange range, Span<byte> destination)
        {
            if (Offline) return IoResult.Offline();
            long tick = Stopwatch.GetTimestamp();
            for (int i = 0; i < range.UnitCount; i++) destination[i] = (byte)(tick >> (int)((range.StartUnit + i) % 8 * 8));
            return IoResult.Ok(range.UnitCount);
        }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source) => throw new NotSupportedException();
        public IoResult ReadBits(RegisterBitRange range, Span<byte> destination) => throw new NotSupportedException();
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> source) => throw new NotSupportedException();
        public void Dispose() => Interlocked.Increment(ref Disposals);
    }

    private sealed class NativeProvider(int writeDelay, Histogram dispatch, Histogram execution)
        : INodeTransport<string>, INodeConnectionSource, INodeSubscriptionTransport<string>
    {
        private readonly long[] _commandAdmissions = new long[WriteAttemptsPerBurst];

        // SubmitWrite snapshots the payload after reserving capacity and before queuing provider work.
        // The fixture uses a distinct slot per burst command and awaits the full burst before reusing slots.
        public int RecordAdmission(int command)
        {
            Volatile.Write(ref _commandAdmissions[command], Stopwatch.GetTimestamp());
            return command;
        }

        public NodeCapabilities Capabilities => NodeCapabilities.Read | NodeCapabilities.Write | NodeCapabilities.Subscribe;
        public int MaxBatchSize => 10000;
        public event Action<ConnectionState>? ConnectionStateChanged;
        public readonly System.Collections.Concurrent.ConcurrentDictionary<Group, byte> Groups = new();
        public TaskCompletionSource? WriteGate;
        public int Reads, Writes, ActiveWrites, Disposals;
        public void Report(ConnectionState state) => ConnectionStateChanged?.Invoke(state);
        public ValueTask OpenAsync(CancellationToken token) => ValueTask.CompletedTask;
        public ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<string> nodes, CancellationToken token)
        {
            token.ThrowIfCancellationRequested(); Interlocked.Increment(ref Reads);
            long tick = Stopwatch.GetTimestamp();
            return ValueTask.FromResult(nodes.ToArray().Select(_ => SignalSample<T>.FromReadBack((T)(object)tick,
                DateTimeOffset.UtcNow, TimeSpan.Zero, 1)).ToArray());
        }
        public async ValueTask<NodeWriteResult[]> WriteAsync<T>(ReadOnlyMemory<string> nodes, ReadOnlyMemory<T> values, CancellationToken token)
        {
            long started = Stopwatch.GetTimestamp();
            long admitted = nodes.Length == 1 && nodes.Span[0].StartsWith("Write", StringComparison.Ordinal)
                && values.Span[0] is int command && (uint)command < WriteAttemptsPerBurst
                ? Interlocked.Exchange(ref _commandAdmissions[command], 0) : 0;
            int number = Interlocked.Increment(ref Writes); Interlocked.Increment(ref ActiveWrites);
            try
            {
                if (admitted != 0) dispatch.Add(Stopwatch.GetElapsedTime(admitted, started).TotalMicroseconds);
                if (WriteGate is { } gate) await gate.Task; else await Task.Delay(writeDelay, token);
                return Enumerable.Range(0, nodes.Length).Select(_ => number % 7 == 0
                    ? new NodeWriteResult(OutputTransferOutcome.DeliveryUncertain, IoResult.Timeout())
                    : new NodeWriteResult(OutputTransferOutcome.TransportSucceeded, IoResult.Ok(1))).ToArray();
            }
            finally
            {
                if (admitted != 0) execution.Add(Stopwatch.GetElapsedTime(started).TotalMicroseconds);
                Interlocked.Decrement(ref ActiveWrites);
            }
        }
        public INodeSubscription<string> CreateSubscription(TimeSpan interval)
        { var group = new Group(this, interval); Groups.TryAdd(group, 0); return group; }
        public ValueTask DisposeAsync()
        {
            if (!Groups.IsEmpty || ActiveWrites != 0) throw new InvalidOperationException("Disposed beneath acquisition/write.");
            Interlocked.Increment(ref Disposals); return ValueTask.CompletedTask;
        }

        internal sealed class Group(NativeProvider owner, TimeSpan interval) : INodeSubscription<string>
        {
            private readonly List<Action> _publish = new();
            public void Add<T>(string node, Action<SignalSample<T>> publish)
                => _publish.Add(() => {
                    long tick = Stopwatch.GetTimestamp();
                    object value = typeof(T) == typeof(Position) ? new Position(12.5, tick) : typeof(T) == typeof(bool) ? true : tick;
                    publish(SignalSample<T>.FromReadBack((T)value, DateTimeOffset.UtcNow, TimeSpan.Zero, 1));
                });
            public async Task RunAsync(Action<TimeSpan> revised, CancellationToken token)
            {
                revised(interval);
                while (true) { token.ThrowIfCancellationRequested(); foreach (var publish in _publish) publish(); await Task.Delay(interval, token); }
            }
            public ValueTask DisposeAsync() { owner.Groups.TryRemove(this, out _); return ValueTask.CompletedTask; }
        }
    }

    // Fixed memory, logarithmic microsecond buckets. Report conservative bucket upper bounds, not exact quantiles.
    private sealed class Histogram
    {
        private readonly long[] _bins = new long[48];
        public long Count { get { long total = 0; for (int i = 0; i < _bins.Length; i++) total += Interlocked.Read(ref _bins[i]); return total; } }
        public void Add(double microseconds)
        {
            int bin = Math.Clamp((int)Math.Ceiling(Math.Log2(Math.Max(1, microseconds))), 0, _bins.Length - 1);
            Interlocked.Increment(ref _bins[bin]);
        }
        public void Clear() { for (int i = 0; i < _bins.Length; i++) Interlocked.Exchange(ref _bins[i], 0); }
        public double P99UpperMicroseconds => PercentileUpperMicroseconds(.99);
        public double PercentileUpperMicroseconds(double fraction)
        {
            long target = (long)Math.Ceiling(Count * fraction), count = 0;
            if (target == 0) return 0;
            for (int i = 0; i < _bins.Length; i++) if ((count += Interlocked.Read(ref _bins[i])) >= target) return Math.Pow(2, i);
            return Math.Pow(2, _bins.Length - 1);
        }
    }

    private sealed class Trend
    {
        private long _count;
        private double _x, _y, _xx, _xy;
        public void Add(double seconds, double bytes) { _count++; _x += seconds; _y += bytes; _xx += seconds * seconds; _xy += seconds * bytes; }
        public double? Slope => _count < 2 || _count * _xx == _x * _x ? null : (_count * _xy - _x * _y) / (_count * _xx - _x * _x);
    }
}
