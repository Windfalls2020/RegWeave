using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Reactive.Linq;
using System.Runtime.CompilerServices;
using RegWeave.Core;
using RegWeave.Runtime;

internal static class ResourceContracts
{
    private static TaskCompletionSource Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static void Check(bool value, string message) { if (!value) throw new Exception(message); }
    private static async Task Wait(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition()) await Task.Delay(1, timeout.Token);
    }
    private static async Task Reject<T>(Func<Task> action) where T : Exception
    { try { await action(); } catch (T) { return; } throw new Exception("Expected " + typeof(T).Name); }

    private sealed record Packet(byte[] Data) : IBoundedPayload { public long RetainedBytes => 64L + Data.Length; }
    private sealed record Unsized(string Text);
    private sealed class Clock : TimeProvider
    {
        private long _ticks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => Interlocked.Read(ref _ticks);
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddTicks(GetTimestamp());
        public void Advance(int milliseconds) => Interlocked.Add(ref _ticks, TimeSpan.FromMilliseconds(milliseconds).Ticks);
    }
    private sealed class Provider : INodeTransport<string>, INodeConnectionSource
    {
        public NodeCapabilities Capabilities { get; set; } = NodeCapabilities.Read | NodeCapabilities.Write | NodeCapabilities.Subscribe;
        public int MaxBatchSize => 32;
        public int MaxConcurrentRequests => 2;
        public event Action<ConnectionState>? ConnectionStateChanged;
        public int Reads, Writes, Streams, Active, Disposals, ReadThread;
        public int Bytes = 64;
        public TaskCompletionSource? ReadGate, WriteGate, CleanupGate;
        public string? GatedReadNode;
        public void Report(ConnectionState state) => ConnectionStateChanged?.Invoke(state);
        private T Value<T>() => (T)(typeof(T) == typeof(byte[]) ? (object)new byte[Bytes]
            : typeof(T) == typeof(Packet) ? new Packet(new byte[50]) : typeof(T) == typeof(string) ? "OK" : 7);
        public ValueTask OpenAsync(CancellationToken token) => ValueTask.CompletedTask;
        public async ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<string> nodes, CancellationToken token)
        {
            Interlocked.Increment(ref Reads); Interlocked.Increment(ref Active); ReadThread = Environment.CurrentManagedThreadId;
            try
            {
                if (ReadGate is not null && (GatedReadNode is null || nodes.Span[0] == GatedReadNode)) await ReadGate.Task;
                return nodes.ToArray().Select(_ => SignalSample<T>.FromReadBack(Value<T>(), DateTimeOffset.UtcNow, TimeSpan.Zero, 1)).ToArray();
            }
            finally { Interlocked.Decrement(ref Active); }
        }
        public async ValueTask<NodeWriteResult[]> WriteAsync<T>(ReadOnlyMemory<string> nodes, ReadOnlyMemory<T> values, CancellationToken token)
        {
            Interlocked.Increment(ref Writes); Interlocked.Increment(ref Active);
            try
            {
                if (WriteGate is not null) await WriteGate.Task;
                return nodes.ToArray().Select(_ => new NodeWriteResult(OutputTransferOutcome.TransportSucceeded, new IoResult(IoStatus.Success, 0xFFFFFFFFL, 1))).ToArray();
            }
            finally { Interlocked.Decrement(ref Active); }
        }
        public async IAsyncEnumerable<SignalSample<T>> ObserveAsync<T>(string node, [EnumeratorCancellation] CancellationToken token)
        {
            Interlocked.Increment(ref Streams); Interlocked.Increment(ref Active);
            try { yield return SignalSample<T>.FromReadBack(Value<T>(), DateTimeOffset.UtcNow, TimeSpan.Zero, 1); await Task.Delay(Timeout.Infinite, token); }
            finally { if (CleanupGate is not null) await CleanupGate.Task; Interlocked.Decrement(ref Active); }
        }
        public ValueTask DisposeAsync() { Check(Active == 0, "Provider disposed under retained native work."); Disposals++; return ValueTask.CompletedTask; }
    }

    public static void ReadBudgetSurvivesCanceledWaitAndStop() => ReadBudgetSurvivesCanceledWaitAndStopAsync().GetAwaiter().GetResult();
    private static async Task ReadBudgetSurvivesCanceledWaitAndStopAsync()
    {
        var provider = new Provider { ReadGate = Gate() };
        var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingBytes = 700 });
        await session.StartAsync(); await session.WaitForReadyAsync();
        var read = session.ReadAsync<byte[]>(new[] { "Data" }, maximumValueBytes: 256);
        try
        {
            await Wait(() => provider.Reads == 1);
            long held = session.OutstandingPayloadBytes; Check(held > 256 && held <= 700, "Read did not reserve its result envelope before dispatch.");
            await Reject<TimeoutException>(() => read.WaitAsync(TimeSpan.FromMilliseconds(20)));
            Check(session.OutstandingPayloadBytes == held, "Canceled caller wait released live payload storage.");
            await Reject<InvalidOperationException>(() => session.ReadAsync<byte[]>(new[] { "Other" }, maximumValueBytes: 256));
            Check(provider.Reads == 1 && session.OutstandingRequestCount == 1, "Byte saturation dispatched work or leaked count admission.");
            var stop = session.StopAsync(); Check(!stop.IsCompleted && provider.Disposals == 0, "Stop disposed a live read owner.");
            provider.ReadGate.TrySetResult(); await read; await stop;
            Check(session.OutstandingPayloadBytes == 0 && session.OutstandingRequestCount == 0 && provider.Disposals == 1, "Read reservation was not returned exactly once.");
        }
        finally { provider.ReadGate.TrySetResult(); await session.StopAsync(); }
    }

    public static void WriteBudgetRejectsBeforeSnapshot() => WriteBudgetRejectsBeforeSnapshotAsync().GetAwaiter().GetResult();
    private static async Task WriteBudgetRejectsBeforeSnapshotAsync()
    {
        var provider = new Provider { WriteGate = Gate() };
        await using var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingBytes = 256 });
        await session.StartAsync(); await session.WaitForReadyAsync();
        int copies = 0;
        byte[] Snapshot(byte[] value) { copies++; return value.ToArray(); }
        var first = session.SubmitWrite<byte[]>(new[] { "First" }, new[] { new byte[120] }, Snapshot);
        try
        {
            await Wait(() => provider.Writes == 1);
            await Reject<InvalidOperationException>(() => session.SubmitWrite<byte[]>(new[] { "Second" }, new[] { new byte[120] }, Snapshot).Completion);
            Check(copies == 1 && session.OutstandingRequestCount == 1 && session.RejectedRequestCount > 0, "Saturated write copied payloads or leaked admission.");
            provider.WriteGate.TrySetResult();
            var final = (await first.Completion)[0];
            Check(final.Result.NativeCode == uint.MaxValue && final.Outcome == OutputTransferOutcome.TransportSucceeded
                && session.OutstandingPayloadBytes == 0, "Known final status bits or reservation ownership were lost.");
        }
        finally { provider.WriteGate.TrySetResult(); }
    }

    public static void CacheEnvelopesAndAliases() => CacheEnvelopesAndAliasesAsync().GetAwaiter().GetResult();
    private static async Task CacheEnvelopesAndAliasesAsync()
    {
        var provider = new Provider(); var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumCachedInputBytes = 256 });
        var first = session.Input<byte[]>("First", "N1", TimeSpan.FromSeconds(1), maximumValueBytes: 128);
        Check(ReferenceEquals(first, session.Input<byte[]>("Alias", "N1", TimeSpan.FromSeconds(1), maximumValueBytes: 128)), "Alias duplicated a cache reservation.");
        session.Input<byte[]>("Second", "N2", TimeSpan.FromSeconds(1), maximumValueBytes: 128);
        await Reject<InvalidOperationException>(() => { session.Input<byte[]>("Overflow", "N3", TimeSpan.FromSeconds(1), maximumValueBytes: 128); return Task.CompletedTask; });
        Check(session.CachedInputPayloadBytes == 256 && provider.Streams == 0, "Cache composition exceeded its envelope or opened hardware.");
        await session.StopAsync(); Check(session.CachedInputPayloadBytes == 0 && provider.Disposals == 1, "Never-started input caches leaked envelopes.");
    }

    public static void RawStreamsRetainByteOwnershipThroughCleanup() => RawStreamsRetainByteOwnershipThroughCleanupAsync().GetAwaiter().GetResult();
    private static async Task RawStreamsRetainByteOwnershipThroughCleanupAsync()
    {
        var provider = new Provider { CleanupGate = Gate() };
        var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumCachedInputBytes = 128 });
        await session.StartAsync(); await session.WaitForReadyAsync();
        var stream = session.ObserveAsync<byte[]>("Data", maximumValueBytes: 128).GetAsyncEnumerator();
        try
        {
            Check(await stream.MoveNextAsync(), "No stream value.");
            var closing = stream.DisposeAsync().AsTask(); await Task.Yield();
            Check(!closing.IsCompleted && session.CachedInputPayloadBytes == 128, "Stream cleanup released its envelope too soon.");
            await using (var excess = session.ObserveAsync<byte[]>("Extra", maximumValueBytes: 128).GetAsyncEnumerator())
                await Reject<InvalidOperationException>(() => excess.MoveNextAsync().AsTask());
            provider.CleanupGate.TrySetResult(); await closing;
            Check(session.CachedInputPayloadBytes == 0, "Stream disposal did not return its byte reservation.");
        }
        finally { provider.CleanupGate.TrySetResult(); await session.StopAsync(); }
    }

    public static void StagedIntentPeakAndSnapshotFailure() => StagedIntentPeakAndSnapshotFailureAsync().GetAwaiter().GetResult();
    private static async Task StagedIntentPeakAndSnapshotFailureAsync()
    {
        var provider = new Provider(); await using var session = new NodeSession<string>(provider,
            new NodeSessionOptions { MaximumStagedOutputBytes = 180, MaximumValueBytes = 256 });
        int copies = 0; bool fail = false;
        var output = session.Output<byte[]>("Output", "Output", value => { copies++; if (fail) throw new FormatException(); return value.ToArray(); });
        await session.StartAsync(); await session.WaitForReadyAsync(); output.Stage(new byte[100]);
        await Reject<InvalidOperationException>(() => { output.Stage(new byte[100]); return Task.CompletedTask; });
        Check(copies == 1 && session.StagedOutputPayloadBytes == 100, "Replacing intent ignored simultaneous old/new retention.");
        output.Stage(new byte[60]); Check(session.StagedOutputPayloadBytes == 60, "Replaced intent did not release old payload ownership.");
        fail = true; await Reject<FormatException>(() => { output.Stage(new byte[40]); return Task.CompletedTask; });
        Check(session.StagedOutputPayloadBytes == 60, "A failing snapshot changed desired state or leaked a reservation.");
        await session.StopAsync(); Check(session.StagedOutputPayloadBytes == 0, "Disposed intent retained payload storage.");
    }

    public static void CustomPayloadBoundsAndMalformedResults() => CustomPayloadBoundsAndMalformedResultsAsync().GetAwaiter().GetResult();
    private static async Task CustomPayloadBoundsAndMalformedResultsAsync()
    {
        var provider = new Provider(); await using var session = new NodeSession<string>(provider);
        await Reject<NotSupportedException>(() => { session.Input<Unsized>("Unsupported", "Bad", TimeSpan.FromSeconds(1)); return Task.CompletedTask; });
        var input = session.Input<Packet>("Packet", "Packet", TimeSpan.FromSeconds(1), maximumValueBytes: 128);
        await session.StartAsync(); await session.WaitForReadyAsync(); await Wait(() => input.TryGetValue(out _));
        Check((await session.ReadAsync<Packet>(new[] { "Packet" }, maximumValueBytes: 128))[0].Value.Data.Length == 50, "Custom immutable payload was not supported.");
        int calls = provider.Reads;
        await Reject<NotSupportedException>(() => session.ReadAsync<Unsized>(new[] { "Bad" }));
        Check(provider.Reads == calls && session.OutstandingPayloadBytes == 0, "Unsized graph reached dispatch or retained request ownership.");
        provider.Bytes = 129;
        await Reject<InvalidDataException>(() => session.ReadAsync<byte[]>(new[] { "Oversize" }, maximumValueBytes: 128));
        await Reject<InvalidDataException>(() => session.SubmitWrite<byte[]>(new[] { "Expand" }, new[] { new byte[10] }, _ => new byte[20]).Completion);
        Check(session.OutstandingPayloadBytes == 0 && session.OutstandingRequestCount == 0, "Oversized decode/snapshot leaked resources.");
        var projected = input.Map(packet => new Packet(new byte[1000]), maximumValueBytes: 128);
        Check(!projected.TryGetValue(out _) && projected.ReadSnapshot().Quality == SignalQuality.InvalidData, "Decoded graph bypassed its retained-byte bound.");
        await Reject<NotSupportedException>(() => { input.Map(packet => new Unsized("Unsupported")); return Task.CompletedTask; });
    }

    public static void ObserverByteOverflowDoesNotStopAcquisition() => ObserverByteOverflowDoesNotStopAcquisitionAsync().GetAwaiter().GetResult();
    private static async Task ObserverByteOverflowDoesNotStopAcquisitionAsync()
    {
        var ready = new TaskCompletionSource<Action<SignalSample<byte[]>>>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var signal = SubscriptionSignal<byte[]>.FromCallback("Frame", async (publish, token) =>
        { ready.TrySetResult(publish); await Task.Delay(Timeout.Infinite, token); }, TimeSpan.FromMinutes(1));
        signal.Start(); var publish = await ready.Task.WaitAsync(TimeSpan.FromSeconds(10));
        publish(SignalSample<byte[]>.FromReadBack(new byte[200], DateTimeOffset.UtcNow, TimeSpan.Zero, 1));
        var entered = Gate(); var release = Gate();
        var error = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var observer = signal.Observe(maximumBufferedBytes: 1000).Subscribe(_ =>
        { if (entered.TrySetResult()) release.Task.GetAwaiter().GetResult(); }, exception => error.TrySetResult(exception));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        try { publish(SignalSample<byte[]>.FromReadBack(new byte[200], DateTimeOffset.UtcNow, TimeSpan.Zero, 2)); }
        finally { release.TrySetResult(); }
        Check(await error.Task.WaitAsync(TimeSpan.FromSeconds(10)) is InvalidOperationException && signal.GetValueOrThrow().Length == 200,
            "Observer byte overflow was hidden or poisoned acquisition.");
        var seen = Gate(); using var second = signal.Observe().Subscribe(_ => seen.TrySetResult());
        await seen.Task.WaitAsync(TimeSpan.FromSeconds(10));
    }

    public static void ObserverMetadataReservationIsBoundedAndReturned() => ObserverMetadataReservationIsBoundedAndReturnedAsync().GetAwaiter().GetResult();
    private static async Task ObserverMetadataReservationIsBoundedAndReturnedAsync()
    {
        await using var signal = SubscriptionSignal<int>.FromCallback("Metadata", (_, token) => Task.Delay(Timeout.Infinite, token), TimeSpan.FromMinutes(1));
        var observers = new List<IDisposable>(); bool rejected = false;
        try
        {
            for (int i = 0; i < 20; i++)
            {
                try { observers.Add(signal.ObserveUpdates(65536, maximumBufferedBytes: 67_108_864).Subscribe(_ => { })); }
                catch (InvalidOperationException) { rejected = true; break; }
            }
            Check(rejected && observers.Count > 0, "Ordered queue backing arrays had no aggregate byte bound.");
        }
        finally { foreach (var observer in observers) observer.Dispose(); }
        using var restored = signal.ObserveUpdates(65536, maximumBufferedBytes: 67_108_864).Subscribe(_ => { });
    }

    public static void PollingPartitionsBytesAndSurvivesPressure() => PollingPartitionsBytesAndSurvivesPressureAsync().GetAwaiter().GetResult();
    private static async Task PollingPartitionsBytesAndSurvivesPressureAsync()
    {
        var provider = new Provider { Capabilities = NodeCapabilities.Read, ReadGate = Gate(), GatedReadNode = "Explicit" };
        var session = new NodeSession<string>(provider, new NodeSessionOptions { MaximumOutstandingBytes = 1000, MaximumConcurrentRequests = 2 });
        var inputs = Enumerable.Range(0, 3).Select(i => session.Input<byte[]>("Input" + i, "Poll" + i, TimeSpan.FromSeconds(1),
            samplingInterval: TimeSpan.FromMilliseconds(5), maximumValueBytes: 700)).ToArray();
        await session.StartAsync(); await session.WaitForReadyAsync(); await Wait(() => inputs.All(input => input.TryGetValue(out _)));
        Check(session.ActiveAcquisitionGroupCount == 3, "Read plan ignored byte bounds when partitioning input batches.");
        var read = session.ReadAsync<byte[]>(new[] { "Explicit" }, maximumValueBytes: 700);
        try
        {
            await Wait(() => session.RejectedRequestCount > 0);
            Check(!session.InputCompletion.IsCompleted && session.OutstandingPayloadBytes <= 1000, "Transient byte pressure killed polling or exceeded its budget.");
            provider.ReadGate.TrySetResult(); await read;
            await Wait(() => session.OutstandingPayloadBytes == 0 && inputs.All(input => input.TryGetValue(out _)));
        }
        finally { provider.ReadGate.TrySetResult(); await session.StopAsync(); }
    }

    private sealed class RangeProvider : IRegisterTransport
    {
        public RegisterTransportCapabilities Capabilities { get; } = new();
        public IoResult Opening = IoResult.Offline();
        public int Opens;
        public IoResult Open() { Interlocked.Increment(ref Opens); return Opening; }
        public IoResult Close() => IoResult.Ok();
        public IoResult Probe() => IoResult.Ok();
        public IoResult Recover() => Open();
        public IoResult Read(RegisterRange range, Span<byte> data) { data.Clear(); return IoResult.Ok(range.UnitCount); }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> data) => IoResult.Ok(range.UnitCount);
        public IoResult ReadBits(RegisterBitRange range, Span<byte> data) => IoResult.Unsupported();
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> data) => IoResult.Unsupported();
        public void Dispose() { }
    }
    private static ControllerRuntime Range(RangeProvider provider, ControllerRuntimeOptions options)
    {
        var areas = new RegisterAreaCatalog(); areas.Register(new("W", RegisterAddressingMode.Unit, 16, 16));
        return new ControllerRuntime(areas, provider, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(1), options);
    }

    public static void PermanentFailuresPauseUntilExplicitRestart() => PermanentFailuresPauseUntilExplicitRestartAsync().GetAwaiter().GetResult();
    private static async Task PermanentFailuresPauseUntilExplicitRestartAsync()
    {
        var clock = new Clock();
        var provider = new RangeProvider { Opening = new(IoStatus.AccessDenied, uint.MaxValue, ErrorClass: ErrorClass.InvalidConfiguration) };
        using var runtime = Range(provider, new ControllerRuntimeOptions { TimeProvider = clock }); runtime.Start();
        await Wait(() => runtime.Health.State == ConnectionState.Offline && runtime.Health.NextRetryAt is null);
        Check(runtime.Health.NativeErrorCode == uint.MaxValue && runtime.Health.NextRetryAt is null, "Native status was truncated or permanent failure scheduled a retry.");
        clock.Advance(100000); await Task.Delay(20);
        Check(provider.Opens == 1, "Permanent configuration/access failure caused an automatic retry loop.");
        runtime.Stop(); provider.Opening = IoResult.Ok(); runtime.Start(); await Wait(() => runtime.IsConnected);
        Check(provider.Opens == 2, "Explicit repair/restart did not restore opening admission.");
    }

    public static void RetryHintsJitterAndPolicyBounds() => RetryHintsJitterAndPolicyBoundsAsync().GetAwaiter().GetResult();
    private static async Task RetryHintsJitterAndPolicyBoundsAsync()
    {
        var clock = new Clock(); var provider = new RangeProvider { Opening = IoResult.Offline() with { RetryAfter = TimeSpan.FromDays(10) } };
        using (var runtime = Range(provider, new ControllerRuntimeOptions { TimeProvider = clock, ReconnectInitialDelay = TimeSpan.FromMilliseconds(100),
            ReconnectMaximumDelay = TimeSpan.FromMilliseconds(500), ReconnectJitterRatio = .5 }))
        {
            runtime.Start(); await Wait(() => runtime.Health.State == ConnectionState.Offline && runtime.Health.NextRetryAt == DateTimeOffset.UnixEpoch.AddMilliseconds(500));
            Check(runtime.Health.NextRetryAt == DateTimeOffset.UnixEpoch.AddMilliseconds(500), "Provider retry hint bypassed the configured recovery cap.");
            clock.Advance(499); await Task.Delay(20); Check(provider.Opens == 1, "Retry ran before its monotonic deadline.");
            clock.Advance(1); await Wait(() => provider.Opens == 2); runtime.Stop();
        }
        clock = new Clock(); provider = new RangeProvider();
        using (var runtime = Range(provider, new ControllerRuntimeOptions { TimeProvider = clock, ReconnectInitialDelay = TimeSpan.FromMilliseconds(100),
            ReconnectMaximumDelay = TimeSpan.FromMilliseconds(500), ReconnectJitterRatio = .5 }))
        {
            runtime.Start(); await Wait(() => runtime.Health.State == ConnectionState.Offline && runtime.Health.NextRetryAt > DateTimeOffset.UnixEpoch);
            var delay = runtime.Health.NextRetryAt!.Value - DateTimeOffset.UnixEpoch;
            Check(delay >= TimeSpan.FromMilliseconds(50) && delay <= TimeSpan.FromMilliseconds(150), "Recovery jitter escaped its configured bounds."); runtime.Stop();
        }
        provider = new RangeProvider();
        using var brokenPolicy = Range(provider, new ControllerRuntimeOptions { ShouldRetryConnection = _ => throw new FormatException() });
        brokenPolicy.Start(); await Wait(() => brokenPolicy.Health.State == ConnectionState.Offline && brokenPolicy.Health.NextRetryAt is null);
        Check(brokenPolicy.Health.NextRetryAt is null, "Throwing classification policy produced a retry loop.");
    }

    public static void NativeMetricsCollectOffAcquisitionThread() => NativeMetricsCollectOffAcquisitionThreadAsync().GetAwaiter().GetResult();
    private static async Task NativeMetricsCollectOffAcquisitionThreadAsync()
    {
        int collector = 0; var values = new ConcurrentDictionary<string, long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, current) => { if (instrument.Meter.Name == "RegWeave.NodeSession") current.EnableMeasurementEvents(instrument); };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        { Check(Environment.CurrentManagedThreadId == collector, "Metric callback executed on acquisition."); values[instrument.Name] = value; });
        listener.Start();
        var provider = new Provider { ReadGate = Gate() }; var clock = new Clock();
        var session = new NodeSession<string>(provider, new NodeSessionOptions { MetricsEndpointName = "resource-test", TimeProvider = clock });
        await session.StartAsync(); await session.WaitForReadyAsync(); var read = session.ReadAsync<int>(new[] { "Data" });
        try
        {
            await Wait(() => provider.Reads == 1); Check(values.IsEmpty, "Operation invoked a metric listener inline.");
            collector = Environment.CurrentManagedThreadId; listener.RecordObservableInstruments();
            Check(values["regweave.native.request_bytes"] > 0, "Native byte pressure was not observable.");
            provider.Report(ConnectionState.Reconnecting); clock.Advance(500); provider.Report(ConnectionState.Online);
            Check(session.RecoveryCount == 1 && session.MaximumRecoveryDuration == TimeSpan.FromMilliseconds(500), "Recovery diagnostics confused access and source state.");
            provider.ReadGate.TrySetResult(); await read; await session.StopAsync();
            values.Clear(); collector = Environment.CurrentManagedThreadId; listener.RecordObservableInstruments();
            Check(values.IsEmpty, "Disposed native metrics retained endpoint callbacks.");
        }
        finally { provider.ReadGate.TrySetResult(); await session.StopAsync(); }
    }
}
