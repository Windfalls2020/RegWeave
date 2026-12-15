using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using RegWeave.Codecs;
using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Runtime;
using RegWeave.Transports;

internal static class FoundationContracts
{
    private static void Check(bool value, string reason) { if (!value) throw new Exception(reason); }
    private static void Wait(Func<bool> condition) => Check(SpinWait.SpinUntil(condition, TimeSpan.FromSeconds(5)), "Condition did not become true.");
    private static RegisterAreaCatalog Catalog()
    {
        var catalog = new RegisterAreaCatalog();
        foreach (string area in new[] { "Healthy", "Failed", "Output" }) catalog.Register(RegisterAreaDescriptor.Bytes(area, 512));
        return catalog;
    }

    public static void CommonEndpointAdmissionAndReadiness() => ReadinessAsync().GetAwaiter().GetResult();
    private static async Task ReadinessAsync()
    {
        var provider = new Ranges { BlockOpen = true };
        await using var device = new ControllerDevice("Range", Catalog(), provider);
        IControllerEndpoint endpoint = device;
        await endpoint.StartAsync();
        Check(provider.OpenEntered.Wait(TimeSpan.FromSeconds(3)), "Range connection did not start.");
        try
        {
            using var cancel = new CancellationTokenSource(25);
            try { await endpoint.WaitForReadyAsync(cancel.Token); throw new Exception("Readiness completed before native open."); }
            catch (OperationCanceledException) { }
            Check(provider.Closes == 0, "Canceled readiness wait closed active native ownership.");
        }
        finally { provider.OpenRelease.Set(); }
        await endpoint.WaitForReadyAsync().WaitAsync(TimeSpan.FromSeconds(3));
        Check(endpoint.State == ConnectionState.Online, "Range readiness did not publish Online.");
        await endpoint.StopAsync();
        await endpoint.StartAsync();
        await endpoint.WaitForReadyAsync().WaitAsync(TimeSpan.FromSeconds(3));

        var native = new Nodes();
        await using var session = new NodeSession<string>(native);
        endpoint = session;
        await endpoint.StartAsync();
        Check(!endpoint.WaitForReadyAsync().IsCompleted, "Native startup admission waited for connection.");
        using (var cancel = new CancellationTokenSource(25))
            try { await endpoint.WaitForReadyAsync(cancel.Token); throw new Exception("Blocked native readiness was admitted."); }
            catch (OperationCanceledException) { }
        Check(native.Disposals == 0, "Readiness cancellation disposed the native provider.");
        native.Release.TrySetResult();
        await endpoint.WaitForReadyAsync();
        Check(endpoint.State == ConnectionState.Online, "Native endpoint did not become ready.");
        await endpoint.StopAsync();
        await endpoint.StopAsync();
        Check(endpoint.State == ConnectionState.Disposed && native.Disposals == 1, "Repeated native stop lost final state or ownership.");
    }

    public static void AddressFailureIsolationAndDecisionFences()
    {
        var transport = new Ranges();
        using var device = new ControllerDevice("Shared bus", Catalog(), transport, TimeSpan.FromMilliseconds(5));
        var healthy = device.Input(device.Define<int>("Healthy", "Healthy", 0));
        var failed = device.Input(device.Define<int>("Failed", "Failed", 0));
        IOutputSignal<int> output = device.Output(device.Define<int>("Command", "Output", 0), OutputDeliveryPolicy.Command);
        IOutputSignal<int> independentOutput = device.Output(device.Define<int>("HealthyCommand", "Output", 8), OutputDeliveryPolicy.Command);
        var affectedDecision = new TaskInputImage(); affectedDecision.Bind(failed);
        var independentDecision = new TaskInputImage(); independentDecision.Bind(healthy);
        device.Start();
        Wait(() => healthy.GetValueOrNull().HasValue && failed.GetValueOrNull().HasValue);
        affectedDecision.CaptureFor(output);
        affectedDecision.StageDecision(output, 10, TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(3));
        independentDecision.CaptureFor(independentOutput);
        independentDecision.StageDecision(independentOutput, 12, TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(3));
        transport.AddressFailure = true;
        Wait(() => { failed.TryRead(out var sample); return sample.Quality == SignalQuality.CommunicationError; });
        Check(healthy.GetValueOrNull().HasValue && device.State == ConnectionState.Online && transport.Closes == 0,
            "One isolated address failure invalidated a healthy area or reset the transport.");
        Check(independentOutput.CommitAsync().GetAwaiter().GetResult().Outcome == OutputTransferOutcome.TransportSucceeded,
            "An unrelated queued decision was invalidated by an isolated address fault.");
        transport.AddressFailure = false;
        Wait(() => failed.GetValueOrNull().HasValue);
        var stale = output.CommitAsync().GetAwaiter().GetResult();
        Check(stale.Outcome == OutputTransferOutcome.NotAttempted && transport.Writes == 1,
            "A decision survived its input area's failure and recovery.");
        independentDecision.CaptureFor(output);
        independentDecision.StageDecision(output, 11, TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(3));
        Check(output.CommitAsync().GetAwaiter().GetResult().Outcome == OutputTransferOutcome.TransportSucceeded,
            "An unaffected source could not authorize a fresh command.");
        Check(device.Runtime.AddressFailureCount > 0, "Address failures were not counted.");
        // Direct partial-value and word-bit writes must honor the same fault scope
        // as queued typed outputs, including both phases of read-modify-write.
        var partial = new RegisterBinding(new("Failed", 32), BuiltInValueTypes.Int16, new(8, 2))
            { PhysicalUnitCountOverride = 4 };
        var wordBit = new RegisterBinding(new("Failed", 40), BuiltInValueTypes.Bit, new(8, 1), BitIndex: 0);
        long healthyGeneration = healthy.Acquisition.Generation;
        transport.AddressFailure = true;
        ExpectIsolatedFailure(() => device.Runtime.Write(partial, (short)1, WritePolicy.WriteThrough));
        ExpectIsolatedFailure(() => device.Runtime.WriteBit(wordBit, true, WritePolicy.WriteThrough));
        transport.AddressFailure = false;
        transport.WriteAddressFailure = true;
        ExpectIsolatedFailure(() => device.Runtime.WriteBit(wordBit, true, WritePolicy.WriteThrough));
        transport.WriteAddressFailure = false;
        Check(healthy.Acquisition.Generation == healthyGeneration && healthy.GetValueOrNull().HasValue
            && device.State == ConnectionState.Online && transport.Closes == 0,
            "An isolated direct read-modify-write error fenced an unrelated area or reset the endpoint.");
        transport.EndpointFailure = true;
        Wait(() => device.State == ConnectionState.Offline);
        Check(!healthy.GetValueOrNull().HasValue && !failed.GetValueOrNull().HasValue,
            "A true endpoint failure left a healthy control sample.");

        static void ExpectIsolatedFailure(Action operation)
        {
            try { operation(); throw new Exception("The isolated request failure was hidden."); }
            catch (IOException error) when (error.Message.Contains("Isolated", StringComparison.Ordinal)) { }
        }
    }

    public static void FaultedAutomaticOutputsAreRateLimited()
    {
        using var unbounded = new ControllerDevice("Default policy", Catalog(), new Ranges { WriteAddressFailure = true },
            TimeSpan.FromMilliseconds(2));
        var transport = new Ranges { WriteAddressFailure = true };
        using var bounded = new ControllerDevice("Address cooldown", Catalog(), transport, TimeSpan.FromMilliseconds(2),
            new ControllerRuntimeOptions { AutomaticOutputAddressRetryInterval = TimeSpan.FromSeconds(2) });
        var policy = OutputDeliveryPolicy.HeldState with
        { Interval = TimeSpan.FromMilliseconds(2), Recovery = OutputRecoveryPolicy.ReplayLatest };
        var baseline = unbounded.Output(unbounded.Define<int>("Retrying output", "Failed", 0), policy);
        var failed = bounded.Output(bounded.Define<int>("Interrupted output", "Failed", 0), policy);
        var healthy = bounded.Output(bounded.Define<int>("Other output", "Output", 0), policy);
        var command = bounded.Output(bounded.Define<int>("Command", "Failed", 8), OutputDeliveryPolicy.Command);
        unbounded.Start();
        bounded.Start();
        Wait(() => bounded.IsConnected && unbounded.IsConnected);

        baseline.Stage(1);
        var initial = failed.Stage(1);
        Wait(() => failed.TryGetTransfer(initial, out var receipt) && receipt.Outcome == OutputTransferOutcome.DeliveryUncertain);
        for (int i = 2; i < 25; i++)
        {
            baseline.Stage(i);
            failed.Stage(i);
            var healthyRevision = healthy.Stage(i);
            Wait(() => healthy.TryGetTransfer(healthyRevision, out var receipt) &&
                receipt.Outcome == OutputTransferOutcome.TransportSucceeded);
        }
        Wait(() => unbounded.Runtime.AddressFailureCount >= 21);
        Check(bounded.Runtime.AddressFailureCount == 1 && transport.Closes == 0,
            "Repeated desired revisions bypassed address cooldown or reset unrelated outputs.");

        transport.RejectWritesWithoutEffect = true;
        command.Stage(40);
        var result = command.CommitAsync().GetAwaiter().GetResult();
        Check(result.Result.Outcome == RegisterCommitOutcome.Rejected && result.Result.ConfirmedUnits == 0,
            "An explicit negative acknowledgement was flattened to an uncertain or unattempted write.");

        transport.WriteAddressFailure = false;
        var recovered = failed.Stage(100);
        Wait(() => failed.TryGetTransfer(recovered, out var receipt) &&
            receipt.Outcome == OutputTransferOutcome.TransportSucceeded);
        Check(bounded.Runtime.UncertainSignalWriteCount == 1 && bounded.Runtime.RejectedSignalWriteCount == 1,
            "The known rejection had the wrong delivery counters.");
    }

    public static void TimedOutReadDoesNotStarveHealthyReadsAcrossReconnect()
    {
        var provider = new Ranges { SessionReadTimeout = true };
        using var device = new ControllerDevice("Shared transport", Catalog(), provider, TimeSpan.FromMilliseconds(5),
            new ControllerRuntimeOptions
            {
                CyclicReadTimeoutRetryInterval = TimeSpan.FromSeconds(1),
                ReconnectInitialDelay = TimeSpan.FromMilliseconds(25)
            });
        var failed = device.Input(device.Define<int>("Unavailable unit", "Failed", 0));
        var healthy = device.Input(device.Define<int>("Healthy unit", "Healthy", 0));
        device.Start();

        Wait(() => Volatile.Read(ref provider.Closes) >= 1 && healthy.GetValueOrNull().HasValue);
        Check(device.Health.IsPeerVerified && !failed.GetValueOrNull().HasValue
            && Volatile.Read(ref provider.TimedOutReads) == 1 && device.Runtime.CyclicReadTimeoutDeferralCount == 1,
            "Reacquiring the healthy range required reusing unqualified data or retrying the failed request first.");

        provider.SessionReadTimeout = false;
        Wait(() => failed.GetValueOrNull().HasValue && healthy.GetValueOrNull().HasValue);
        Check(Volatile.Read(ref provider.Closes) == 1,
            "The bus reset again after recovering the timed-out route.");
    }

    public static void SharedReadTimeoutGroupsBackOffAndLeaveOtherRoutesEligible()
    {
        CheckSharedReadTimeoutGroup(IoFailureScope.Address);
        CheckSharedReadTimeoutGroup(IoFailureScope.Endpoint);
    }

    private static void CheckSharedReadTimeoutGroup(IoFailureScope scope)
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(RegisterAreaDescriptor.Words("FailedA", 16) with { CyclicReadRetryGroup = "Unit1" });
        catalog.Register(RegisterAreaDescriptor.Words("SiblingA", 16) with { CyclicReadRetryGroup = "Unit1" });
        catalog.Register(RegisterAreaDescriptor.Words("Healthy", 16));
        catalog.Register(RegisterAreaDescriptor.Words("FailedB", 16) with { CyclicReadRetryGroup = "Unit2" });
        var failures = new ConcurrentQueue<long>();
        int repaired = 0, siblingCallsBeforeRepair = 0, otherFailures = 0, healthyCalls = 0;
        var provider = new Ranges
        {
            BeforeRead = range =>
            {
                bool broken = Volatile.Read(ref repaired) == 0;
                if (range.Area.Value == "FailedA" && broken)
                {
                    failures.Enqueue(Stopwatch.GetTimestamp());
                    return IoResult.Timeout() with { FailureScope = scope };
                }

                if (range.Area.Value == "FailedB" && broken)
                {
                    Interlocked.Increment(ref otherFailures);
                    return IoResult.Timeout() with { FailureScope = scope };
                }

                if (range.Area.Value == "SiblingA" && broken)
                    Interlocked.Increment(ref siblingCallsBeforeRepair);
                if (range.Area.Value == "Healthy") Interlocked.Increment(ref healthyCalls);
                return null;
            }
        };
        using var device = new ControllerDevice("Several RTU routes", catalog, provider, TimeSpan.FromMilliseconds(5),
            new ControllerRuntimeOptions
            {
                CyclicReadTimeoutRetryInterval = TimeSpan.FromMilliseconds(75),
                CyclicReadTimeoutRetryMaximumInterval = TimeSpan.FromMilliseconds(300),
                ReconnectInitialDelay = TimeSpan.FromMilliseconds(5)
            });
        var a = device.Input(device.Define<short>("A", "FailedA", 0));
        var sibling = device.Input(device.Define<short>("Sibling", "SiblingA", 0));
        var healthy = device.Input(device.Define<short>("Healthy", "Healthy", 0));
        var b = device.Input(device.Define<short>("B", "FailedB", 0));
        device.Start();
        Wait(() => failures.Count >= 4 && Volatile.Read(ref healthyCalls) >= 4 && Volatile.Read(ref otherFailures) >= 2);
        var times = failures.ToArray();
        Check(Stopwatch.GetElapsedTime(times[0], times[1]) >= TimeSpan.FromMilliseconds(70)
            && Stopwatch.GetElapsedTime(times[1], times[2]) >= TimeSpan.FromMilliseconds(145)
            && Stopwatch.GetElapsedTime(times[2], times[3]) >= TimeSpan.FromMilliseconds(295),
            "The timed-out route did not increase its retry delay.");
        Check(Volatile.Read(ref siblingCallsBeforeRepair) == 0 && !sibling.GetValueOrNull().HasValue,
            "A second table on the timed-out route bypassed the deferral.");
        Check(scope == IoFailureScope.Address ? provider.Closes == 0 : provider.Closes >= 6,
            "The timeout scope did not govern endpoint recovery.");
        Volatile.Write(ref repaired, 1);
        Wait(() => a.GetValueOrNull().HasValue && b.GetValueOrNull().HasValue &&
                   sibling.GetValueOrNull().HasValue && healthy.GetValueOrNull().HasValue);
    }

    public static void RangeFailureDiagnosticsAreBoundedAndDirectional()
    {
        var provider = new Ranges { AddressFailure = true, WriteAddressFailure = true };
        using var device = new ControllerDevice("Failure diagnostics", Catalog(), provider, scanInterval: null, options:
            new ControllerRuntimeOptions { RangeFailureDiagnosticsCapacity = 2 });
        var read = device.Define<int>("Read", "Failed", 0);
        var write = device.Output(device.Define<int>("Write", "Failed", 0), OutputDeliveryPolicy.Command);
        var other = device.Output(device.Define<int>("Other", "Failed", 4), OutputDeliveryPolicy.Command);
        device.Start();
        device.WaitForReadyAsync().WaitAsync(TimeSpan.FromSeconds(3)).GetAwaiter().GetResult();

        var readResult = device.ReadAsync(read).GetAwaiter().GetResult().Result;
        Check(!readResult.HasValue, "A failed read became usable.");
        write.Stage(17);
        var uncertain = write.CommitAsync().GetAwaiter().GetResult().Result;
        Check(uncertain.Outcome == RegisterCommitOutcome.DeliveryUncertain, "Ambiguous delivery was flattened.");
        var original = device.Runtime.GetRangeFailureDiagnostics();
        Check(original.Entries.Length == 2 && original.UntrackedCount == 0
            && original.Entries.Count(entry => entry.Key.IsWrite) == 1
            && original.Entries.All(entry => entry.Key.Range.StartUnit == 0 && entry.Key.NativeCode == 2
                && !entry.Key.WriteNotApplied && entry.Value == 1),
            "Same-range read and write failures were not recorded independently.");

        provider.RejectWritesWithoutEffect = true;
        other.Stage(42);
        var rejected = other.CommitAsync().GetAwaiter().GetResult().Result;
        Check(rejected.Outcome == RegisterCommitOutcome.Rejected, "Known rejection was flattened.");
        var bounded = device.Runtime.GetRangeFailureDiagnostics();
        Check(bounded.Entries.Length == 2 && bounded.UntrackedCount == 1 && original.UntrackedCount == 0,
            "New failure signatures exceeded the limit or modified an earlier snapshot.");
    }

    public static void ScopedReadTimeoutAndSessionLoss()
    {
        var provider = new Ranges { ScopedTimeout = true };
        using var device = new ControllerDevice("Shared endpoint", Catalog(), provider, TimeSpan.FromMilliseconds(5),
            new ControllerRuntimeOptions { CyclicReadAddressRetryInterval = TimeSpan.FromMilliseconds(250) });
        var healthy = device.Input(device.Define<int>("Healthy unit", "Healthy", 0));
        var failed = device.Input(device.Define<int>("Unavailable unit", "Failed", 0));
        device.Start();
        Wait(() => healthy.GetValueOrNull().HasValue && device.Runtime.LastAddressFailure?.Status == IoStatus.Timeout);
        Check(!failed.GetValueOrNull().HasValue && provider.Closes == 0, "Route-local failure closed a viable session.");
        Wait(() => device.Runtime.ProviderReadCount >= 24);
        Check(device.Runtime.AddressFailureCount < 6, "Isolated failed acquisition was not throttled.");
        provider.ScopedTimeout = false;
        Wait(() => failed.GetValueOrNull().HasValue);
        provider.EndpointFailure = true;
        Wait(() => device.State == ConnectionState.Offline && !healthy.GetValueOrNull().HasValue && !failed.GetValueOrNull().HasValue);
    }

    public static void AdjacentReadFaultIsolation()
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(RegisterAreaDescriptor.Bits("Inputs", 64) with { CyclicReadBoundaryUnits = 32 });
        catalog.Register(RegisterAreaDescriptor.Bits("Outputs", 64));
        var transport = new AdjacentDevices();
        using var device = new ControllerDevice("Partially available I/O", catalog, transport, TimeSpan.FromMilliseconds(5),
            new ControllerRuntimeOptions { CyclicReadAddressRetryInterval = TimeSpan.FromMilliseconds(250) });
        var healthy = device.Input(device.Define<bool>("Healthy input", "Inputs", 31));
        var interrupted = device.Input(device.Define<bool>("Interrupted input", "Inputs", 32));
        var output = device.Output(device.Define<bool>("Independent lamp", "Outputs", 4), OutputDeliveryPolicy.HeldState);
        device.Start();

        Wait(() => healthy.GetValueOrNull() == true && device.Runtime.AddressFailureCount > 0);
        Check(interrupted.ReadSnapshot().Quality == SignalQuality.CommunicationError
              && device.Runtime.LastAddressFailure?.NativeCode == -28150,
            "A failed range advertised valid input or lost its diagnostic.");
        Check(device.Runtime.ScanPlan.Snapshot().Reads.Select(block => block.StartUnit).SequenceEqual(new long[] { 31, 32 }),
            "A read crossed the boundary between adjacent devices.");
        var revision = output.Stage(true);
        Wait(() => output.TryGetTransfer(revision, out var receipt) &&
            receipt.Outcome == OutputTransferOutcome.TransportSucceeded);
        Check(device.IsConnected && transport.Closes == 0, "A disconnected range stopped an unrelated lamp or closed the endpoint.");
        Wait(() => Volatile.Read(ref transport.HealthyReads) >= 6);
        Check(Volatile.Read(ref transport.FailedReads) < Volatile.Read(ref transport.HealthyReads),
            "The interrupted range was retried at the healthy input rate.");

        transport.Interrupted = false;
        Wait(() => interrupted.GetValueOrNull() == true);
        Check(healthy.GetValueOrNull() == true && transport.Closes == 0,
            "Restoring an isolated range required reconnecting or invalidated its neighbour.");
    }

    private sealed class AdjacentDevices : IRegisterTransport
    {
        public volatile bool Interrupted = true;
        public int HealthyReads, FailedReads, Closes;
        public RegisterTransportCapabilities Capabilities { get; } = new(SupportsBitRead: true, SupportsBitWrite: true);
        public IoResult Open() => IoResult.Ok();
        public IoResult Probe() => IoResult.Ok();
        public IoResult Recover() => Open();
        public IoResult Close() { Interlocked.Increment(ref Closes); return IoResult.Ok(); }
        public IoResult ReadBits(RegisterBitRange range, Span<byte> data)
        {
            if (range.StartBit >= 32)
            {
                Interlocked.Increment(ref FailedReads);
                if (Interrupted)
                    return IoResult.Native(-28150, "Interrupted address range.") with { FailureScope = IoFailureScope.Address };
            }
            else Interlocked.Increment(ref HealthyReads);
            data[0] = 1;
            return IoResult.Ok(range.BitCount);
        }
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> data) => IoResult.Ok(range.BitCount);
        public IoResult Read(RegisterRange range, Span<byte> data) => IoResult.Unsupported();
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> data) => IoResult.Unsupported();
        public void Dispose() { }
    }

    public static void UnknownProtocolFailureFencesTheEndpoint()
    {
        var transport = new Ranges { Capabilities = new(AutomaticRecoveryAfterFailures: 0) };
        using var device = new ControllerDevice("Conservative faults", Catalog(), transport, TimeSpan.FromMilliseconds(5));
        var healthy = device.Input(device.Define<int>("Healthy", "Healthy", 0));
        device.Input(device.Define<int>("Failed", "Failed", 0));
        IOutputSignal<int> command = device.Output(device.Define<int>("Command", "Output", 0), OutputDeliveryPolicy.Command);
        var image = new TaskInputImage(); image.Bind(healthy);
        device.Start(); Wait(() => healthy.GetValueOrNull().HasValue);
        image.CaptureFor(command);
        image.StageDecision(command, 1, TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(3));
        long generation = healthy.Acquisition.Generation;
        transport.ProtocolFailure = true;
        Wait(() => healthy.Acquisition.Generation != generation);
        transport.ProtocolFailure = false;
        Wait(() => healthy.GetValueOrNull().HasValue && device.State == ConnectionState.Online);
        bool rejected;
        try { rejected = command.CommitAsync().GetAwaiter().GetResult().Outcome == OutputTransferOutcome.NotAttempted; }
        catch (InvalidOperationException error) when (error.Message.Contains("eligibility", StringComparison.OrdinalIgnoreCase)) { rejected = true; }
        Check(rejected && transport.Writes == 0,
            "An endpoint-scoped protocol error revived a pre-fault decision after the next successful read.");
    }

    public static void OwnedFrameCaptureAndAllocation()
    {
        var catalog = Catalog();
        using var device = new ControllerDevice("Frame", catalog, new InMemoryRegisterTransport(catalog));
        var definition = device.Define<byte[]>("Frame", "Healthy", 0, layout: new(8, 512));
        var input = device.Input(definition);
        var frame = new byte[512]; BinaryPrimitives.WriteInt32LittleEndian(frame, 1234);
        device.SetSimulatedValue(definition, frame);
        var image = new TaskInputImage();
        var buffer = new byte[512];
        var slot = image.Bind(input, buffer);
        bool overlapsRejected = false;
        try { image.Bind(input, buffer); } catch (ArgumentException) { overlapsRejected = true; }
        Check(overlapsRejected, "Two input slots were allowed to overwrite the same task-owned memory.");
        image.Capture();
        Check(slot.Sample.IsSinglePublication && BinaryPrimitives.ReadInt32LittleEndian(slot.Sample.Value.Span) == 1234,
            "Caller-owned capture lost data or publication metadata.");
        input.TryRead(out var detached);
        buffer[0] = 0;
        Check(detached.Value[0] == frame[0], "Owned destination mutated the detached read or source cache.");
        image.Capture();
        var codec = new FrameCodec();
        var payload = input.Map(codec);
        for (int i = 0; i < 100; i++) { image.Capture(); _ = payload.ReadSnapshot(); }
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 2000; i++)
        {
            image.Capture();
            if (payload.ReadSnapshot().Value != 1234) throw new Exception("Payload decode changed.");
        }
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Check(allocated == 0, $"Warm owned capture/payload decoding allocated {allocated} bytes.");
        bool rejected = false;
        try { input.ReadSnapshot(new byte[1]); } catch (ArgumentException) { rejected = true; }
        Check(rejected, "A short destination silently truncated the frame.");
        Console.WriteLine("METRIC: 2000 owned 512-byte frame captures + payload decodes: 0 reading-thread allocated bytes.");
    }

    public static void UncertainQualityRemainsUnusable()
    {
        var sample = SignalSample<int>.FromReadBack(42, DateTimeOffset.UtcNow, TimeSpan.Zero, 1, SignalQuality.Uncertain)
            .WithSourceMetadata(DateTimeOffset.UtcNow, nativeStatusCode: 0x40000000);
        var source = new Point(sample);
        var image = new TaskInputImage(); image.Bind(source);
        image.Capture();
        Check(sample.HasValue && !sample.IsGood && !image.IsQualified(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1)),
            "Uncertain data was promoted to normal control eligibility.");
        source.Map(value => value + 1).TryRead(out var projected);
        Check(projected.Quality == SignalQuality.Uncertain
            && projected.NativeStatusCode == sample.NativeStatusCode, "Projection lost uncertain status/provenance.");
    }

    public static void MetricsCollectorsDoNotExecuteOnAcquisition()
    {
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meter) =>
        { if (instrument.Meter.Name == "RegWeave.ControllerRuntime") meter.EnableMeasurementEvents(instrument); };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, state) =>
        { if (instrument.Name == "regweave.scan.passes") { entered.Set(); release.Wait(); } });
        listener.Start();
        using var device = new ControllerDevice("Metrics", Catalog(), new Ranges(), TimeSpan.FromMilliseconds(5),
            new() { MetricsEndpointName = "fixture.shared_bus" });
        var signal = device.Input(device.Define<int>("Value", "Healthy", 0));
        device.Start(); Wait(() => signal.GetValueOrNull().HasValue);
        var collect = Task.Run(listener.RecordObservableInstruments);
        try
        {
            Check(entered.Wait(TimeSpan.FromSeconds(3)), "Collector did not receive runtime metrics.");
            long scans = device.Runtime.ScanCount;
            Wait(() => device.Runtime.ScanCount > scans + 3);
        }
        finally { release.Set(); collect.GetAwaiter().GetResult(); }
        device.Dispose();
        entered.Reset();
        listener.RecordObservableInstruments();
        Check(!entered.IsSet, "Disposed runtime retained its observable metric callbacks.");
    }

    private sealed class FrameCodec : IPayloadCodec<int>
    {
        public int ByteCount => 512;
        public int Decode(ReadOnlySpan<byte> bytes) => BinaryPrimitives.ReadInt32LittleEndian(bytes);
        public void Encode(int value, Span<byte> bytes) { bytes.Clear(); BinaryPrimitives.WriteInt32LittleEndian(bytes, value); }
    }
    private sealed class Point(SignalSample<int> sample) : ICachedSignal<int>
    {
        public string SignalId => "Uncertain";
        public Guid EndpointInstanceId { get; } = Guid.NewGuid();
        public bool TryRead(out SignalSample<int> value) { value = sample; return value.HasValue; }
    }
    private sealed class Nodes : INodeTransport<string>
    {
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int Disposals;
        public NodeCapabilities Capabilities => NodeCapabilities.None;
        public int MaxBatchSize => 1;
        public async ValueTask OpenAsync(CancellationToken token) => await Release.Task;
        public ValueTask DisposeAsync() { Disposals++; return ValueTask.CompletedTask; }
    }
    private sealed class Ranges : IRegisterTransport
    {
        public volatile bool AddressFailure, WriteAddressFailure, EndpointFailure, ProtocolFailure, ScopedTimeout, RejectWritesWithoutEffect;
        public Func<RegisterRange, IoResult?>? BeforeRead;
        public volatile bool SessionReadTimeout;
        public int TimedOutReads;
        public bool BlockOpen;
        public readonly ManualResetEventSlim OpenEntered = new(), OpenRelease = new();
        public int Closes, Writes;
        public RegisterTransportCapabilities Capabilities { get; init; } = new(AutomaticRecoveryAfterFailures: 1);
        public IoResult Open() { OpenEntered.Set(); if (BlockOpen) OpenRelease.Wait(); return IoResult.Ok(); }
        public IoResult Close() { Interlocked.Increment(ref Closes); return IoResult.Ok(); }
        public IoResult Probe() => EndpointFailure ? IoResult.Offline() : IoResult.Ok();
        public IoResult Recover() => Open();
        public IoResult Read(RegisterRange range, Span<byte> bytes)
        {
            if (EndpointFailure) return IoResult.Offline();
            if (BeforeRead?.Invoke(range) is { } requested) return requested;
            if (range.Area.Value == "Failed" && SessionReadTimeout)
            {
                Interlocked.Increment(ref TimedOutReads);
                return IoResult.Timeout("Uncorrelated response timeout");
            }
            if (range.Area.Value == "Failed" && ScopedTimeout)
                return IoResult.Timeout("Provider verified the route-local timeout") with { FailureScope = IoFailureScope.Address };
            if (range.Area.Value == "Failed" && ProtocolFailure) return IoResult.ProtocolError(3, "Unknown framing fault");
            if (range.Area.Value == "Failed" && AddressFailure)
                return IoResult.ProtocolError(2, "Isolated peer exception") with { FailureScope = IoFailureScope.Address };
            bytes.Clear(); return IoResult.Ok(range.UnitCount);
        }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> bytes)
        {
            Interlocked.Increment(ref Writes);
            return range.Area.Value == "Failed" && WriteAddressFailure
                ? IoResult.ProtocolError(2, "Isolated write rejection") with
                { FailureScope = IoFailureScope.Address, WriteNotApplied = RejectWritesWithoutEffect }
                : IoResult.Ok(range.UnitCount);
        }
        public IoResult ReadBits(RegisterBitRange range, Span<byte> bytes) => IoResult.Unsupported();
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> bytes) => IoResult.Unsupported();
        public void Dispose() { OpenRelease.Set(); OpenEntered.Dispose(); OpenRelease.Dispose(); }
    }
}
