using System.Runtime.CompilerServices;
using System.Threading.Channels;
using RegWeave.Core;
using RegWeave.Runtime;

internal static class SignalGenerationContracts
{
    public static void ProjectedAndExternalInputs()
    {
        var transport = new Transport();
        using var destination = Create(transport);
        var output = destination.BindOutput(Word(0), Policy());
        var register = destination.BindInput(Word(1), TimeSpan.FromMinutes(1));
        var projection = register.Map(value => (int)value + 10);
        var external = new ExternalPoint(true);
        var image = new TaskInputImage();
        image.Bind(projection);
        image.Bind(external);
        Check(ReferenceEquals(register.Acquisition, projection.Acquisition), "Projection replaced its source generation domain.");
        destination.Start();
        destination.ReadRaw(new("W", 1, 1));
        image.CaptureFor(output);
        image.StageDecision(output, (ushort)10, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1));
        output.CommitConfirmed();
        Check(transport.Writes == 1, "Projected or external inputs could not authorize a fresh decision.");
        external.ChangeDuringRead = true;
        ExpectInvalid(() => image.CaptureFor(output));
        ExpectInvalid(() => image.StageDecision(output, (ushort)11, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1)));

        var untracked = new ExternalPoint(false).Map(value => value * 2);
        var ordinary = new TaskInputImage();
        ordinary.Bind(untracked);
        ordinary.Capture();
        Check(ordinary.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "Ordinary capture required generation tracking.");
        try { ordinary.CaptureFor(output); }
        catch (NotSupportedException) { return; }
        throw new Exception("Untracked projection authorized a guarded decision.");
    }

    public static void NativeOutageAndRestart() => NativeOutageAndRestartAsync().GetAwaiter().GetResult();
    private static async Task NativeOutageAndRestartAsync()
    {
        var registrations = Channel.CreateUnbounded<Action<SignalSample<int>>>();
        await using var source = SubscriptionSignal<int>.FromCallback("Robot.Position", async (publish, token) =>
        {
            await registrations.Writer.WriteAsync(publish, token);
            await Task.Delay(Timeout.Infinite, token);
        }, TimeSpan.FromMinutes(1));
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        source.Start();
        var publish = await registrations.Reader.ReadAsync(deadline.Token);
        publish(Sample(7));
        var transport = new Transport { BlockReads = true };
        using var destination = Create(transport);
        var output = destination.BindOutput(Word(0), Policy());
        var projection = source.Map(value => (ushort)(value * 2));
        var image = new TaskInputImage();
        var input = image.Bind(projection);
        destination.Start();
        var blocker = Task.Run(() => destination.ReadRaw(new("W", 1, 1)));
        Check(transport.Entered.Wait(5000), "Blocking command never started.");
        Task<RegisterWriteReceipt> queued;
        try
        {
            image.CaptureFor(output);
            image.StageDecision(output, input.Sample.Value, TimeSpan.FromMinutes(1), TimeSpan.Zero);
            queued = output.CommitAsync();
            publish(SignalSample<int>.Unavailable(SignalQuality.Disconnected));
            publish(Sample(9));
            Check(!image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "Recovered subscription revived the old input image.");
            image.CaptureFor(output); // Must preserve the old guard already held by the queued command.
        }
        finally { transport.Release.Set(); }
        await blocker;
        var final = await (await queued).Completion;
        Check(final.Outcome == RegisterCommitOutcome.NotAttempted && transport.Writes == 0, "A pre-outage decision reached hardware.");
        image.StageDecision(output, input.Sample.Value, TimeSpan.FromMinutes(1), TimeSpan.Zero);
        output.CommitConfirmed();
        Check(transport.Writes == 1, "Fresh native decision could not dispatch.");
        await source.StopAsync(deadline.Token);
        source.Start();
        var restarted = await registrations.Reader.ReadAsync(deadline.Token);
        restarted(Sample(11));
        publish(Sample(99));
        Check(!image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "Subscription restart revived a captured image.");
        image.CaptureFor(output);
        Check(input.Sample.Value == 22, "Old callback entered the new acquisition generation.");
        image.StageDecision(output, input.Sample.Value, TimeSpan.FromMinutes(1), TimeSpan.Zero);
        output.CommitConfirmed();
        Check(transport.Writes == 2, "Fresh restarted decision did not dispatch exactly once.");
    }

    public static void SessionStopInvalidatesBeforeCleanup() => SessionStopInvalidatesBeforeCleanupAsync().GetAwaiter().GetResult();
    private static async Task SessionStopInvalidatesBeforeCleanupAsync()
    {
        var provider = new NodeProvider();
        await using var session = new NodeSession<string>(provider);
        var signal = session.Input<int>("Temperature", "Plant.Temperature", TimeSpan.FromMinutes(1));
        await session.StartAsync();
        await session.WaitForReadyAsync();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await provider.Entered.Task.WaitAsync(deadline.Token);
        Check(SpinWait.SpinUntil(() => signal.GetValueOrNull() == 7, 5000), "Native subscription never published.");
        var image = new TaskInputImage();
        image.Bind(signal.Map(value => value * 2));
        image.Capture();
        Check(image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "Initial native image was unavailable.");
        var shutdown = session.StopAsync();
        try
        {
            Check(!image.IsQualified(TimeSpan.FromMinutes(1), TimeSpan.Zero), "Session shutdown left a captured image usable.");
            Check(signal.TryRead(out var sample) && sample.Quality == SignalQuality.Disconnected,
                "Session shutdown left cached feedback qualified during cleanup.");
            await provider.CleanupEntered.Task.WaitAsync(deadline.Token);
            Check(!shutdown.IsCompleted, "Session released ownership before iterator cleanup.");
        }
        finally { provider.ReleaseCleanup.TrySetResult(); }
        await shutdown.WaitAsync(deadline.Token);
        Check(session.State == ConnectionState.Disposed, "Endpoint input cleanup was not owned by its session.");
    }

    private static SignalSample<int> Sample(int value) => SignalSample<int>.FromReadBack(value, DateTimeOffset.UtcNow, TimeSpan.Zero, 1);
    private static void Check(bool condition, string message) { if (!condition) throw new Exception(message); }
    private static void ExpectInvalid(Action action) { try { action(); } catch (InvalidOperationException) { return; } throw new Exception("Expected a rejected decision."); }
    private static OutputDeliveryPolicy Policy() => new(OutputDeliveryMode.ExplicitCommit, TimeSpan.Zero,
        OutputRecoveryPolicy.RequireRestage, OutputOwnership.Exclusive, OutputSemantics.NonIdempotentCommand);
    private static RegisterDefinition<ushort> Word(int index) => new($"W{index}",
        new(new("W", index), BuiltInValueTypes.UInt16, new(16, 1)), RegisterAccess.ReadWrite);
    private static ControllerRuntime Create(Transport transport)
    {
        var areas = new RegisterAreaCatalog();
        areas.Register(new("W", RegisterAddressingMode.Unit, 16, 4));
        return new(areas, transport);
    }

    private sealed class ExternalPoint(bool tracked) : ICachedSignal<int>, ISignalGeneration
    {
        private long _generation;
        public bool ChangeDuringRead;
        public string SignalId => "External.Temperature";
        public Guid EndpointInstanceId { get; } = Guid.NewGuid();
        public ISignalGeneration? Acquisition => tracked ? this : null;
        public long Generation => Interlocked.Read(ref _generation);
        public bool IsCurrent(long generation) => generation == Generation;
        public bool TryRead(out SignalSample<int> sample)
        {
            if (ChangeDuringRead) Interlocked.Increment(ref _generation);
            sample = Sample(7);
            return true;
        }
    }

    private sealed class NodeProvider : INodeTransport<string>
    {
        public NodeCapabilities Capabilities => NodeCapabilities.Subscribe;
        public int MaxBatchSize => 1;
        public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource CleanupEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseCleanup = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public ValueTask OpenAsync(CancellationToken cancellationToken) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        public async IAsyncEnumerable<SignalSample<T>> ObserveAsync<T>(string node, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            try
            {
                Entered.TrySetResult();
                yield return SignalSample<T>.FromReadBack((T)(object)7, DateTimeOffset.UtcNow, TimeSpan.Zero, 1);
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }
            finally
            {
                CleanupEntered.TrySetResult();
                await ReleaseCleanup.Task;
            }
        }
    }

    private sealed class Transport : IRegisterTransport
    {
        public bool BlockReads;
        public int Writes;
        public readonly ManualResetEventSlim Entered = new(), Release = new();
        public RegisterTransportCapabilities Capabilities { get; } = new(true, true, true, true);
        public IoResult Open() => IoResult.Ok();
        public IoResult Close() => IoResult.Ok();
        public IoResult Probe() => IoResult.Ok();
        public IoResult Recover() => IoResult.Ok();
        public IoResult Read(RegisterRange range, Span<byte> data)
        {
            if (BlockReads) { Entered.Set(); Check(Release.Wait(5000), "Native read was never released."); }
            data.Clear();
            return IoResult.Ok(range.UnitCount);
        }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> data) { Interlocked.Increment(ref Writes); return IoResult.Ok(range.UnitCount); }
        public IoResult ReadBits(RegisterBitRange range, Span<byte> data) { data.Clear(); return IoResult.Ok(range.BitCount); }
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> data) => IoResult.Ok(range.BitCount);
        public void Dispose() { }
    }
}
