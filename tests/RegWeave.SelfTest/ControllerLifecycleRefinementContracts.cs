using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Runtime;
using System.Reactive.Linq;

internal static class ControllerLifecycleRefinementContracts
{
    public static void CachedSignalsRemainReadableAcrossDisposal()
    {
        foreach (bool simulation in new[] { false, true })
        foreach (bool started in new[] { false, true })
        {
            var catalog = new RegisterAreaCatalog();
            catalog.Register(RegisterAreaDescriptor.Bytes("Image", 8));
            using var entered = new ManualResetEventSlim();
            using var release = new ManualResetEventSlim(true);
            IRegisterTransport transport = simulation
                ? new RegWeave.Transports.InMemoryRegisterTransport(catalog) : new BlockedRead(entered, release);
            using var device = new ControllerDevice("Cache lifetime", catalog, transport, TimeSpan.FromMilliseconds(5));
            var definition = device.Define<int>("Value", "Image", 0);
            var input = device.Input(definition);
            var frame = device.Input(device.Define<byte[]>("Frame", "Image", 0, layout: new(8, 8)));
            if (simulation) device.SetSimulatedValue(definition, 42);
            var image = new TaskInputImage(); image.Bind(input); image.Bind(frame, new byte[8]);
            int completed = 0, observationErrors = 0;
            using var observer = input.Observe().Subscribe(_ => { }, _ => Interlocked.Increment(ref observationErrors),
                () => Interlocked.Increment(ref completed));
            if (started)
            {
                device.Start();
                if (!SpinWait.SpinUntil(() => input.GetValueOrNull().HasValue, TimeSpan.FromSeconds(3)))
                    throw new Exception("Input did not qualify before disposal.");
            }
            using var reading = new ManualResetEventSlim();
            using var done = new CancellationTokenSource();
            var reader = Task.Run(() =>
            {
                var readerImage = new TaskInputImage();
                readerImage.Bind(input); readerImage.Bind(frame, new byte[8]);
                reading.Set();
                while (!done.IsCancellationRequested) { input.TryRead(out _); readerImage.Capture(); }
            });
            try
            {
                if (!reading.Wait(TimeSpan.FromSeconds(3))) throw new Exception("Cache reader did not start.");
                device.Dispose();
                for (int i = 0; i < 100; i++)
                {
                    input.TryRead(out var sample);
                    var bytes = frame.ReadSnapshot(new byte[8]);
                    image.Capture();
                    if (sample.Quality != SignalQuality.Disconnected || bytes.Quality != SignalQuality.Disconnected
                        || input.GetValueOrNull().HasValue || image.IsQualified(TimeSpan.MaxValue, TimeSpan.MaxValue))
                        throw new Exception("A disposed endpoint retained qualified data, including unstarted simulation.");
                }
                bool rejected = false;
                try { input.ReadAsync().GetAwaiter().GetResult(); } catch (ObjectDisposedException) { rejected = true; }
                if (!rejected) throw new Exception("Safe cached reads reopened disposed direct I/O admission.");
                // Existing observers and first subscriptions created after disposal
                // still complete; safe cache reads must not retain a live stream.
                int lateCompleted = 0;
                using var lateObserver = frame.Observe().Subscribe(_ => { }, _ => Interlocked.Increment(ref observationErrors),
                    () => Interlocked.Increment(ref lateCompleted));
                if (!SpinWait.SpinUntil(() => completed == 1 && lateCompleted == 1, TimeSpan.FromSeconds(3))
                    || observationErrors != 0) throw new Exception("Disposal failed to complete observers cleanly.");
            }
            finally
            {
                done.Cancel(); reader.WaitAsync(TimeSpan.FromSeconds(3)).GetAwaiter().GetResult();
            }
        }
    }

    public static void StartAdmissionRejectsRetainedShutdown()
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(RegisterAreaDescriptor.Bytes("Image", 8));
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var transport = new BlockedRead(entered, release);
        var device = new ControllerDevice("blocked fixture", catalog, transport, TimeSpan.FromMilliseconds(5),
            new ControllerRuntimeOptions { ShutdownTimeout = TimeSpan.FromMilliseconds(50) });
        var signal = device.Input(device.Define<int>("Value", "Image", 0));
        try
        {
            device.StartAsync().GetAwaiter().GetResult();
            if (!entered.Wait(TimeSpan.FromSeconds(3))) throw new Exception("Read did not start.");
            try { device.StopAsync().GetAwaiter().GetResult(); }
            catch (OperationCanceledException) { }
            if (transport.Closed) throw new Exception("Stop closed an active native frame.");
            bool rejected = false;
            try { device.StartAsync().GetAwaiter().GetResult(); }
            catch (InvalidOperationException) { rejected = true; }
            if (!rejected) throw new Exception("StartAsync falsely admitted restart during retained shutdown.");
            if (signal.GetValueOrNull() is not null) throw new Exception("Shutdown retained qualified data.");
        }
        finally
        {
            release.Set();
            // The short test deadline deliberately models a slow native operation.
            var deadline = System.Diagnostics.Stopwatch.StartNew();
            while (device.Stop() != 0)
                if (deadline.Elapsed > TimeSpan.FromSeconds(3)) throw new Exception("Worker did not relinquish ownership.");
            device.Dispose();
        }
        if (!transport.Closed) throw new Exception("Late native completion did not close the transport.");
    }

    public static void NativeCleanupCannotBlockAsynchronousCallers()
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(RegisterAreaDescriptor.Bytes("Image", 8));
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim(true);
        using var closeEntered = new ManualResetEventSlim();
        using var closeRelease = new ManualResetEventSlim();
        var transport = new BlockedRead(entered, release, closeEntered, closeRelease);
        var device = new ControllerDevice("blocked cleanup", catalog, transport, TimeSpan.FromMilliseconds(5),
            new ControllerRuntimeOptions { ShutdownTimeout = TimeSpan.FromMilliseconds(75) });
        var signal = device.Input(device.Define<int>("Value", "Image", 0));
        Task? initialStop = null, retry = null, disposal = null;
        try
        {
            device.StartAsync().GetAwaiter().GetResult();
            if (!entered.Wait(TimeSpan.FromSeconds(3))) throw new Exception("Read did not start.");
            if (!SpinWait.SpinUntil(() => signal.GetValueOrNull().HasValue, TimeSpan.FromSeconds(3))) throw new Exception("Readback did not qualify.");
            initialStop = device.StopAsync();
            if (signal.GetValueOrNull().HasValue) throw new Exception("An asynchronous stop left control data qualified before its first await.");
            if (!closeEntered.Wait(TimeSpan.FromSeconds(3))) throw new Exception("Native cleanup did not start.");
            // The call itself must remain nonblocking even while cleanup holds the native lifecycle gate.
            retry = Task.Run(() => device.StopAsync());
            disposal = Task.Run(async () => await device.DisposeAsync());
            foreach (var pending in new[] { initialStop, retry, disposal })
            {
                if (Task.WhenAny(pending, Task.Delay(1500)).GetAwaiter().GetResult() != pending)
                    throw new Exception("An asynchronous lifetime caller blocked behind native cleanup.");
                if (!pending.IsCanceled && !pending.IsFaulted) throw new Exception("Blocked native cleanup was reported complete.");
                _ = pending.Exception;
            }
            if (transport.Closed) throw new Exception("Cleanup ownership was revoked.");
        }
        finally
        {
            closeRelease.Set();
            device.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(3)).GetAwaiter().GetResult();
        }
        if (!transport.Closed) throw new Exception("Retained cleanup did not finish.");
    }

    private sealed class BlockedRead(ManualResetEventSlim entered, ManualResetEventSlim release,
        ManualResetEventSlim? closeEntered = null, ManualResetEventSlim? closeRelease = null) : IRegisterTransport
    {
        internal bool Closed;
        public RegisterTransportCapabilities Capabilities { get; } = new(SupportsUnitRead: true, SupportsUnitWrite: true,
            SupportsBitRead: false, SupportsBitWrite: false);
        public IoResult Open() => IoResult.Ok();
        public IoResult Close() { closeEntered?.Set(); closeRelease?.Wait(); Closed = true; return IoResult.Ok(); }
        public IoResult Probe() => IoResult.Ok();
        public IoResult Recover() => IoResult.Ok();
        public IoResult Read(RegisterRange range, Span<byte> destination)
        { entered.Set(); release.Wait(); destination.Clear(); return IoResult.Ok(range.UnitCount); }
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source) => IoResult.Ok(range.UnitCount);
        public IoResult ReadBits(RegisterBitRange range, Span<byte> destination) => IoResult.Invalid("not supported");
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> source) => IoResult.Invalid("not supported");
        public void Dispose() { }
    }
}
