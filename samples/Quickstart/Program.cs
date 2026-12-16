using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Runtime;
using RegWeave.Transports;

var words = new RegisterAreaId("Demo.Words");
var catalog = new RegisterAreaCatalog();
catalog.Register(RegisterAreaDescriptor.Words(words, 16));

await using var device = new ControllerDevice("Demo", catalog, new InMemoryRegisterTransport(catalog));
var reading = device.Define<ushort>("TemperatureTenths", words, 0, RegisterAccess.ReadOnly);
var input = device.Input(reading, TimeSpan.FromMilliseconds(20), TimeSpan.FromSeconds(1));
var target = device.Define<ushort>("TargetTenths", words, 1);
var output = device.Output(target, OutputDeliveryPolicy.Command);
var cycle = new TaskInputImage();
var temperature = cycle.Bind(input);

using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
var cancellation = deadline.Token;
await device.StartAsync(cancellation);
await device.WaitForReadyAsync(cancellation);

// Let a display observe the same acquisitions used by the control cycle.
var observer = new TemperatureObserver(expected: 235);
using var subscription = input.Observe().Subscribe(observer);
device.SetSimulatedValue(reading, (ushort)235);
await observer.Observed.WaitAsync(cancellation);
Console.WriteLine("Observe: received the qualified simulated temperature.");

// The application owns the cycle. Capture once, then qualify the data before using it.
var maximumAge = TimeSpan.FromSeconds(1);
cycle.CaptureFor(output);
if (!cycle.IsQualified(maximumAge, TimeSpan.Zero) || temperature.Sample.Value != 235)
    throw new InvalidOperationException("The current decision has no usable temperature input.");
Console.WriteLine($"Cycle: {temperature.Sample.Value / 10.0:F1} °C.");

var intent = cycle.StageDecision(output, (ushort)240, maximumAge, TimeSpan.Zero);
var receipt = await output.CommitStagedAsync(intent, cancellation);
var delivery = await receipt.Completion.WaitAsync(cancellation);
if (delivery.Outcome != RegisterCommitOutcome.TransportSucceeded)
    throw new InvalidOperationException($"Write revision {delivery.Revision}: {delivery.Outcome}.");

var readReceipt = await device.ReadAsync(target, cancellation);
var readback = await readReceipt.Completion.WaitAsync(cancellation);
if (readback.Quality != SignalQuality.Good || !readback.HasValue || readback.Value != 240)
    throw new InvalidOperationException("The simulated target readback did not match.");
Console.WriteLine($"Write: {delivery.Outcome}, revision {delivery.Revision}; readback {readback.Value / 10.0:F1} °C.");

await device.StopAsync(cancellation);
cycle.Capture();
if (cycle.IsQualified(maximumAge, TimeSpan.Zero))
    throw new InvalidOperationException("The stopped endpoint must invalidate control eligibility.");
Console.WriteLine($"After stop: {input.ReadSnapshot().Quality}.");

await NativeNodes.RunAsync(cancellation);

sealed class TemperatureObserver(ushort expected) : IObserver<SignalSample<ushort>>
{
    private readonly TaskCompletionSource _observed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public Task Observed => _observed.Task;

    public void OnNext(SignalSample<ushort> sample)
    {
        if (!sample.IsGood || !sample.IsSinglePublication ||
            sample.Source != SignalObservationSource.ReadBack || sample.Value != expected)
            return;

        _observed.TrySetResult();
    }

    public void OnError(Exception error) => _observed.TrySetException(error);
    public void OnCompleted() => _observed.TrySetException(new InvalidOperationException("Observation ended early."));
}
