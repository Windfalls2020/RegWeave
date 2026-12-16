using RegWeave.Core;
using RegWeave.Devices;

internal sealed class Exercise<T>(T expected) : IObserver<SignalSample<T>>
{
    private readonly TaskCompletionSource<T> _observed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public static async Task RunAsync(ControllerDevice device, RegisterDefinition<T> definition, T simulatedValue)
    {
        await using var owner = device;
        var input = device.Input(definition);
        var observer = new Exercise<T>(simulatedValue);
        using var updates = input.Observe().Subscribe(observer);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        await device.StartAsync();
        await device.WaitForReadyAsync(deadline.Token);
        device.SetSimulatedValue(definition, simulatedValue);
        await observer._observed.Task.WaitAsync(deadline.Token);
        if (!input.TryGetValue(out var cached) || !EqualityComparer<T>.Default.Equals(cached, simulatedValue))
            throw new InvalidOperationException("The qualified cache did not contain the simulated value.");

        await device.StopAsync(deadline.Token);
        Console.WriteLine($"{device.Name}: observed and read {cached}, then stopped.");
    }

    public void OnNext(SignalSample<T> sample)
    {
        if (sample.IsGood && sample.IsSinglePublication && sample.Source == SignalObservationSource.ReadBack &&
            EqualityComparer<T>.Default.Equals(sample.Value, expected))
            _observed.TrySetResult(sample.Value);
    }

    public void OnError(Exception error) => _observed.TrySetException(error);
    public void OnCompleted() => _observed.TrySetException(new InvalidOperationException("Observation ended before the sample arrived."));
}
