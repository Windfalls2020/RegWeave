using RegWeave.Core;
using RegWeave.Runtime;

internal static class NativeNodes
{
    public static async Task RunAsync(CancellationToken cancellation)
    {
        await using var session = new NodeSession<string>(new SimulatedNodes());
        await session.StartAsync(cancellation);
        await session.WaitForReadyAsync(cancellation);

        var nodes = new[] { "Demo.Temperature", "Demo.Unavailable" };
        var samples = await session.ReadAsync<double>(nodes, cancellation);
        if (!samples[0].IsGood || samples[1].HasValue)
            throw new InvalidOperationException("Each node must retain its own quality.");

        Console.WriteLine($"Native nodes: {samples[0].Value:F1} °C ({samples[0].Quality}), {samples[1].Quality}.");
        await session.StopAsync(cancellation);
    }

    // The adapter defines the node identity and maps its own value and quality.
    private sealed class SimulatedNodes : INodeTransport<string>
    {
        public NodeCapabilities Capabilities => NodeCapabilities.Read;
        public int MaxBatchSize => 8;

        public ValueTask OpenAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.CompletedTask;
        }

        public ValueTask<SignalSample<T>[]> ReadAsync<T>(ReadOnlyMemory<string> nodes, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var results = new SignalSample<T>[nodes.Length];
            var now = DateTimeOffset.UtcNow;
            for (int i = 0; i < results.Length; i++)
            {
                results[i] = nodes.Span[i] == "Demo.Temperature" && typeof(T) == typeof(double)
                    ? SignalSample<T>.FromReadBack((T)(object)23.5, now, TimeSpan.Zero, 1)
                        .WithSourceMetadata(now, nativeStatusCode: 0)
                    : SignalSample<T>.Unavailable(SignalQuality.InvalidData);
            }
            return ValueTask.FromResult(results);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
