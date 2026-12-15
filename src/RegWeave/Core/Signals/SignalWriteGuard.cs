namespace RegWeave.Core;

/// <summary>Immutable decision eligibility captured by TaskInputImage. Providers verify the
/// target when staging and recheck IsCurrent immediately before physical dispatch.</summary>
public sealed class SignalWriteGuard
{
    private readonly object _target;
    private readonly ISignalGeneration _output;
    private readonly (ISignalGeneration Source, long Generation)[] _inputs;
    private readonly TimeProvider _clock;
    private readonly long _captureStart;
    private readonly TimeSpan _remainingAge;
    internal long OutputGeneration { get; }

    internal SignalWriteGuard(object target, ISignalGeneration output, long outputGeneration,
        (ISignalGeneration Source, long Generation)[] inputs, TimeProvider clock, long captureStart, TimeSpan remainingAge)
    {
        _target = target; _output = output; OutputGeneration = outputGeneration;
        _inputs = inputs; _clock = clock; _captureStart = captureStart; _remainingAge = remainingAge;
    }

    /// <summary>Whether this decision was captured for the supplied output owner.</summary>
    public bool IsFor<T>(IOutputSignal<T> output) => ReferenceEquals(output, _target);

    /// <summary>Check captured acquisition generations and monotonic expiry without controller I/O.</summary>
    public bool IsCurrent()
    {
        if (!_output.IsCurrent(OutputGeneration)) return false;
        foreach (var entry in _inputs)
            if (!entry.Source.IsCurrent(entry.Generation)) return false;
        var elapsed = _clock.GetElapsedTime(_captureStart);
        return elapsed >= TimeSpan.Zero && elapsed <= _remainingAge;
    }
}
