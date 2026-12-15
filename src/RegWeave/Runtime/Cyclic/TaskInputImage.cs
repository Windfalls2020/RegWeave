using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>A cyclic task's reusable input image. Bind on composition, then capture once per cycle.
/// Each task owns its own instance. Captures read caches sequentially and do not assert controller atomicity.</summary>
public sealed class TaskInputImage
{
    private readonly TimeProvider _clock;
    private readonly List<Action> _captures = new();
    private readonly List<(ISignalGeneration Source, long Generation)> _sources = new();
    private (ISignalGeneration Source, long Generation)[]? _decisionSources;
    private bool _hasUntrackedSource;
    private long? _commandEpoch;
    private object? _commandTarget;
    private long _captureStart;
    private bool _qualified;
    private TimeSpan _youngestAge, _oldestAge;
    private bool _sealed;
    private bool _ready;
    private List<Memory<byte>>? _ownedBuffers;

    /// <summary>Creates a task image using the system monotonic clock.</summary>
    public TaskInputImage() : this(TimeProvider.System) { }

    /// <summary>Uses the supplied monotonic clock for qualification and queued decision expiry.</summary>
    public TaskInputImage(TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        if (timeProvider.TimestampFrequency <= 0)
            throw new ArgumentException("Clock must have a positive timestamp frequency.", nameof(timeProvider));
        _clock = timeProvider;
    }

    /// <summary>Bind a typed cached input before the first capture. Custom reference payloads must be immutable.</summary>
    public Input<T> Bind<T>(ICachedSignal<T> signal)
    {
        ArgumentNullException.ThrowIfNull(signal);
        if (_sealed) throw new InvalidOperationException("Input bindings are sealed after the first capture.");
        Track(signal.Acquisition);
        var input = new Input<T>(this, () => { signal.TryRead(out var sample); return sample; });
        _captures.Add(input.Capture);
        return input;
    }

    /// <summary>Bind a complete byte frame to task-owned memory allocated once.
    /// Each capture overwrites that memory; consume its fields before the next
    /// capture. Do not share the destination with another input/task or retain it
    /// as an immutable historical sample. Capture/publication coherence is local.</summary>
    public Input<ReadOnlyMemory<byte>> Bind(InputSignal<byte[]> signal, Memory<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(signal);
        if (_sealed) throw new InvalidOperationException("Input bindings are sealed after the first capture.");
        if (destination.Length < signal.Definition.Binding.LogicalByteCount)
            throw new ArgumentException("Destination must hold the complete logical byte block.", nameof(destination));
        destination = destination[..signal.Definition.Binding.LogicalByteCount];
        if (_ownedBuffers is not null)
            foreach (var existing in _ownedBuffers)
                if (existing.Span.Overlaps(destination.Span))
                    throw new ArgumentException("Frame destinations in one task image must not overlap.", nameof(destination));
        (_ownedBuffers ??= new()).Add(destination);
        Track(signal.Acquisition);
        var input = new Input<ReadOnlyMemory<byte>>(this, () => signal.ReadSnapshot(destination));
        _captures.Add(input.Capture);
        return input;
    }

    private void Track(ISignalGeneration? acquisition)
    {
        if (acquisition is { } source)
        {
            if (!_sources.Exists(entry => ReferenceEquals(entry.Source, source)))
                _sources.Add((source, 0));
        }
        else _hasUntrackedSource = true;
    }

    /// <summary>Refresh the complete task image. If a reader throws, the entire image becomes unavailable.</summary>
    public void Capture()
    {
        _commandTarget = null;
        _commandEpoch = null;
        _ready = false;
        _sealed = true;
        _captureStart = _clock.GetTimestamp();
        for (int i = 0; i < _sources.Count; i++)
        {
            var source = _sources[i].Source;
            long generation = source.Generation;
            if (_sources[i].Generation != generation) _decisionSources = null;
            _sources[i] = (source, generation);
        }
        _qualified = _captures.Count != 0;
        _youngestAge = TimeSpan.MaxValue;
        _oldestAge = TimeSpan.Zero;
        foreach (var capture in _captures) capture();
        _ready = true;
    }

    /// <summary>Checks readback quality, age including elapsed time since capture began, and age spread.
    /// Including the complete capture duration conservatively bounds sequential cache reads.
    /// The age spread describes cache observations and does not establish controller clock synchronization.</summary>
    public bool IsQualified(TimeSpan maximumAge, TimeSpan maximumAgeSpread)
    {
        if (maximumAge < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(maximumAge));
        if (maximumAgeSpread < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(maximumAgeSpread));
        if (!_ready || !_qualified || _oldestAge > maximumAge) return false;
        var elapsed = _clock.GetElapsedTime(_captureStart);
        return elapsed >= TimeSpan.Zero && elapsed <= maximumAge - _oldestAge
            && _oldestAge - _youngestAge <= maximumAgeSpread && InputsAreCurrent();
    }

    private bool InputsAreCurrent()
    {
        foreach (var entry in _sources)
            if (!entry.Source.IsCurrent(entry.Generation))
                return false;
        return true;
    }

    /// <summary>Capture generation-tracked inputs and the intended command endpoint generation before evaluating a decision.</summary>
    public void CaptureFor<T>(IOutputSignal<T> output)
    {
        ArgumentNullException.ThrowIfNull(output);
        _commandTarget = null;
        _commandEpoch = null;
        if (_hasUntrackedSource)
            throw new NotSupportedException("Guarded commands require acquisition generation tracking for every input.");
        if (output.DeliveryMode != OutputDeliveryMode.ExplicitCommit)
            throw new ArgumentException("A guarded decision requires explicit commit.", nameof(output));
        var epoch = output.Acquisition.Generation;
        Capture();
        if (!InputsAreCurrent() || !output.Acquisition.IsCurrent(epoch))
            throw new InvalidOperationException("An endpoint changed generation during decision capture.");
        _commandEpoch = epoch;
        _commandTarget = output;
    }

    /// <summary>Stage a decision once after validating its input generations, age budget and output epoch.
    /// Remote inputs can change after admission. Explicit commits retain their own output dispatch fence.</summary>
    public SignalStageResult StageDecision<T>(IOutputSignal<T> output, T value, TimeSpan maximumAge, TimeSpan maximumAgeSpread)
    {
        ArgumentNullException.ThrowIfNull(output);
        if (!ReferenceEquals(output, _commandTarget))
            throw new InvalidOperationException("Capture this output before staging its decision.");
        var epoch = _commandEpoch ?? throw new InvalidOperationException("Capture the decision before staging.");
        _commandTarget = null;
        _commandEpoch = null;
        if (!IsQualified(maximumAge, maximumAgeSpread))
            throw new InvalidOperationException("Decision inputs have expired, changed generation, or lack qualified readback.");
        var guard = new SignalWriteGuard(output, output.Acquisition, epoch,
            _decisionSources ??= _sources.ToArray(), _clock, _captureStart, maximumAge - _oldestAge);
        return output.Stage(value, guard);
    }

    /// <summary>A bound slot whose sample and age describe the last completed capture.</summary>
    public sealed class Input<T>
    {
        private readonly TaskInputImage _owner;
        private readonly Func<SignalSample<T>> _read;
        private SignalSample<T> _sample;

        internal Input(TaskInputImage owner, Func<SignalSample<T>> read)
        {
            _owner = owner;
            _read = read;
        }

        internal void Capture()
        {
            var sample = _read();
            if (sample.TryGetValue(out var value) && value is byte[] bytes)
                sample = new((T)(object)bytes.Clone(), true, sample.Quality, sample.UpdatedAt, sample.Age,
                    sample.Version, sample.OldestVersion, sample.Source, sample.SourceTimestamp,
                    sample.ServerTimestamp, sample.NativeStatusCode, sample.SourceEpoch, sample.SourceSequence, sample.UpdateKind);
            if (!sample.IsReadable || sample.Age is not TimeSpan age)
                _owner._qualified = false;
            else
            {
                if (age < _owner._youngestAge) _owner._youngestAge = age;
                if (age > _owner._oldestAge) _owner._oldestAge = age;
            }
            _sample = sample;
        }

        /// <summary>Captured sample. Treat any reference payload as read-only. Use on the owning task only.</summary>
        public SignalSample<T> Sample => _owner._ready ? _sample :
            throw new InvalidOperationException("Capture the complete input image before reading it.");
    }
}
