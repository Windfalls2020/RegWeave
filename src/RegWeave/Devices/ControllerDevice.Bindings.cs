using RegWeave.Core;
using RegWeave.Runtime;

namespace RegWeave.Devices;

/// <summary>Typed signal composition and scan enrollment for a controller endpoint.</summary>
public partial class ControllerDevice
{
    private readonly Dictionary<(RegisterBinding Binding, TimeSpan Freshness), object> _inputs = new();
    private readonly Dictionary<RegisterBinding, object> _outputs = new();
    private readonly Dictionary<RegisterBinding, RegisterMonitor> _reads = new();
    private TimeSpan _scan = TimeSpan.FromMilliseconds(10), _freshness = TimeSpan.FromMilliseconds(100);
    private readonly object _bindingGate = new();
    private bool _sealed;
    /// <summary>Unique endpoint lifetime identity; never compare revisions from unrelated devices.</summary>
    public Guid EndpointInstanceId => Runtime.EndpointInstanceId;
    /// <summary>Whether new signal composition is closed.</summary>
    public bool IsSealed { get { lock (_bindingGate) return _sealed || Runtime.HasStarted; } }

    /// <summary>Creates a typed definition using this endpoint's native geometry and representation defaults.
    /// Explicit layouts remain required for bounded text/byte blocks and nondefault wire formats.
    /// Bit fields within words can be projected with RegisterDefinition.Bit.</summary>
    public RegisterDefinition<T> Define<T>(string id, RegisterAreaId area, long unitIndex,
        RegisterAccess? access = null, RegisterLayout? layout = null)
    {
        var type = BuiltInValueTypes.For<T>();
        if (layout is null && (type == BuiltInValueTypes.Ascii || type == BuiltInValueTypes.Bytes))
            throw new ArgumentException("Text and byte blocks require an explicit bounded layout.", nameof(layout));
        var definition = new RegisterDefinition<T>(id, Bind(area, unitIndex, type, layout), access ?? Areas[area].Access);
        definition.ValidateAgainst(Areas);
        return definition;
    }

    /// <summary>Sets defaults for subsequent typed observations before composition completes.</summary>
    public ControllerDevice ConfigureBindings(TimeSpan scan, TimeSpan freshness)
    {
        lock (_bindingGate)
        {
            EnsureBinding();
            if (_inputs.Count != 0 || _outputs.Count != 0 || _reads.Count != 0)
                throw new InvalidOperationException("Configure observation defaults before binding signals.");
            if (scan <= TimeSpan.Zero || freshness <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(scan));
            _scan = scan; _freshness = freshness;
            return this;
        }
    }

    private static RegisterBinding PhysicalKey(RegisterBinding binding) => binding with { Name = null, Description = null };
    /// <summary>Binds an observed-only typed signal and enrolls its cyclic scan during composition; no transport is opened.</summary>
    public InputSignal<T> Input<T>(RegisterDefinition<T> definition)
    {
        lock (_bindingGate) return Input(definition, _scan, _freshness);
    }
    /// <summary>Binds an observed-only typed signal and enrolls its cyclic scan during composition; no transport is opened.</summary>
    public InputSignal<T> Input<T>(RegisterDefinition<T> definition, TimeSpan interval, TimeSpan freshness)
    {
        lock (_bindingGate)
        {
            ArgumentNullException.ThrowIfNull(definition);
            if (interval <= TimeSpan.Zero || freshness <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(interval));
            if (definition.Access == RegisterAccess.WriteOnly)
                throw new InvalidOperationException($"Signal '{definition.Id}' is write-only; a readback definition must be declared separately.");
            var key = PhysicalKey(definition.Binding);
            if (_inputs.TryGetValue((key, freshness), out var existing))
            {
                if (_reads[key].Interval > interval)
                {
                    EnsureBinding();
                    _reads[key] = new RegisterMonitor(definition.Binding, MonitorMode.CyclicRead, interval);
                }
                return existing as InputSignal<T> ?? throw new InvalidOperationException($"Signal '{definition.Id}' conflicts with the bound input value type.");
            }
            EnsureBinding();
            var readDefinition = new RegisterDefinition<T>(definition.Id, definition.Binding, RegisterAccess.ReadOnly,
            definition.DisplayName, definition.Group);
            var signal = Runtime.BindInput(readDefinition, freshness);
            _inputs.Add((key, freshness), signal);
            if (!_reads.TryGetValue(key, out var monitor) || monitor.Interval > interval)
                _reads[key] = new RegisterMonitor(definition.Binding, MonitorMode.CyclicRead, interval);
            return signal;

        }
    }
    /// <summary>Binds one typed output owner with explicit delivery and recovery policy.</summary>
    public OutputSignal<T> Output<T>(RegisterDefinition<T> definition, OutputDeliveryPolicy policy)
    {
        lock (_bindingGate)
        {
            ArgumentNullException.ThrowIfNull(definition); ArgumentNullException.ThrowIfNull(policy);
            if (definition.Access == RegisterAccess.ReadOnly) throw new InvalidOperationException($"Signal '{definition.Id}' is read-only.");
            var key = PhysicalKey(definition.Binding);
            if (_outputs.TryGetValue(key, out var existing))
            {
                var typed = existing as OutputSignal<T> ?? throw new InvalidOperationException("Conflicting output value type.");
                if (typed.Policy != policy) throw new InvalidOperationException("Conflicting output delivery policy.");
                return typed;
            }
            EnsureBinding();
            var signal = Runtime.BindOutput(definition, policy);
            _outputs.Add(key, signal);
            return signal;

        }
    }
    /// <summary>Publishes pending observations as one compiled scan plan and closes composition.</summary>
    public void Seal()
    {
        lock (_bindingGate)
        {
            if (_sealed) return;
            EnsureBinding();
            AddMonitors(_reads.Values);
            Runtime.CompleteBindings();
            _sealed = true;

        }
    }
    /// <summary>Binds one owned aggregate packet; fields share its delivery revision.</summary>
    public RegisterOutputBlock OutputBlock(RegisterDefinition<byte[]> definition)
    {
        lock (_bindingGate)
        {
            EnsureBinding();
            return Runtime.BindOutputBlock(definition);

        }
    }
    /// <summary>Enrolls a bounded byte observation; projected bits reuse this scan without expanding it.</summary>
    public InputSignal<byte[]> ObserveWindow(string id, RegisterBinding binding, TimeSpan interval)
    {
        if (binding.Layout.NativeUnitBits != 8 || binding.ValueType != BuiltInValueTypes.Bytes)
            throw new ArgumentException("Observation windows require byte-addressed blocks.", nameof(binding));
        // Capture defaults and enroll the observation under the same composition lock.
        lock (_bindingGate)
            return Input(new RegisterDefinition<byte[]>(id, binding, RegisterAccess.ReadOnly), interval, _freshness);
    }
    private void EnsureBinding()
    {
        if (_sealed || Runtime.HasStarted) throw new InvalidOperationException("Endpoint signal layout is sealed.");
    }
}
