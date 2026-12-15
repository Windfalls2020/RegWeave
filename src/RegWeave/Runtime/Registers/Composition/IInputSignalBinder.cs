using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>Composition-time access for modules that declare observations on an existing endpoint.</summary>
public interface IInputSignalBinder
{
    /// <summary>Enrolls a typed observation for one batched scan-plan publication at Seal.</summary>
    InputSignal<T> Input<T>(RegisterDefinition<T> definition, TimeSpan interval, TimeSpan freshness);
    /// <summary>Binds an observed-only typed signal and enrolls its cyclic scan during composition; no transport is opened.</summary>
    InputSignal<T> Input<T>(RegisterDefinition<T> definition);
}
