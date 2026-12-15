using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>Composition authority for signal maps that bind both observations and owned outputs.</summary>
public interface ISignalBinder : IInputSignalBinder
{
    /// <summary>True after the endpoint has entered its first run.</summary>
    bool HasStarted { get; }
    /// <summary>Binds one typed output owner with explicit delivery and recovery policy.</summary>
    OutputSignal<T> Output<T>(RegisterDefinition<T> definition, OutputDeliveryPolicy policy);
    /// <summary>Binds one owned aggregate packet; fields share its delivery revision.</summary>
    RegisterOutputBlock OutputBlock(RegisterDefinition<byte[]> definition);
    /// <summary>Whether new signal composition is closed.</summary>
    bool IsSealed { get; }
}
