namespace RegWeave.Core;

/// <summary>Read-only acquisition lifetime shared by cached signals. Keep this object stable
/// for the bound lifetime. Advance Generation on acquisition replacement or invalidation,
/// including disconnect and restart. Generations must never be reused within that lifetime.</summary>
public interface ISignalGeneration
{
    /// <summary>Current monotonic acquisition generation. Reading it performs no controller I/O.</summary>
    long Generation { get; }
    /// <summary>Whether the captured generation still belongs to a usable acquisition.
    /// Must support concurrent calls and perform no controller I/O. Sample freshness is
    /// qualified separately by the task's monotonic age budget.</summary>
    bool IsCurrent(long generation);
}
