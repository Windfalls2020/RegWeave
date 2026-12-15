using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>Transport ownership could not be released. Retry cleanup before starting another owner.</summary>
public sealed class TransportCleanupException : Exception
{
    /// <summary>Operation value within the owning register, layout or provider contract.</summary>
    public string Operation { get; }
    /// <summary>Transfer status with native diagnostic details; inspect finality and confirmed extent.</summary>
    public IoResult Result { get; }

    internal TransportCleanupException(string operation, IoResult result, Exception? inner = null)
        : base($"Transport {operation} failed; ownership is retained (status {result.Status}, code {result.NativeCode}).", inner)
    { Operation = operation; Result = result; }
}
