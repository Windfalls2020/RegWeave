namespace RegWeave.Codecs;

/// <summary>Application-owned, fixed-capacity byte-block representation. Implementations must be thread-safe, bounded and must not retain borrowed spans.</summary>
public interface IPayloadCodec<T>
{
    /// <summary>Exact byte-block capacity, including protocol headers and padding.</summary>
    int ByteCount { get; }
    /// <summary>Decode one complete block. Reject malformed data with FormatException or ArgumentException. Return detached values.</summary>
    T Decode(ReadOnlySpan<byte> source);
    /// <summary>Encode the entire block, initializing padding. Reject overflow; never truncate silently.</summary>
    void Encode(T value, Span<byte> destination);
}

