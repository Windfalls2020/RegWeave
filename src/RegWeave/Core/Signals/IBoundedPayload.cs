namespace RegWeave.Core;

/// <summary>Size contract for a detached immutable custom payload containing references.
/// Scalars, strings and primitive arrays are measured automatically.</summary>
public interface IBoundedPayload
{
    /// <summary>A conservative positive upper bound in bytes for the entire retained payload graph,
    /// including referenced objects/strings/arrays. This is not just wire size. Must be pure,
    /// nonblocking and stable while the value is retained. Decoders must bound allocations before
    /// constructing the graph; checking this property cannot undo an SDK/decoder allocation.</summary>
    long RetainedBytes { get; }
}
