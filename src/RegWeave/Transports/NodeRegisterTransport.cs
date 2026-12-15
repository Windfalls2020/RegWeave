using System.Collections.Frozen;
using RegWeave.Core;

namespace RegWeave.Transports;

/// <summary>
/// Optional bridge for configured whole-node values (symbols, tags or process images).
/// Each logical area owns one node and a bounded byte representation. Protocol sessions,
/// native addresses, source quality and freshness remain the derived adapter's responsibility.
/// </summary>
public abstract class NodeRegisterTransport<TNode> : IRegisterTransport where TNode : notnull
{
    private readonly FrozenDictionary<RegisterAreaId, (RegisterAreaDescriptor Area, TNode Node)> _nodes;
    /// <summary>Compile stable node identifiers once; unrelated nodes are never coalesced into one area. Node identifiers must be immutable.</summary>
    protected NodeRegisterTransport(IEnumerable<(RegisterAreaDescriptor Area, TNode Node)> nodes, int maximumNodeBytes = 1024 * 1024, int automaticRecoveryAfterFailures = 0)
    {
        ArgumentNullException.ThrowIfNull(nodes);
        if (maximumNodeBytes <= 0) throw new ArgumentOutOfRangeException(nameof(maximumNodeBytes));
        if (automaticRecoveryAfterFailures < 0) throw new ArgumentOutOfRangeException(nameof(automaticRecoveryAfterFailures));
        var entries = new Dictionary<RegisterAreaId, (RegisterAreaDescriptor Area, TNode Node)>();
        var identities = new HashSet<TNode>();
        Areas = new RegisterAreaCatalog();
        foreach (var entry in nodes)
        {
            ArgumentNullException.ThrowIfNull(entry.Area); ArgumentNullException.ThrowIfNull(entry.Node);
            entry.Area.Validate();
            if (!identities.Add(entry.Node)) throw new ArgumentException("Each node must have one logical area; bind aliases within that area.", nameof(nodes));
            if (entry.Area.Addressing != RegisterAddressingMode.Unit || entry.Area.NativeUnitBits != 8
                || entry.Area.Capacity > maximumNodeBytes || entry.Area.Access != RegisterAccess.WriteOnly && entry.Area.MaxReadUnits < entry.Area.Capacity
                || entry.Area.Access != RegisterAccess.ReadOnly && entry.Area.MaxWriteUnits < entry.Area.Capacity)
                throw new ArgumentException("A node requires a bounded byte area with whole-node request limits.", nameof(nodes));
            entries.Add(entry.Area.Id, entry);
            Areas.Register(entry.Area);
        }
        if (entries.Count == 0) throw new ArgumentException("At least one node is required.", nameof(nodes));
        Areas.Freeze();
        _nodes = entries.ToFrozenDictionary();
        int maximum = entries.Values.Max(e => checked((int)e.Area.Capacity));
        Capabilities = new(SupportsUnitRead: entries.Values.Any(e => e.Area.Access != RegisterAccess.WriteOnly),
            SupportsUnitWrite: entries.Values.Any(e => e.Area.Access != RegisterAccess.ReadOnly),
            RecommendedMaxReadUnits: maximum, RecommendedMaxWriteUnits: maximum, AutomaticRecoveryAfterFailures: automaticRecoveryAfterFailures);
    }
    /// <summary>Frozen logical node catalogue; use when constructing ControllerDevice.</summary>
    public RegisterAreaCatalog Areas { get; }
    /// <inheritdoc />
    public RegisterTransportCapabilities Capabilities { get; }
    /// <inheritdoc />
    public abstract IoResult Open();
    /// <inheritdoc />
    public abstract IoResult Close();
    /// <inheritdoc />
    public abstract IoResult Probe();
    /// <summary>Re-establish the session and invalidate/reacquire protocol handles as required. Never replay application commands here.</summary>
    public abstract IoResult Recover();
    /// <summary>Release owned resources only after active operations finish. Called under runtime lifecycle ownership.</summary>
    public abstract void Dispose();
    /// <summary>Read one complete node representation. Reject bad or stale source data; return completed bytes as UnitsTransferred. Never retain destination.</summary>
    protected abstract IoResult ReadNode(TNode node, Span<byte> destination);
    /// <summary>Write one complete node representation. Success means protocol write completion, not machine acknowledgement. Never retain source.</summary>
    protected abstract IoResult WriteNode(TNode node, ReadOnlySpan<byte> source);
    /// <inheritdoc />
    public IoResult Read(RegisterRange range, Span<byte> destination)
    {
        var admission = Validate(range, false, destination.Length, out var node);
        return admission.IsSuccess ? Complete(ReadNode(node, destination[..range.UnitCount]), range.UnitCount) : admission;
    }
    /// <inheritdoc />
    public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source)
    {
        var admission = Validate(range, true, source.Length, out var node);
        return admission.IsSuccess ? Complete(WriteNode(node, source[..range.UnitCount]), range.UnitCount) : admission;
    }
    /// <summary>Nodes are not native bit-addressed ranges. Bind Boolean values within a whole-node representation instead.</summary>
    public IoResult ReadBits(RegisterBitRange range, Span<byte> destination) => IoResult.Unsupported("Node transport has no native bit ranges.");
    /// <summary>Never silently implement a non-atomic partial-node update.</summary>
    public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> source) => IoResult.Unsupported("Node transport has no native bit ranges.");
    private IoResult Validate(RegisterRange range, bool write, int bufferBytes, out TNode node)
    {
        node = default!;
        if (!_nodes.TryGetValue(range.Area, out var entry)) return IoResult.Invalid("Unknown logical node area.");
        if (range.StartUnit != 0 || range.UnitCount != entry.Area.Capacity || bufferBytes < range.UnitCount)
            return IoResult.Invalid("Partial-node transfers or incomplete buffers are not supported.");
        if (write && entry.Area.Access == RegisterAccess.ReadOnly || !write && entry.Area.Access == RegisterAccess.WriteOnly)
            return new(IoStatus.AccessDenied);
        node = entry.Node; return IoResult.Ok();
    }
    private static IoResult Complete(IoResult result, int expected)
        => result.UnitsTransferred < 0 || result.UnitsTransferred > expected || result.IsSuccess && result.UnitsTransferred != expected
            ? new(IoStatus.ProtocolError, result.NativeCode, result.UnitsTransferred, ErrorClass.Protocol, "Invalid completed node byte count.") : result;
}
