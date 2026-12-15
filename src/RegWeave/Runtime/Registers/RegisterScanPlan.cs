using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>Compiles validated registrations into bounded physical transfers.</summary>
public sealed class RegisterScanPlan
{
    private readonly RegisterAreaCatalog _catalog;
    private readonly object _gate = new();
    private readonly List<RegisterMonitor> _monitors = new();
    private IReadOnlyList<RegisterMonitor> _monitorSnapshot = Array.Empty<RegisterMonitor>();
    private volatile CompiledPlan _compiled = CompiledPlan.Empty;
    private long _version;
    private readonly int _maximumPublicationBytes;
    private readonly int _maximumPublicationRequests;

    /// <summary>Register Scan Plan operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public RegisterScanPlan(RegisterAreaCatalog catalog) : this(catalog, int.MaxValue, int.MaxValue) { }
    internal RegisterScanPlan(RegisterAreaCatalog catalog, int maximumPublicationBytes, int maximumPublicationRequests)
    {
        _catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
        _maximumPublicationBytes = maximumPublicationBytes; _maximumPublicationRequests = maximumPublicationRequests;
    }

    /// <summary>Monitors value within the owning register, layout or provider contract.</summary>
    public IReadOnlyList<RegisterMonitor> Monitors
    {
        get { lock (_gate) return _monitorSnapshot; }
    }

    /// <summary>Add operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void Add(RegisterMonitor monitor) => AddRange(new[] { monitor });

    // RUN-03: enumeration, validation and compilation must succeed before publication.
    /// <summary>Add Range operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public void AddRange(IEnumerable<RegisterMonitor> monitors)
    {
        ArgumentNullException.ThrowIfNull(monitors);
        var additions = monitors.ToArray();
        foreach (var monitor in additions)
        {
            ArgumentNullException.ThrowIfNull(monitor);
            if (monitor.Interval <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(monitor.Interval));
            if (!Enum.IsDefined(monitor.Mode))
                throw new ArgumentOutOfRangeException(nameof(monitor.Mode));
            ArgumentNullException.ThrowIfNull(monitor.Binding);
            if (!_catalog.TryGet(monitor.Binding.Address.Area, out var descriptor))
                throw new KeyNotFoundException($"Register area '{monitor.Binding.Address.Area}' is not registered.");
            monitor.Binding.ValidateAgainst(descriptor,
                monitor.Mode is MonitorMode.CyclicWrite or MonitorMode.WriteOnce);
        }

        if (additions.Length == 0) return;
        lock (_gate)
        {
            var candidate = _monitors.Concat(additions).ToArray();
            var reads = CompileGroups(candidate.Where(static m =>
                m.Mode is MonitorMode.CyclicRead or MonitorMode.ReadOnce), true);
            var writes = CompileGroups(candidate.Where(static m =>
                m.Mode is MonitorMode.CyclicWrite or MonitorMode.WriteOnce), false);
            var plan = new CompiledPlan(checked(_version + 1), reads, writes)
                { ReadAcquisitions = CompileAcquisitions(reads) };
            _monitors.AddRange(additions);
            _monitorSnapshot = Array.AsReadOnly(candidate);
            _version = plan.Version;
            _compiled = plan;
        }
    }

    /// <summary>Snapshot operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public CompiledPlan Snapshot() => _compiled;

    // Keep transport requests bounded while publishing a registration split across
    // several requests only once. Overlapping frame aliases form one local image.
    private IReadOnlyList<(CompiledBlock Publication, IReadOnlyList<CompiledBlock> Requests)> CompileAcquisitions(
        IReadOnlyList<CompiledBlock> reads)
    {
        var result = new List<(CompiledBlock, IReadOnlyList<CompiledBlock>)>();
        for (int i = 0; i < reads.Count; i++)
        {
            var first = reads[i]; int last = i;
            long end = first.StartUnit + first.UnitCount, requiredEnd = end;
            do
            {
                foreach (var member in reads[last].Members)
                    requiredEnd = Math.Max(requiredEnd, checked(member.Address.UnitIndex + member.PhysicalUnitCount));
                if (end >= requiredEnd) break;
                if (++last >= reads.Count || reads[last].Area != first.Area || reads[last].Interval != first.Interval
                    || reads[last].OneShot != first.OneShot || reads[last].StartUnit != end)
                    throw new InvalidOperationException("A declared read frame is not fully covered by contiguous requests.");
                end = checked(reads[last].StartUnit + reads[last].UnitCount);
            } while (true);
            long count = checked(end - first.StartUnit);
            var descriptor = _catalog[first.Area];
            long bytes = descriptor.Addressing == RegisterAddressingMode.Bit ? (count + 7) / 8 : count * descriptor.UnitBytes;
            if (bytes > _maximumPublicationBytes)
                throw new ArgumentOutOfRangeException(nameof(reads), "A coherent read image exceeds MaxDirectReadBytes. Bound the frame or configure a larger explicit limit.");
            if (last - i + 1 > _maximumPublicationRequests)
                throw new ArgumentOutOfRangeException(nameof(reads), "A coherent read image exceeds MaxDirectReadRequests. Bound the frame or configure a larger explicit limit.");
            var requests = Array.AsReadOnly(reads.Skip(i).Take(last - i + 1).ToArray());
            var publication = last == i ? first : first with
            {
                UnitCount = checked((int)count), Key = FormattableString.Invariant($"{first.Key}|frame:{end}"),
                Members = Array.AsReadOnly(requests.SelectMany(static r => r.Members).Distinct().ToArray())
            };
            result.Add((publication, requests)); i = last;
        }
        return result.AsReadOnly();
    }

    private IReadOnlyList<CompiledBlock> CompileGroups(IEnumerable<RegisterMonitor> monitors, bool read)
        => Array.AsReadOnly(monitors
            .GroupBy(static m => (m.Binding.Address.Area, m.Interval,
                OneShot: m.Mode is MonitorMode.ReadOnce or MonitorMode.WriteOnce))
            .SelectMany(g => Merge(g.Key.Area, g.Select(static m => m.Binding),
                read, g.Key.Interval, g.Key.OneShot))
            .ToArray());

    private IEnumerable<CompiledBlock> Merge(RegisterAreaId areaId,
        IEnumerable<RegisterBinding> bindings, bool read, TimeSpan interval, bool oneShot)
    {
        var descriptor = _catalog[areaId];
        var ordered = bindings.OrderBy(static b => b.Address.UnitIndex).ToArray();
        if (ordered.Length == 0) yield break;
        long start = ordered[0].Address.UnitIndex;
        long end = checked(start + ordered[0].GetPhysicalUnitCount(descriptor));
        var members = new List<RegisterBinding> { ordered[0] };
        int maxUnits = read ? descriptor.MaxReadUnits : descriptor.MaxWriteUnits;

        foreach (var binding in ordered.Skip(1))
        {
            long nextStart = binding.Address.UnitIndex;
            long nextEnd = checked(nextStart + binding.GetPhysicalUnitCount(descriptor));
            if (nextStart <= end)
            {
                end = Math.Max(end, nextEnd);
                members.Add(binding);
                continue;
            }

            foreach (var block in Split(areaId, start, end, maxUnits, members,
                         descriptor, read, interval, oneShot))
                yield return block;
            start = nextStart;
            end = nextEnd;
            members = new List<RegisterBinding> { binding };
        }

        foreach (var block in Split(areaId, start, end, maxUnits, members,
                     descriptor, read, interval, oneShot))
            yield return block;
    }

    // RUN-02: split the union, including a single oversized registration.
    private static IEnumerable<CompiledBlock> Split(RegisterAreaId area, long start,
        long end, int maxUnits, IReadOnlyList<RegisterBinding> members,
        RegisterAreaDescriptor descriptor, bool read, TimeSpan interval, bool oneShot)
    {
        while (start < end)
        {
            int count = checked((int)Math.Min(end - start, maxUnits));
            int boundary = descriptor.CyclicReadBoundaryUnits;
            if (read && boundary > 0)
                count = Math.Min(count, boundary - (int)(start % boundary));
            long blockEnd = checked(start + count);
            // Prefer an earlier boundary when the transport limit cuts a scalar that fits one read.
            // Recheck after moving: overlapping aliases may have different widths.
            if (read && blockEnd < end)
            {
                for (int i = members.Count - 1; i >= 0; i--)
                {
                    var member = members[i];
                    long address = member.Address.UnitIndex;
                    if (address <= start) break;
                    if (address < blockEnd && member.FixedScalarBytes > 0 &&
                        member.PhysicalUnitCount <= maxUnits && address + member.PhysicalUnitCount > blockEnd)
                        blockEnd = address;
                }
                count = checked((int)(blockEnd - start));
            }
            var intersecting = Array.AsReadOnly(members.Where(b =>
                b.Address.UnitIndex < blockEnd &&
                checked(b.Address.UnitIndex + b.GetPhysicalUnitCount(descriptor)) > start).ToArray());
            // RUN-01: interval is part of runtime due/one-shot identity.
            string key = FormattableString.Invariant(
                $"{area.Value.Length}:{area.Value}|{start}|{count}|{read}|{oneShot}|{interval.Ticks}");
            yield return new CompiledBlock(area, start, count, read, interval,
                oneShot, key, intersecting);
            start = blockEnd;
        }
    }

    /// <summary>Publication or transaction revision within its owning endpoint domain.</summary>
    /// <param name="Reads">Writes value within the owning register, layout or provider contract.</param>
/// <param name="Writes">Writes in the declared register contract.</param>
/// <param name="Version">Version in the declared register contract.</param>
public sealed record CompiledPlan(long Version,
        IReadOnlyList<CompiledBlock> Reads, IReadOnlyList<CompiledBlock> Writes)
    {
        internal IReadOnlyList<(CompiledBlock Publication, IReadOnlyList<CompiledBlock> Requests)> ReadAcquisitions { get; init; }
            = Array.Empty<(CompiledBlock, IReadOnlyList<CompiledBlock>)>();
        /// <summary>Empty operation within the owning register or provider contract; invalid configuration is rejected.</summary>
        public static CompiledPlan Empty { get; } = new(0,
            Array.Empty<CompiledBlock>(), Array.Empty<CompiledBlock>());
    }

    /// <summary>First native unit index, inclusive.</summary>
    /// <param name="UnitCount">One Shot value within the owning register, layout or provider contract.</param>
/// <param name="Key">Members value within the owning register, layout or provider contract.</param>
/// <param name="StartUnit">Start Unit in the declared register contract.</param>
/// <param name="OneShot">One Shot in the declared register contract.</param>
/// <param name="Members">Members in the declared register contract.</param>
/// <param name="IsRead">Is Read in the declared register contract.</param>
/// <param name="Interval">Interval in the declared register contract.</param>
/// <param name="Area">Area in the declared register contract.</param>
public sealed record CompiledBlock(RegisterAreaId Area, long StartUnit,
        int UnitCount, bool IsRead, TimeSpan Interval, bool OneShot,
        string Key, IReadOnlyList<RegisterBinding> Members);
}
