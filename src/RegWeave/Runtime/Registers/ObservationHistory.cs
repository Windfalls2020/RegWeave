using RegWeave.Core;

namespace RegWeave.Runtime;

internal readonly record struct ObservationMetadata(bool Complete, bool HasError, bool CurrentEpoch,
    DateTimeOffset? UpdatedAt, TimeSpan? Age, long Version, long OldestVersion, SignalObservationSource Source);

/// <summary>Sparse nonoverlapping intervals. All access occurs under the area's publication gate.</summary>
internal sealed class ObservationHistory(TimeProvider clock)
{
    private readonly SortedList<long, Segment> _segments = new();
    private long _version;
    private readonly record struct Stamp(long Tick, DateTimeOffset Utc, long Version, long Epoch,
        SignalObservationSource Source, bool Error = false);
    private readonly record struct Segment(long End, Stamp Stamp);

    public void Publish(long start, int count, long epoch, SignalObservationSource source,
        long? observedTick = null, DateTimeOffset? observedAt = null)
        => Replace(start, checked(start + count), new(observedTick ?? clock.GetTimestamp(), observedAt ?? clock.GetUtcNow().ToUniversalTime(),
            checked(++_version), epoch, source));

    public void Fail(long start, int count)
    {
        long end = checked(start + count), cursor = start;
        while (cursor < end)
        {
            int index = Floor(cursor);
            if (index >= 0 && _segments.Values[index].End > cursor)
            {
                var segment = _segments.Values[index];
                long next = Math.Min(segment.End, end);
                Replace(cursor, next, segment.Stamp with { Error = true });
                cursor = next;
            }
            else
            {
                long next = index + 1 < _segments.Count ? Math.Min(end, _segments.Keys[index + 1]) : end;
                Replace(cursor, next, new(0, default, 0, 0, SignalObservationSource.None, true));
                cursor = next;
            }
        }
    }

    public ObservationMetadata Read(long start, int count, long epoch)
    {
        long end = checked(start + count), cursor = start, newest = 0, oldest = long.MaxValue;
        bool complete = true, error = false, current = true;
        TimeSpan? age = null; DateTimeOffset? utc = null;
        var source = SignalObservationSource.None;
        long now = clock.GetTimestamp();
        int index = Floor(start);
        if (index < 0 || _segments.Values[index].End <= start) index++;
        while (cursor < end)
        {
            if (index >= _segments.Count || _segments.Keys[index] > cursor)
            {
                complete = false;
                if (index >= _segments.Count) break;
                cursor = Math.Min(end, _segments.Keys[index]);
                continue;
            }
            var segment = _segments.Values[index++]; var stamp = segment.Stamp;
            error |= stamp.Error;
            if (stamp.Version == 0) complete = false;
            else
            {
                current &= stamp.Epoch == epoch;
                newest = Math.Max(newest, stamp.Version); oldest = Math.Min(oldest, stamp.Version);
                TimeSpan elapsed = clock.GetElapsedTime(stamp.Tick, now);
                if (elapsed < TimeSpan.Zero) elapsed = TimeSpan.Zero;
                if (age is null || elapsed > age.Value) { age = elapsed; utc = stamp.Utc; }
                source = source == SignalObservationSource.None ? stamp.Source
                    : source == stamp.Source ? source : SignalObservationSource.Mixed;
            }
            cursor = Math.Min(end, segment.End);
        }
        return new(complete, error, current, complete ? utc : null, complete ? age : null,
            newest, oldest == long.MaxValue ? 0 : oldest, source);
    }

    private int Floor(long key)
    {
        int low = 0, high = _segments.Count - 1;
        while (low <= high)
        {
            int middle = low + (high - low) / 2;
            if (_segments.Keys[middle] <= key) low = middle + 1;
            else high = middle - 1;
        }
        return high;
    }

    private void Replace(long start, long end, Stamp stamp)
    {
        int index = Floor(start);
        // Stable compiled scan blocks update in place without list shifts or allocations.
        if (index >= 0 && _segments.Keys[index] == start && _segments.Values[index].End == end)
        { _segments[start] = new(end, stamp); return; }
        Segment? left = null, right = null;
        if (index >= 0 && _segments.Values[index].End > start)
        {
            long key = _segments.Keys[index]; var segment = _segments.Values[index];
            if (key < start) left = new(start, segment.Stamp);
            if (segment.End > end) right = segment;
            _segments.RemoveAt(index);
            if (left is { } preserved) { _segments.Add(key, preserved); index++; }
        }
        else index++;
        while (index < _segments.Count && _segments.Keys[index] < end)
        {
            var segment = _segments.Values[index];
            if (segment.End > end) right = segment;
            _segments.RemoveAt(index);
        }
        _segments.Add(start, new(end, stamp));
        if (right is { } tail) _segments.Add(end, tail);
    }
}
