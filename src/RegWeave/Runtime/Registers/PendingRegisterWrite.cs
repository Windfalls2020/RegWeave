using System.Buffers;
using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>Worker-owned immutable capture of desired masks and revisions (WRITE-03/05).</summary>
internal sealed class PendingRegisterWrite : IDisposable
{
    private readonly byte[] _values;
    private readonly ulong[] _masks;
    private readonly long[] _revisions;

    public PendingRegisterWrite(RegisterAreaDescriptor area, long start, int count)
    {
        Area = area.Id;
        Start = start;
        Count = count;
        IsBits = area.Addressing == RegisterAddressingMode.Bit;
        UnitBytes = area.UnitBytes;
        FullMask = area.NativeUnitBits == 64 ? ulong.MaxValue : (1UL << area.NativeUnitBits) - 1;
        ByteCount = IsBits ? (count + 7) / 8 : checked(count * UnitBytes);
        _values = ArrayPool<byte>.Shared.Rent(ByteCount);
        _masks = ArrayPool<ulong>.Shared.Rent(count);
        _revisions = ArrayPool<long>.Shared.Rent(count);
    }

    public RegisterAreaId Area { get; }
    public long Start { get; }
    public int Count { get; }
    public bool IsBits { get; }
    public int UnitBytes { get; }
    public int ByteCount { get; }
    public ulong FullMask { get; }
    public Span<byte> Values => _values.AsSpan(0, ByteCount);
    public Span<ulong> Masks => _masks.AsSpan(0, Count);
    public Span<long> Revisions => _revisions.AsSpan(0, Count);
    public bool IsDirty(int offset) => _revisions[offset] != 0;

    public bool RequiresBaseline(int offset, int count)
    {
        for (int i = offset; i < offset + count; i++)
            if (_masks[i] != FullMask) return true;
        return false;
    }

    public void ApplyUnitValues(int offset, int count, Span<byte> baseline)
    {
        for (int i = 0; i < count; i++)
            for (int b = 0; b < UnitBytes; b++)
            {
                byte mask = (byte)(_masks[offset + i] >> (b * 8));
                int target = i * UnitBytes + b;
                baseline[target] = (byte)((baseline[target] & ~mask) |
                    (_values[(offset + i) * UnitBytes + b] & mask));
            }
    }

    public void CopyBitValues(int offset, int count, Span<byte> packed)
    {
        packed[..((count + 7) / 8)].Clear();
        for (int i = 0; i < count; i++)
            if ((_values[(offset + i) / 8] & (1 << ((offset + i) % 8))) != 0)
                packed[i / 8] |= (byte)(1 << (i % 8));
    }

    public bool MatchesSuccessfulUnit(int snapshotOffset, int successfulOffset, ReadOnlySpan<byte> successful)
    {
        if (IsBits)
            return ((_values[snapshotOffset / 8] >> (snapshotOffset % 8)) & 1) ==
                ((successful[successfulOffset / 8] >> (successfulOffset % 8)) & 1);
        for (int b = 0; b < UnitBytes; b++)
        {
            byte mask = (byte)(_masks[snapshotOffset] >> (b * 8));
            if (((_values[snapshotOffset * UnitBytes + b] ^
                    successful[successfulOffset * UnitBytes + b]) & mask) != 0) return false;
        }
        return true;
    }

    public void Dispose()
    {
        ArrayPool<byte>.Shared.Return(_values);
        ArrayPool<ulong>.Shared.Return(_masks);
        ArrayPool<long>.Shared.Return(_revisions);
    }
}
