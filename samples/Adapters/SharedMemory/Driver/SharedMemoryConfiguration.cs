#nullable enable
using System;
using RegWeave.Core;

namespace RegWeave.Examples.SharedMemory;

/// <summary>Places one logical process-data area inside a named mapping.</summary>
/// <param name="Descriptor">Logical geometry, access and transfer limits.</param>
/// <param name="BaseOffset">Byte offset of the area within the complete mapping.</param>
[CLSCompliant(false)]
public sealed record MemoryMappedAreaConfig(
    RegisterAreaDescriptor Descriptor,
    long BaseOffset);

/// <summary>
/// Optional peer-liveness contract. The producer owns the unsigned 64-bit counter at the
/// specified byte offset. Transfers require an observed change after open and continued
/// progress within StaleAfter. When omitted, the mapping provides local access evidence only.
/// </summary>
[CLSCompliant(false)]
public sealed record MemoryMappedHeartbeat(
    long CounterOffset,
    TimeSpan StaleAfter,
    bool RequireMonotonicIncrease = true)
{
    internal void Validate(long capacityBytes)
    {
        if (StaleAfter <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(StaleAfter));
        if (CounterOffset < 0 || CounterOffset > capacityBytes - sizeof(ulong))
            throw new ArgumentOutOfRangeException(nameof(CounterOffset), "The complete UInt64 heartbeat must fit the mapping.");
    }
}
