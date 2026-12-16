#nullable enable
using System;
using System.Buffers.Binary;
using System.Net;
using RegWeave.Core;

namespace RegWeave.Examples.PowerPmac;

/// <summary>Connection settings and byte geometry for one Power PMAC user-memory session.</summary>
/// <param name="IpAddress">Ip Address value within the owning register, layout or provider contract.</param>
/// <param name="CommunicationMode">Communication Mode value within the owning register, layout or provider contract.</param>
/// <param name="SendTimeoutMs">Send Timeout Ms value within the owning register, layout or provider contract.</param>
/// <param name="ReceiveTimeoutMs">Receive Timeout Ms value within the owning register, layout or provider contract.</param>
/// <param name="BigEndian">Big Endian value within the owning register, layout or provider contract.</param>
/// <param name="UseUserMemoryLock">Use User Memory Lock value within the owning register, layout or provider contract.</param>
/// <param name="UserMemoryBytes">User Memory Bytes value within the owning register, layout or provider contract.</param>
[CLSCompliant(false)]
public sealed record PowerPmacEndpoint(
    string IpAddress,
    uint CommunicationMode = 0,
    int SendTimeoutMs = 1000,
    int ReceiveTimeoutMs = 1000,
    bool BigEndian = false,
    bool UseUserMemoryLock = false,
    long UserMemoryBytes = 1024 * 1024)
{
    // Validation is shared by physical and simulated composition. It performs no native calls.
    internal uint GetNativeAddress()
    {
        if (SendTimeoutMs is < 1 or > 3000 || ReceiveTimeoutMs is < 1 or > 3000)
            throw new ArgumentOutOfRangeException(nameof(SendTimeoutMs), "Native send/receive timeouts must be 1..3000 ms; these are not a DTKConnect deadline.");
        if (UserMemoryBytes <= 0 || UserMemoryBytes > (long)uint.MaxValue + 1)
            throw new ArgumentOutOfRangeException(nameof(UserMemoryBytes), "User memory must fit the native 32-bit byte address space.");
        if (!IPAddress.TryParse(IpAddress, out var address) || address.AddressFamily != System.Net.Sockets.AddressFamily.InterNetwork)
            throw new ArgumentException("Power PMAC requires an IPv4 address.", nameof(IpAddress));
        return BinaryPrimitives.ReadUInt32BigEndian(address.GetAddressBytes());
    }
}
