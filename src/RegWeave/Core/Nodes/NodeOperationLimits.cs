namespace RegWeave.Core;

/// <summary>Cached native service limits for the current connection. Counts apply to one service call/group,
/// not to the whole endpoint. Unsupported services have an effective count of zero. A value-byte limit bounds
/// known-size values, not arbitrary CLR object graphs.</summary>
/// <param name="ReadNodes">Maximum nodes in one read; zero when reads are unsupported.</param>
/// <param name="WriteNodes">Maximum nodes in one explicit write; zero when writes are unsupported.</param>
/// <param name="SubscriptionItems">Maximum typed items in one native subscription group; zero when unsupported.
/// Polled input caches use read limits and the session's independent input-item budget.</param>
/// <param name="ValueBytes">Maximum bytes in one known-size value (UTF-16 string storage or primitive array/value storage).</param>
public readonly record struct NodeOperationLimits(int ReadNodes, int WriteNodes, int SubscriptionItems, int ValueBytes = 1_048_576);
