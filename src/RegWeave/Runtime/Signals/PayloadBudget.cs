using System.Runtime.CompilerServices;
using RegWeave.Core;

namespace RegWeave.Runtime;

// One counter owner, no lease allocation, wait queue, blocking reservation or finalizer.
internal sealed class PayloadBudget(long limit)
{
    private long _used, _peak, _rejected;
    internal long Used => Interlocked.Read(ref _used);
    internal long Peak => Interlocked.Read(ref _peak);
    internal long Rejected => Interlocked.Read(ref _rejected);
    internal bool TryReserve(long bytes)
    {
        if (bytes < 0) throw new ArgumentOutOfRangeException(nameof(bytes));
        long used;
        do
        {
            used = Interlocked.Read(ref _used);
            if (bytes > limit - used) { Interlocked.Increment(ref _rejected); return false; }
        } while (Interlocked.CompareExchange(ref _used, used + bytes, used) != used);
        long peak;
        while ((peak = Interlocked.Read(ref _peak)) < used + bytes
            && Interlocked.CompareExchange(ref _peak, used + bytes, peak) != peak) { }
        return true;
    }
    internal void Release(long bytes) => Interlocked.Add(ref _used, -bytes);
}

internal static class PayloadSize<T>
{
    internal static readonly bool Fixed = !RuntimeHelpers.IsReferenceOrContainsReferences<T>();
    internal static readonly bool PrimitiveArray = typeof(T).IsArray && typeof(T).GetElementType()!.IsPrimitive;
    internal static readonly bool Supported = Fixed || typeof(T) == typeof(string) || PrimitiveArray || typeof(IBoundedPayload).IsAssignableFrom(typeof(T));
    internal static int Bound(int maximum)
    {
        if (!Supported) throw new NotSupportedException("Reference-bearing custom payloads must implement IBoundedPayload.");
        int bound = Fixed ? Unsafe.SizeOf<T>() : maximum;
        if (bound <= 0 || bound > maximum) throw new InvalidDataException("Native value exceeds its payload bound.");
        return bound;
    }
    internal static long Measure(T value)
    {
        if (Fixed) return Unsafe.SizeOf<T>();
        if (value is null) return 0;
        if (value is string text) return checked(2L * text.Length);
        if (PrimitiveArray && value is Array array)
        {
            try { return Buffer.ByteLength(array); }
            catch (OverflowException error) { throw new InvalidDataException("Payload array is too large.", error); }
        }
        if (value is IBoundedPayload bounded)
        {
            long bytes = bounded.RetainedBytes;
            if (bytes <= 0) throw new InvalidDataException("Custom payload must declare a positive retained-byte bound.");
            return bytes;
        }
        throw new NotSupportedException("Reference-bearing custom payloads must implement IBoundedPayload.");
    }
    internal static long Validate(T value, long maximum)
    {
        long bytes = Measure(value);
        if (bytes > maximum) throw new InvalidDataException("Payload exceeds the configured retained-byte bound.");
        return bytes;
    }
}
