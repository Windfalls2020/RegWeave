using System.Buffers.Binary;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using RegWeave.Core;

namespace RegWeave.Codecs;

/// <summary>
/// Allocation-conscious semantic codec. It converts between application values and the logical
/// value bytes described by <see cref="RegisterBinding.Layout"/>. Physical register-unit placement
/// is handled by the runtime/binding layer, not by individual device drivers.
/// </summary>
public static class RegisterCodec
{
    /// <summary>Decodes a declared wire representation; invalid lengths and encodings are rejected.</summary>
    public static T Decode<T>(RegisterBinding binding, ReadOnlySpan<byte> raw)
    {
        ArgumentNullException.ThrowIfNull(binding);
        if (raw.Length < RequiredBytes(binding)) throw new ArgumentException("Raw data is too small.", nameof(raw));
        return binding.ValueType.Value switch
        {
            "BIT" => Scalar<T, bool>(DecodeBit(binding, raw)),
            "INT8" => Scalar<T, sbyte>(unchecked((sbyte)raw[0])), "UINT8" => Scalar<T, byte>(raw[0]),
            "INT16" => Scalar<T, short>(DecodeInt16(binding.Layout, raw)),
            "UINT16" => Scalar<T, ushort>(DecodeUInt16Value(binding, raw)),
            "INT32" => Scalar<T, int>(DecodeInt32(binding.Layout, raw)),
            "UINT32" => Scalar<T, uint>(DecodeUInt32(binding.Layout, raw)),
            "INT64" => Scalar<T, long>(DecodeInt64(binding.Layout, raw)),
            "UINT64" => Scalar<T, ulong>(DecodeUInt64(binding.Layout, raw)),
            "REAL32" => Scalar<T, float>(DecodeReal32(binding.Layout, raw)),
            "REAL64" => Scalar<T, double>(DecodeReal64(binding.Layout, raw)),
            "DATETIME" => Scalar<T, DateTime>(DecodeDateTime(binding.Layout, raw)),
            _ => (T)DecodeObject(binding, raw)
        };
    }

    private static T Scalar<T, TValue>(TValue value) where TValue : struct
    {
        if (typeof(T) != typeof(TValue)) return (T)(object)value; // Preserve legacy boxed/interface/nullable casts.
        return Unsafe.As<TValue, T>(ref value);
    }

    /// <summary>Decodes a wire value using its declared runtime value type.</summary>
    public static object DecodeObject(RegisterBinding binding, ReadOnlySpan<byte> raw)
    {
        ArgumentNullException.ThrowIfNull(binding);
        int required = RequiredBytes(binding);
        if (raw.Length < required)
            throw new ArgumentException($"Raw data is too small. Required {required} bytes.", nameof(raw));

        return binding.ValueType.Value switch
        {
            "BIT" => DecodeBit(binding, raw),
            "INT8" => unchecked((sbyte)raw[0]),
            "UINT8" => raw[0],
            "INT16" => DecodeInt16(binding.Layout, raw),
            "UINT16" => DecodeUInt16Value(binding, raw),
            "INT32" => DecodeInt32(binding.Layout, raw),
            "UINT32" => DecodeUInt32(binding.Layout, raw),
            "INT64" => DecodeInt64(binding.Layout, raw),
            "UINT64" => DecodeUInt64(binding.Layout, raw),
            "REAL32" => DecodeReal32(binding.Layout, raw),
            "REAL64" => DecodeReal64(binding.Layout, raw),
            "ASCII" => DecodeAscii(binding.Layout, raw),
            "BINARY" => raw[..required].ToArray(),
            "DATETIME" => DecodeDateTime(binding.Layout, raw),
            _ => throw new NotSupportedException($"Unknown register value type '{binding.ValueType}'.")
        };
    }

    /// <summary>Parses a diagnostic edit using its declared CLR type and invariant numeric formatting.</summary>
    public static object ParseInvariant(IRegisterDefinition definition, string text)
    {
        ArgumentNullException.ThrowIfNull(definition);
        ArgumentNullException.ThrowIfNull(text);
        if ((definition.ClrType == typeof(float) || definition.ClrType == typeof(double)) && text.Contains(','))
            throw new FormatException("Use a period as the decimal separator; digit grouping is not supported.");
        object value = definition.ClrType == typeof(string) ? text
            : definition.ClrType == typeof(byte[]) ? Convert.FromHexString(text.Replace(" ", ""))
            : definition.ClrType == typeof(bool) ? text.Trim() switch { "0" => false, "1" => true, _ => bool.Parse(text) }
            : definition.ClrType == typeof(DateTime) ? DateTime.Parse(text, CultureInfo.InvariantCulture)
            : Convert.ChangeType(text, definition.ClrType, CultureInfo.InvariantCulture);
        if (value is float f && !float.IsFinite(f) || value is double d && !double.IsFinite(d))
            throw new FormatException("A finite numeric value is required.");
        return value;
    }

    /// <summary>Encodes a typed value into its declared wire representation with checked bounds.</summary>
    public static int Encode<T>(RegisterBinding binding, T value, Span<byte> destination)
        => EncodeObject(binding, value!, destination);

    /// <summary>Encodes a runtime-typed value using its declared wire representation.</summary>
    public static int EncodeObject(RegisterBinding binding, object value, Span<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(binding);
        int required = RequiredBytes(binding);
        if (destination.Length < required)
            throw new ArgumentException($"Destination is too small. Required {required} bytes.", nameof(destination));

        return binding.ValueType.Value switch
        {
            "BIT" => throw new InvalidOperationException("BIT values are encoded by the runtime's bit path."),
            "INT8" => EncodeInt8(Convert.ToSByte(value, CultureInfo.InvariantCulture), destination),
            "UINT8" => EncodeUInt8(Convert.ToByte(value, CultureInfo.InvariantCulture), destination),
            "INT16" => EncodeInt16(binding.Layout, Convert.ToInt16(value, CultureInfo.InvariantCulture), destination),
            "UINT16" => EncodeUInt16Value(binding, Convert.ToUInt16(value, CultureInfo.InvariantCulture), destination),
            "INT32" => EncodeInt32(binding.Layout, Convert.ToInt32(value, CultureInfo.InvariantCulture), destination),
            "UINT32" => EncodeUInt32(binding.Layout, Convert.ToUInt32(value, CultureInfo.InvariantCulture), destination),
            "INT64" => EncodeInt64(binding.Layout, Convert.ToInt64(value, CultureInfo.InvariantCulture), destination),
            "UINT64" => EncodeUInt64(binding.Layout, Convert.ToUInt64(value, CultureInfo.InvariantCulture), destination),
            "REAL32" => EncodeReal32(binding.Layout, Convert.ToSingle(value, CultureInfo.InvariantCulture), destination),
            "REAL64" => EncodeReal64(binding.Layout, Convert.ToDouble(value, CultureInfo.InvariantCulture), destination),
            "ASCII" => EncodeAscii(binding.Layout, Convert.ToString(value, CultureInfo.InvariantCulture) ?? string.Empty, destination),
            "BINARY" => EncodeBinary(binding, value, destination),
            "DATETIME" => EncodeDateTime(binding.Layout, (DateTime)value, destination),
            _ => throw new NotSupportedException($"Unknown register value type '{binding.ValueType}'.")
        };
    }

    internal static void CreatePhysicalValueMask(RegisterBinding binding, Span<byte> mask)
    {
        mask.Clear();
        if (binding.IsUInt16Slice)
        { EncodeUInt16(binding.Layout, checked((ushort)(((1u << binding.ValueBitCount) - 1) << binding.ValueBitOffset)),
            mask.Slice(binding.ValueByteOffset, binding.Layout.PhysicalByteCount)); return; }
        if (binding.IsBitBinding)
        { SetBitValue(binding, mask.Slice(binding.ValueByteOffset, binding.Layout.PhysicalByteCount), true); return; }
        if (binding.ValueType == BuiltInValueTypes.Bytes || binding.ValueType == BuiltInValueTypes.Int8 || binding.ValueType == BuiltInValueTypes.UInt8)
        { mask.Slice(binding.ValueByteOffset, binding.LogicalByteCount).Fill(0xFF); return; }
        int logical = binding.LogicalByteCount;
        byte[]? rented = null;
        Span<byte> canonical = logical <= 256 ? stackalloc byte[256] : (rented = System.Buffers.ArrayPool<byte>.Shared.Rent(logical));
        try
        {
            canonical = canonical[..logical]; canonical.Fill(0xFF);
            PackUnits(canonical, mask.Slice(binding.ValueByteOffset, binding.Layout.PhysicalByteCount), binding.Layout, binding.Layout.PhysicalByteCount);
        }
        finally { if (rented is not null) System.Buffers.ArrayPool<byte>.Shared.Return(rented); }
    }

    private static ushort DecodeUInt16Value(RegisterBinding binding, ReadOnlySpan<byte> raw)
    {
        ValidateUInt16Slice(binding);
        ushort word = DecodeUInt16(binding.Layout, raw);
        return binding.IsUInt16Slice ? (ushort)((word >> binding.ValueBitOffset) & ((1u << binding.ValueBitCount) - 1)) : word;
    }
    private static int EncodeUInt16Value(RegisterBinding binding, ushort value, Span<byte> raw)
    {
        ValidateUInt16Slice(binding);
        if (binding.IsUInt16Slice)
        {
            uint maximum = (1u << binding.ValueBitCount) - 1;
            if (value > maximum) throw new ArgumentOutOfRangeException(nameof(value), "Value exceeds its declared numeric bit slice.");
            value = checked((ushort)(value << binding.ValueBitOffset));
        }
        return EncodeUInt16(binding.Layout, value, raw);
    }
    private static void ValidateUInt16Slice(RegisterBinding binding)
    {
        if(binding.IsUInt16Slice && (binding.ValueBitOffset is < 0 or > 15 || binding.ValueBitCount is < 1 or > 16
            || binding.ValueBitOffset+binding.ValueBitCount>16 || binding.Layout.PhysicalByteCount!=2))
            throw new ArgumentException("Invalid UINT16 numeric bit slice.",nameof(binding));
    }
    /// <summary>Returns the exact encoded byte extent of the binding.</summary>
    public static int RequiredBytes(RegisterBinding binding)
    {
        if (binding.ValueType == BuiltInValueTypes.Bit) return 0;
        return binding.LogicalByteCount;
    }

    /// <summary>Returns the native unit count needed by the declared value type.</summary>
    public static int RequiredUnits(RegisterAreaDescriptor area, RegisterValueTypeId valueType, int asciiUnitCount = 0)
    {
        if (valueType == BuiltInValueTypes.Bit) return 1;
        if (valueType is { } && area.Addressing == RegisterAddressingMode.Bit)
            throw new InvalidOperationException("Non-BIT values cannot be bound to native bit areas.");

        int bytes = valueType.Value switch
        {
            "INT8" or "UINT8" => 1,
            "INT16" or "UINT16" => 2,
            "INT32" or "UINT32" or "REAL32" => 4,
            "INT64" or "UINT64" or "REAL64" => 8,
            "DATETIME" => 12,
            "ASCII" or "BINARY" => asciiUnitCount > 0
                ? checked(asciiUnitCount * area.UnitBytes)
                : throw new ArgumentOutOfRangeException(nameof(asciiUnitCount)),
            _ => throw new NotSupportedException($"Unknown type '{valueType}'.")
        };

        return checked((bytes + area.UnitBytes - 1) / area.UnitBytes);
    }

    /// <summary>Decode Bit Value operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static bool DecodeBitValue(RegisterBinding binding, ReadOnlySpan<byte> raw)
        => DecodeBit(binding, raw);

    /// <summary>Set Bit Value operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public static void SetBitValue(RegisterBinding binding, Span<byte> raw, bool value)
    {
        if (binding.BitIndex < 0)
        {
            if (raw.Length == 0) throw new ArgumentException("Raw buffer is empty.", nameof(raw));
            if (value) raw[0] |= 1;
            else raw[0] &= 0xFE;
            return;
        }

        int scalarBytes = binding.Layout.PhysicalByteCount;
        if (scalarBytes is < 1 or > 8)
            throw new NotSupportedException("Bit bindings support 8/16/32/64-bit logical units.");
        if (binding.BitIndex >= scalarBytes * 8)
            throw new ArgumentOutOfRangeException(nameof(binding.BitIndex));

        ulong current = DecodeUnsigned(binding.Layout, raw, scalarBytes);
        ulong mask = 1UL << CanonicalBitIndex(binding);
        current = value ? current | mask : current & ~mask;
        EncodeUnsigned(binding.Layout, current, scalarBytes, raw);
    }

    private static bool DecodeBit(RegisterBinding binding, ReadOnlySpan<byte> raw)
    {
        if (binding.BitIndex < 0)
            return raw.Length > 0 && (raw[0] & 1) != 0;

        int scalarBytes = binding.Layout.PhysicalByteCount;
        if (scalarBytes is < 1 or > 8)
            throw new NotSupportedException("Bit bindings support 8/16/32/64-bit logical units.");
        if (binding.BitIndex >= scalarBytes * 8)
            throw new ArgumentOutOfRangeException(nameof(binding.BitIndex));
        ulong current = DecodeUnsigned(binding.Layout, raw, scalarBytes);
        return ((current >> CanonicalBitIndex(binding)) & 1UL) != 0;
    }

    // Bit order numbers bits within each canonical byte, consistently with shadow word-bit views.
    // Byte order and unit order are handled independently by DecodeUnsigned/EncodeUnsigned.
    private static int CanonicalBitIndex(RegisterBinding binding)
        => binding.Layout.BitOrder == BitOrder.LeastSignificantBitFirst ? binding.BitIndex
            : (binding.BitIndex / 8) * 8 + 7 - binding.BitIndex % 8;

    private static short DecodeInt16(RegisterLayout layout, ReadOnlySpan<byte> raw)
        => unchecked((short)DecodeUnsigned(layout, raw, 2));

    private static ushort DecodeUInt16(RegisterLayout layout, ReadOnlySpan<byte> raw)
        => unchecked((ushort)DecodeUnsigned(layout, raw, 2));

    private static int DecodeInt32(RegisterLayout layout, ReadOnlySpan<byte> raw)
        => unchecked((int)DecodeUnsigned(layout, raw, 4));

    private static uint DecodeUInt32(RegisterLayout layout, ReadOnlySpan<byte> raw)
        => unchecked((uint)DecodeUnsigned(layout, raw, 4));

    private static long DecodeInt64(RegisterLayout layout, ReadOnlySpan<byte> raw)
        => unchecked((long)DecodeUnsigned(layout, raw, 8));

    private static ulong DecodeUInt64(RegisterLayout layout, ReadOnlySpan<byte> raw)
        => DecodeUnsigned(layout, raw, 8);

    private static float DecodeReal32(RegisterLayout layout, ReadOnlySpan<byte> raw)
        => BitConverter.UInt32BitsToSingle(unchecked((uint)DecodeUnsigned(layout, raw, 4)));

    private static double DecodeReal64(RegisterLayout layout, ReadOnlySpan<byte> raw)
        => BitConverter.UInt64BitsToDouble(DecodeUnsigned(layout, raw, 8));

    private static string DecodeAscii(RegisterLayout layout, ReadOnlySpan<byte> raw)
    {
        int length = layout.PhysicalByteCount;
        Span<byte> chars = length <= 1024 ? stackalloc byte[length] : new byte[length];
        UnpackUnits(raw, chars, layout, length);
        foreach (byte character in chars) if (character > 127) throw new FormatException("ASCII payload contains a non-ASCII byte.");
        return Encoding.ASCII.GetString(chars).TrimEnd('\0', ' ', '\r', '\n');
    }

    private static DateTime DecodeDateTime(RegisterLayout layout, ReadOnlySpan<byte> raw)
    {
        const int scalarBytes = 12;
        if (layout.PhysicalByteCount < scalarBytes)
            throw new InvalidOperationException("The built-in DATETIME codec requires 12 physical bytes.");

        Span<byte> canonical = stackalloc byte[scalarBytes];
        UnpackUnits(raw, canonical, layout, scalarBytes);
        ushort year = BinaryPrimitives.ReadUInt16LittleEndian(canonical.Slice(0, 2));
        ushort month = BinaryPrimitives.ReadUInt16LittleEndian(canonical.Slice(2, 2));
        ushort day = BinaryPrimitives.ReadUInt16LittleEndian(canonical.Slice(4, 2));
        ushort hour = BinaryPrimitives.ReadUInt16LittleEndian(canonical.Slice(6, 2));
        ushort minute = BinaryPrimitives.ReadUInt16LittleEndian(canonical.Slice(8, 2));
        ushort second = BinaryPrimitives.ReadUInt16LittleEndian(canonical.Slice(10, 2));
        return new DateTime(year, month, day, hour, minute, second, DateTimeKind.Unspecified);
    }

    private static int EncodeInt8(sbyte value, Span<byte> destination)
    {
        destination[0] = unchecked((byte)value);
        return 1;
    }

    private static int EncodeUInt8(byte value, Span<byte> destination)
    {
        destination[0] = value;
        return 1;
    }

    private static int EncodeInt16(RegisterLayout layout, short value, Span<byte> destination)
        => EncodeUnsigned(layout, unchecked((ushort)value), 2, destination);

    private static int EncodeUInt16(RegisterLayout layout, ushort value, Span<byte> destination)
        => EncodeUnsigned(layout, value, 2, destination);

    private static int EncodeInt32(RegisterLayout layout, int value, Span<byte> destination)
        => EncodeUnsigned(layout, unchecked((uint)value), 4, destination);

    private static int EncodeUInt32(RegisterLayout layout, uint value, Span<byte> destination)
        => EncodeUnsigned(layout, value, 4, destination);

    private static int EncodeInt64(RegisterLayout layout, long value, Span<byte> destination)
        => EncodeUnsigned(layout, unchecked((ulong)value), 8, destination);

    private static int EncodeUInt64(RegisterLayout layout, ulong value, Span<byte> destination)
        => EncodeUnsigned(layout, value, 8, destination);

    private static int EncodeReal32(RegisterLayout layout, float value, Span<byte> destination)
        => EncodeUnsigned(layout, BitConverter.SingleToUInt32Bits(value), 4, destination);

    private static int EncodeReal64(RegisterLayout layout, double value, Span<byte> destination)
        => EncodeUnsigned(layout, BitConverter.DoubleToUInt64Bits(value), 8, destination);

    private static int EncodeAscii(RegisterLayout layout, string value, Span<byte> destination)
    {
        int capacity = layout.PhysicalByteCount;
        destination[..capacity].Clear();
        if (value.Length > capacity) throw new ArgumentException("ASCII value exceeds its declared capacity.", nameof(value));
        foreach (char character in value) if (character > 127) throw new ArgumentException("ASCII value contains a non-ASCII character.", nameof(value));
        int count = value.Length;
        Span<byte> chars = capacity <= 1024 ? stackalloc byte[capacity] : new byte[capacity];
        chars.Clear();
        for (int i = 0; i < count; i++) chars[i] = (byte)value[i];
        PackUnits(chars[..capacity], destination, layout, capacity);
        return capacity;
    }

    private static int EncodeBinary(RegisterBinding binding, object value, Span<byte> destination)
    {
        if (value is not byte[] bytes)
            throw new ArgumentException("BINARY values must be byte[].", nameof(value));
        int count = Math.Min(bytes.Length, binding.LogicalByteCount);
        destination[..binding.LogicalByteCount].Clear();
        bytes.AsSpan(0, count).CopyTo(destination);
        return binding.LogicalByteCount;
    }

    private static int EncodeDateTime(RegisterLayout layout, DateTime value, Span<byte> destination)
    {
        const int scalarBytes = 12;
        if (layout.PhysicalByteCount < scalarBytes)
            throw new InvalidOperationException("The built-in DATETIME codec requires 12 physical bytes.");

        Span<byte> canonical = stackalloc byte[scalarBytes];
        BinaryPrimitives.WriteUInt16LittleEndian(canonical.Slice(0, 2), checked((ushort)value.Year));
        BinaryPrimitives.WriteUInt16LittleEndian(canonical.Slice(2, 2), checked((ushort)value.Month));
        BinaryPrimitives.WriteUInt16LittleEndian(canonical.Slice(4, 2), checked((ushort)value.Day));
        BinaryPrimitives.WriteUInt16LittleEndian(canonical.Slice(6, 2), checked((ushort)value.Hour));
        BinaryPrimitives.WriteUInt16LittleEndian(canonical.Slice(8, 2), checked((ushort)value.Minute));
        BinaryPrimitives.WriteUInt16LittleEndian(canonical.Slice(10, 2), checked((ushort)value.Second));
        PackUnits(canonical, destination[..layout.PhysicalByteCount], layout, layout.PhysicalByteCount);
        return layout.PhysicalByteCount;
    }

    private static ulong DecodeUnsigned(RegisterLayout layout, ReadOnlySpan<byte> raw, int scalarBytes)
    {
        if (scalarBytes <= 0 || scalarBytes > 8) throw new ArgumentOutOfRangeException(nameof(scalarBytes));
        Span<byte> canonical = stackalloc byte[8];
        canonical.Clear();
        UnpackUnits(raw, canonical[..scalarBytes], layout, scalarBytes);
        return BinaryPrimitives.ReadUInt64LittleEndian(canonical);
    }

    private static int EncodeUnsigned(RegisterLayout layout, ulong value, int scalarBytes, Span<byte> destination)
    {
        if (scalarBytes <= 0 || scalarBytes > 8) throw new ArgumentOutOfRangeException(nameof(scalarBytes));
        int total = checked(layout.PhysicalByteCount);
        if (destination.Length < total) throw new ArgumentException("Destination is too small.", nameof(destination));
        destination[..total].Clear();
        Span<byte> canonical = stackalloc byte[8];
        BinaryPrimitives.WriteUInt64LittleEndian(canonical, value);
        PackUnits(canonical[..scalarBytes], destination[..total], layout, total);
        return total;
    }

    private static void UnpackUnits(ReadOnlySpan<byte> encoded, Span<byte> canonicalLittleEndian, RegisterLayout layout, int scalarBytes)
    {
        int unitBytes = layout.UnitBytes;
        if (unitBytes <= 0) throw new InvalidOperationException("A byte-oriented layout is required for this codec.");
        int units = checked((scalarBytes + unitBytes - 1) / unitBytes);
        canonicalLittleEndian[..scalarBytes].Clear();

        for (int logical = 0; logical < units; logical++)
        {
            int physicalUnit = layout.UnitOrder == UnitOrder.LowUnitFirst ? logical : units - 1 - logical;
            int src = checked(physicalUnit * unitBytes);
            int dst = checked(logical * unitBytes);
            int count = Math.Min(unitBytes, scalarBytes - dst);
            if (count <= 0) break;
            if (src + unitBytes > encoded.Length) throw new ArgumentException("Encoded data is too small.", nameof(encoded));

            if (layout.ByteOrder == ByteOrder.Little)
            {
                encoded.Slice(src, count).CopyTo(canonicalLittleEndian.Slice(dst, count));
            }
            else
            {
                for (int i = 0; i < count; i++)
                    canonicalLittleEndian[dst + i] = encoded[src + (unitBytes - 1 - i)];
            }
        }
    }

    private static void PackUnits(ReadOnlySpan<byte> canonicalLittleEndian, Span<byte> encoded, RegisterLayout layout, int totalBytes)
    {
        int unitBytes = layout.UnitBytes;
        if (unitBytes <= 0) throw new InvalidOperationException("A byte-oriented layout is required for this codec.");
        encoded[..totalBytes].Clear();
        int units = checked((canonicalLittleEndian.Length + unitBytes - 1) / unitBytes);

        for (int logical = 0; logical < units; logical++)
        {
            int physicalUnit = layout.UnitOrder == UnitOrder.LowUnitFirst ? logical : units - 1 - logical;
            int src = checked(logical * unitBytes);
            int dst = checked(physicalUnit * unitBytes);
            int count = Math.Min(unitBytes, canonicalLittleEndian.Length - src);
            if (count <= 0) break;
            if (dst + unitBytes > encoded.Length) throw new ArgumentException("Encoded destination is too small.", nameof(encoded));

            if (layout.ByteOrder == ByteOrder.Little)
            {
                canonicalLittleEndian.Slice(src, count).CopyTo(encoded.Slice(dst, count));
            }
            else
            {
                for (int i = 0; i < count; i++)
                    encoded[dst + (unitBytes - 1 - i)] = canonicalLittleEndian[src + i];
            }
        }
    }

    private static ushort ReadUnitAsUInt16(ReadOnlySpan<byte> raw, int unitIndex, RegisterLayout layout)
    {
        int offset = checked(unitIndex * layout.UnitBytes);
        ReadOnlySpan<byte> unit = raw.Slice(offset, 2);
        return layout.ByteOrder == ByteOrder.Little
            ? BinaryPrimitives.ReadUInt16LittleEndian(unit)
            : BinaryPrimitives.ReadUInt16BigEndian(unit);
    }

    private static void WriteUnit(Span<byte> raw, int unitIndex, ushort value, RegisterLayout layout)
    {
        int offset = checked(unitIndex * layout.UnitBytes);
        Span<byte> unit = raw.Slice(offset, 2);
        if (layout.ByteOrder == ByteOrder.Little)
            BinaryPrimitives.WriteUInt16LittleEndian(unit, value);
        else
            BinaryPrimitives.WriteUInt16BigEndian(unit, value);
    }
}
