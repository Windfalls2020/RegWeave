using System.Buffers.Binary;
using System.Text;
using RegWeave.Core;

namespace RegWeave.Codecs;

/// <summary>Strict text encoding over a fixed-capacity byte block. Optional unsigned 1/2/4-byte prefix counts encoded bytes, not characters.</summary>
public sealed class TextPayloadCodec : IPayloadCodec<string>
{
    private readonly Encoding _encoding;
    private readonly int _prefix;
    private readonly bool _bigEndian;
    /// <summary>Configure encoding and framing explicitly. Without a prefix, trailing NUL characters are padding; spaces are preserved.</summary>
    public TextPayloadCodec(int byteCount, Encoding encoding, int lengthPrefixBytes = 0, ByteOrder prefixByteOrder = ByteOrder.Little)
    {
        ArgumentNullException.ThrowIfNull(encoding);
        if (lengthPrefixBytes is not (0 or 1 or 2 or 4)) throw new ArgumentOutOfRangeException(nameof(lengthPrefixBytes));
        if (byteCount <= lengthPrefixBytes) throw new ArgumentOutOfRangeException(nameof(byteCount));
        if (!Enum.IsDefined(prefixByteOrder)) throw new ArgumentOutOfRangeException(nameof(prefixByteOrder));
        _encoding = (Encoding)encoding.Clone();
        _encoding.EncoderFallback = EncoderFallback.ExceptionFallback;
        _encoding.DecoderFallback = DecoderFallback.ExceptionFallback;
        if (lengthPrefixBytes == 0 && (_encoding.CodePage is 1200 or 1201 && byteCount % 2 != 0
            || _encoding.CodePage is 12000 or 12001 && byteCount % 4 != 0))
            throw new ArgumentException("Fixed-width Unicode capacity must contain complete code units.", nameof(byteCount));
        ByteCount = byteCount; _prefix = lengthPrefixBytes; _bigEndian = prefixByteOrder == ByteOrder.Big;
    }
    /// <inheritdoc />
    public int ByteCount { get; }
    /// <inheritdoc />
    public string Decode(ReadOnlySpan<byte> source)
    {
        if (source.Length != ByteCount) throw new ArgumentException("Payload capacity mismatch.", nameof(source));
        uint length = _prefix switch
        {
            0 => (uint)ByteCount, 1 => source[0],
            2 => _bigEndian ? BinaryPrimitives.ReadUInt16BigEndian(source) : BinaryPrimitives.ReadUInt16LittleEndian(source),
            _ => _bigEndian ? BinaryPrimitives.ReadUInt32BigEndian(source) : BinaryPrimitives.ReadUInt32LittleEndian(source)
        };
        if (length > ByteCount - _prefix) throw new FormatException("Text length exceeds block capacity.");
        string value = _encoding.GetString(source.Slice(_prefix, (int)length));
        return _prefix == 0 ? value.TrimEnd('\0') : value;
    }
    /// <inheritdoc />
    public void Encode(string value, Span<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(value);
        if (destination.Length != ByteCount) throw new ArgumentException("Payload capacity mismatch.", nameof(destination));
        int length = _encoding.GetByteCount(value);
        if (length > ByteCount - _prefix || _prefix == 1 && length > byte.MaxValue || _prefix == 2 && length > ushort.MaxValue)
            throw new ArgumentException("Encoded text exceeds block or length-prefix capacity.", nameof(value));
        destination.Clear();
        _encoding.GetBytes(value.AsSpan(), destination[_prefix..]);
        if (_prefix == 1) destination[0] = (byte)length;
        else if (_prefix == 2) { if (_bigEndian) BinaryPrimitives.WriteUInt16BigEndian(destination, (ushort)length); else BinaryPrimitives.WriteUInt16LittleEndian(destination, (ushort)length); }
        else if (_prefix == 4) { if (_bigEndian) BinaryPrimitives.WriteUInt32BigEndian(destination, (uint)length); else BinaryPrimitives.WriteUInt32LittleEndian(destination, (uint)length); }
    }
}
