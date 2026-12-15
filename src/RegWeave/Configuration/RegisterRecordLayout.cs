using System.Buffers.Binary;
using System.Globalization;
using System.Text;

namespace RegWeave.Configuration;

/// <summary>Encoding contract for typed register definition, transfer or endpoint composition.</summary>
public sealed record RegisterRecordField(string Name, int ByteOffset, int ByteCount, string Encoding);

/// <summary>Validated relative wire fields exported by the protocol designer, independent of endpoint addresses.</summary>
public sealed class RegisterRecordLayout
{
    private readonly IReadOnlyDictionary<string, RegisterRecordField> _lookup;
    /// <summary>Register Record Layout operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public RegisterRecordLayout(string name, IEnumerable<RegisterRecordField> fields,
        IEnumerable<KeyValuePair<string,string>>? aliases=null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name); Name=name;
        var ordered=fields.OrderBy(f=>f.ByteOffset).ToArray();
        if(ordered.Length==0) throw new ArgumentException("Empty record layout.",nameof(fields));
        int end=0;
        var lookup=new Dictionary<string,RegisterRecordField>(StringComparer.OrdinalIgnoreCase);
        foreach(var field in ordered)
        {
            if(string.IsNullOrWhiteSpace(field.Name) || !lookup.TryAdd(field.Name,field) || field.ByteOffset<end || field.ByteCount<=0)
                throw new ArgumentException("Duplicate, overlapping or invalid record field.",nameof(fields));
            end=checked(field.ByteOffset+field.ByteCount);
            if(end>1024*1024) throw new ArgumentException("Record exceeds bounded payload memory.",nameof(fields));
            if(field.Encoding is not ("ASCII" or "BINARY" or "INT16" or "INT32" or "REAL32")
                || field.Encoding=="INT16" && field.ByteCount%2!=0
                || field.Encoding is "INT32" or "REAL32" && field.ByteCount%4!=0)
                throw new ArgumentException("Invalid record encoding/extent.",nameof(fields));
        }
        ByteCount=end; Fields=Array.AsReadOnly(ordered);
        var ids=new Dictionary<string,RegisterRecordField>(lookup,StringComparer.OrdinalIgnoreCase);
        if(aliases!=null) foreach(var alias in aliases)
        {
            if(string.IsNullOrWhiteSpace(alias.Key) || !ids.TryGetValue(alias.Value,out var target)
                || lookup.TryGetValue(alias.Key,out var existing) && existing!=target)
                throw new ArgumentException("Ambiguous or unresolved record field alias.",nameof(aliases));
            lookup[alias.Key]=target;
        }
        _lookup=new System.Collections.ObjectModel.ReadOnlyDictionary<string,RegisterRecordField>(lookup);
    }
    /// <summary>Display or semantic name within the owning catalogue.</summary>
    public string Name { get; }
    /// <summary>Byte Count value within the owning register, layout or provider contract.</summary>
    public int ByteCount { get; }
    /// <summary>Fields value within the owning register, layout or provider contract.</summary>
    public IReadOnlyList<RegisterRecordField> Fields { get; }
    /// <summary>Attempts Get without substituting a fabricated successful value; inspect the returned status.</summary>
    public bool TryGet(string name,out RegisterRecordField? field)=>_lookup.TryGetValue(name,out field);
    /// <summary>Get operation within the owning register or provider contract; invalid configuration is rejected.</summary>
    public RegisterRecordField Get(string name)=>_lookup.TryGetValue(name,out var field)?field:throw new KeyNotFoundException(name);
    /// <summary>Validates observations, including vendor fields not projected into a domain object.</summary>
    public void ValidatePayload(ReadOnlySpan<byte> payload)
    {
        if (payload.Length < ByteCount || payload.Length > 1024 * 1024)
            throw new ArgumentException("Invalid record payload extent.", nameof(payload));
        foreach (var field in Fields)
        {
            var bytes = payload.Slice(field.ByteOffset, field.ByteCount);
            if (field.Encoding == "ASCII")
            { foreach (byte b in bytes) if (b > 127) throw new ArgumentException("Invalid ASCII observation."); }
            else if (field.Encoding == "REAL32" && field.ByteCount == 4
                && !float.IsFinite(BinaryPrimitives.ReadSingleLittleEndian(bytes)))
                throw new ArgumentException("Non-finite record observation.");
        }
    }
    /// <summary>Reads a generated field directly, without a name-based selector or dictionary allocation.</summary>
    public T ReadField<T>(RegisterRecordField field, ReadOnlySpan<byte> payload)
    {
        ValidateField(field, payload.Length);
        var bytes = payload.Slice(field.ByteOffset, field.ByteCount);
        object value;
        if (field.Encoding == "ASCII")
        {
            foreach (byte b in bytes) if (b > 127) throw new ArgumentException("Invalid ASCII observation.");
            value = System.Text.Encoding.ASCII.GetString(bytes).Trim('\0', ' ', '\r', '\n', '\t');
        }
        else if (field.Encoding == "INT16")
        {
            if (bytes.Length == 2 && typeof(T) == typeof(short)) value = BinaryPrimitives.ReadInt16LittleEndian(bytes);
            else
            {
                var words = new short[bytes.Length / 2];
                for (int i = 0; i < words.Length; i++) words[i] = BinaryPrimitives.ReadInt16LittleEndian(bytes.Slice(i * 2, 2));
                value = words;
            }
        }
        else if (field.Encoding == "INT32" && bytes.Length == 4) value = BinaryPrimitives.ReadInt32LittleEndian(bytes);
        else if (field.Encoding == "REAL32" && bytes.Length == 4)
        {
            float real = BinaryPrimitives.ReadSingleLittleEndian(bytes);
            if (!float.IsFinite(real)) throw new ArgumentException("Non-finite record observation.");
            value = real;
        }
        else value = bytes.ToArray();
        return value is T typed ? typed : throw new ArgumentException("Field CLR type does not match its wire encoding.");
    }

    /// <summary>Writes a generated field into a local record; validates before modifying the payload.</summary>
    public void WriteField<T>(RegisterRecordField field, Span<byte> payload, T value, byte asciiPadding = 0)
    {
        ValidateField(field, payload.Length); ArgumentNullException.ThrowIfNull(value);
        Span<byte> encoded = field.ByteCount <= 256 ? stackalloc byte[field.ByteCount] : new byte[field.ByteCount];
        encoded.Clear();
        if (field.Encoding == "ASCII" && value is string text)
        {
            if (text.Length > encoded.Length || text.Any(c => c > 127)) throw new ArgumentException("Invalid ASCII field.");
            if (asciiPadding > 127) throw new ArgumentOutOfRangeException(nameof(asciiPadding));
            encoded.Fill(asciiPadding);
            System.Text.Encoding.ASCII.GetBytes(text, encoded);
        }
        else if (field.Encoding == "INT16" && value is short[] words)
        {
            if (words.Length > encoded.Length / 2) throw new ArgumentException("Word array exceeds its field.");
            for (int i = 0; i < words.Length; i++) BinaryPrimitives.WriteInt16LittleEndian(encoded.Slice(i * 2, 2), words[i]);
        }
        else if (field.Encoding == "INT16" && encoded.Length == 2 && value is short word)
            BinaryPrimitives.WriteInt16LittleEndian(encoded, word);
        else if (field.Encoding == "INT32" && encoded.Length == 4 && value is int number)
            BinaryPrimitives.WriteInt32LittleEndian(encoded, number);
        else if (field.Encoding == "REAL32" && encoded.Length == 4 && value is float real)
        {
            if (!float.IsFinite(real)) throw new ArgumentException("Non-finite record value.");
            BinaryPrimitives.WriteSingleLittleEndian(encoded, real);
        }
        else if (value is byte[] raw && raw.Length == encoded.Length
            && (field.Encoding == "BINARY" || field.Encoding is "INT32" or "REAL32" && encoded.Length != 4)) raw.CopyTo(encoded);
        else throw new ArgumentException("Field CLR type does not match its wire encoding.");
        encoded.CopyTo(payload.Slice(field.ByteOffset, field.ByteCount));
    }
    private void ValidateField(RegisterRecordField field, int payloadBytes)
    {
        ArgumentNullException.ThrowIfNull(field);
        if (payloadBytes < ByteCount || payloadBytes > 1024 * 1024 || (!_lookup.TryGetValue(field.Name,out var expected) || expected!=field))
            throw new ArgumentException("Field and payload must belong to this record layout.");
    }
    /// <summary>Encodes a typed value into its declared wire representation with checked bounds.</summary>
    public byte[] Encode(IReadOnlyDictionary<string,object> values,int capacity)
        => Encode(values,capacity,ReadOnlySpan<byte>.Empty);
    /// <summary>Encodes a typed value into its declared wire representation with checked bounds.</summary>
    public byte[] Encode(IReadOnlyDictionary<string,object> values,int capacity,ReadOnlySpan<byte> baseline)
    {
        if(capacity<ByteCount || capacity>1024*1024) throw new ArgumentOutOfRangeException(nameof(capacity));
        if(!baseline.IsEmpty && (baseline.Length<ByteCount || baseline.Length>capacity))
            throw new ArgumentException("Invalid record baseline extent.",nameof(baseline));
        var canonical=new Dictionary<string,object>(StringComparer.OrdinalIgnoreCase);
        foreach(var value in values)
            if(!_lookup.TryGetValue(value.Key,out var field) || !canonical.TryAdd(field.Name,value.Value))
                throw new ArgumentException("Unknown or duplicate record field.",nameof(values));
        var result=new byte[capacity];
        baseline.CopyTo(result);
        foreach(var field in Fields)
        {
            if(!canonical.TryGetValue(field.Name,out var value) || value is null) continue;
            var bytes=result.AsSpan(field.ByteOffset,field.ByteCount);
            bytes.Clear();
            if(value is byte[] raw)
            {
                if(raw.Length!=bytes.Length) throw new ArgumentException("Raw field requires exact bytes.");
                raw.CopyTo(bytes); continue;
            }
            if(field.Encoding=="ASCII")
            {
                string text=Convert.ToString(value,CultureInfo.InvariantCulture)??string.Empty;
                if(text.Length>bytes.Length || text.Any(c=>c>127)) throw new ArgumentException("Invalid ASCII field.");
                System.Text.Encoding.ASCII.GetBytes(text,bytes); continue;
            }
            if(field.Encoding=="INT16" && value is short[] words)
            {
                if(words.Length>bytes.Length/2) throw new ArgumentException("Word array exceeds its field.");
                for(int i=0;i<words.Length;i++) BinaryPrimitives.WriteInt16LittleEndian(bytes.Slice(i*2,2),words[i]);
                continue;
            }
            if(field.Encoding=="INT16" && bytes.Length==2) BinaryPrimitives.WriteInt16LittleEndian(bytes,Convert.ToInt16(value,CultureInfo.InvariantCulture));
            else if(field.Encoding=="INT32" && bytes.Length==4) BinaryPrimitives.WriteInt32LittleEndian(bytes,Convert.ToInt32(value,CultureInfo.InvariantCulture));
            else if(field.Encoding=="REAL32" && bytes.Length==4)
            {
                float real=Convert.ToSingle(value,CultureInfo.InvariantCulture);
                if(!float.IsFinite(real)) throw new ArgumentException("Non-finite record value.");
                BinaryPrimitives.WriteSingleLittleEndian(bytes,real);
            }
            else throw new ArgumentException("Record value does not match its declared encoding/extent.");
        }
        return result;
    }
    /// <summary>Decodes a declared wire representation; invalid lengths and encodings are rejected.</summary>
    public IReadOnlyDictionary<string,object> Decode(ReadOnlySpan<byte> payload)
    {
        if(payload.Length<ByteCount || payload.Length>1024*1024) throw new ArgumentException("Invalid record payload extent.",nameof(payload));
        var result=new Dictionary<string,object>(StringComparer.OrdinalIgnoreCase);
        foreach(var field in Fields)
        {
            var bytes=payload.Slice(field.ByteOffset,field.ByteCount);
            object value;
            if(field.Encoding=="ASCII")
            {
                foreach(byte b in bytes) if(b>127) throw new ArgumentException("Invalid ASCII observation.");
                value=System.Text.Encoding.ASCII.GetString(bytes).Trim('\0',' ','\r','\n','\t');
            }
            else if(field.Encoding=="INT16")
            {
                if(bytes.Length==2) value=BinaryPrimitives.ReadInt16LittleEndian(bytes);
                else {var words=new short[bytes.Length/2];for(int i=0;i<words.Length;i++) words[i]=BinaryPrimitives.ReadInt16LittleEndian(bytes.Slice(i*2,2));value=words;}
            }
            else if(field.Encoding=="INT32" && bytes.Length==4) value=BinaryPrimitives.ReadInt32LittleEndian(bytes);
            else if(field.Encoding=="REAL32" && bytes.Length==4)
            {float real=BinaryPrimitives.ReadSingleLittleEndian(bytes);if(!float.IsFinite(real)) throw new ArgumentException("Non-finite record observation.");value=real;}
            else value=bytes.ToArray();
            result.Add(field.Name,value);
        }
        return new System.Collections.ObjectModel.ReadOnlyDictionary<string,object>(result);
    }
}
