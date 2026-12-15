using System.Globalization;
using System.Xml;
using System.Xml.Linq;
using RegWeave.Core;

namespace RegWeave.Configuration;

/// <summary>Device-free, generated definitions and relative payload layouts; loading never opens a transport.</summary>
public sealed class RegisterMapDocument
{
    private RegisterMapDocument(RegisterDefinitionCatalog catalog, IReadOnlyDictionary<string, RegisterRecordLayout> records,
        string sourceHash, int station)
    { Catalog = catalog; Records = records; SourceHash = sourceHash; Station = station; }
    /// <summary>Validated typed register definitions owned by this map.</summary>
    public RegisterDefinitionCatalog Catalog { get; }
    /// <summary>Validated aggregate record layouts keyed by semantic name.</summary>
    public IReadOnlyDictionary<string, RegisterRecordLayout> Records { get; }
    /// <summary>Optional SHA-256 identity of the definition source. Empty when unspecified.</summary>
    public string SourceHash { get; }
    /// <summary>Optional source-local station number. Zero when unspecified.</summary>
    public int Station { get; }
    /// <summary>Composes compiled immutable definitions without parsing an XML address catalog.</summary>
    public static RegisterMapDocument Create(RegisterDefinitionCatalog catalog,
        IReadOnlyDictionary<string, RegisterRecordLayout> records, string sourceHash = "", int station = 0)
    {
        ArgumentNullException.ThrowIfNull(catalog); ArgumentNullException.ThrowIfNull(records);
        if (sourceHash is null || sourceHash.Length != 0 && (sourceHash.Length != 64 || sourceHash.Any(c => !Uri.IsHexDigit(c))))
            throw new ArgumentException("Invalid source fingerprint.", nameof(sourceHash));
        if (station < 0) throw new ArgumentOutOfRangeException(nameof(station));
        var layouts = new Dictionary<string, RegisterRecordLayout>(StringComparer.OrdinalIgnoreCase);
        foreach (var record in records)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(record.Key); ArgumentNullException.ThrowIfNull(record.Value);
            layouts.Add(record.Key, record.Value);
        }
        return new(catalog, new System.Collections.ObjectModel.ReadOnlyDictionary<string, RegisterRecordLayout>(layouts), sourceHash, station);
    }
    /// <summary>Loads a bounded version-1 register map without opening a device.
    /// Invalid declarations report their identity and XML line/position. The caller owns the stream.</summary>
    public static RegisterMapDocument Load(Stream stream)
    {
        using var reader = XmlReader.Create(stream, new XmlReaderSettings
        {
            DtdProcessing = DtdProcessing.Prohibit,
            XmlResolver = null,
            MaxCharactersInDocument = 16 * 1024 * 1024,
            IgnoreComments = true
        });
        var root = XDocument.Load(reader, LoadOptions.SetLineInfo).Root ?? throw new InvalidDataException("Missing register map root.");
        XElement location = root;
        try
        {
            if (root.Attribute("SourceHash") is null) root.SetAttributeValue("SourceHash", "");
            if (root.Attribute("Station") is null) root.SetAttributeValue("Station", "0");
            Attributes(root, "Version", "SourceHash", "Station");
            if (root.Name != "RegisterMap" || Text(root, "Version") != "1") throw new InvalidDataException("Unsupported register map version.");
            string hash = (string)root.Attribute("SourceHash")!;
            if (hash.Length != 0 && (hash.Length != 64 || hash.Any(c => !Uri.IsHexDigit(c)))) throw new InvalidDataException("Invalid source fingerprint.");
            int station = Number(root, "Station");
            if (station < 0) throw new InvalidDataException("Invalid source station.");
            var definitions = new List<IRegisterDefinition>();
            var aliases = new List<KeyValuePair<string, string>>();
            var records = new Dictionary<string, RegisterRecordLayout>(StringComparer.OrdinalIgnoreCase);
            foreach (var node in root.Elements())
            {
                location = node;
                if (node.Name == "Definition")
                {
                    Attributes(node, "Id", "Area", "Unit", "Units", "UnitBits", "Type", "Access", "Group", "Description", "BitOffset", "BitCount");
                    Empty(node);
                    if (!Enum.TryParse<RegisterAccess>(Text(node, "Access"), out var access) || !Enum.IsDefined(access)) throw new InvalidDataException("Invalid register access.");
                    int bits = Number(node, "UnitBits"), units = Number(node, "Units"), unit = Number(node, "Unit");
                    if (unit < 0 || units <= 0 || units > 1048576 || bits is not (1 or 8 or 16 or 32 or 64)) throw new InvalidDataException("Invalid register geometry.");
                    _ = checked(unit + units);
                    var binding = new RegisterBinding(new RegisterAddress(Text(node, "Area"), unit), new RegisterValueTypeId(Text(node, "Type")), new RegisterLayout(bits, units))
                    { ValueBitOffset = int.Parse(Text(node, "BitOffset"), CultureInfo.InvariantCulture), ValueBitCount = Number(node, "BitCount") };
                    binding.ValidateAgainst(new RegisterAreaDescriptor(binding.Address.Area,
                        bits == 1 ? RegisterAddressingMode.Bit : RegisterAddressingMode.Unit, bits, checked(unit + units)));
                    definitions.Add(Create(Text(node, "Id"), binding, access, Text(node, "Description"), Text(node, "Group")));
                }
                else if (node.Name == "Alias")
                {
                    Attributes(node, "Name", "Definition"); Empty(node);
                    aliases.Add(new(Text(node, "Name"), Text(node, "Definition")));
                }
                else if (node.Name == "Record")
                {
                    Attributes(node, "Name"); var fields = new List<RegisterRecordField>();
                    var fieldAliases = new List<KeyValuePair<string, string>>();
                    foreach (var field in node.Elements())
                    {
                        location = field;
                        if (field.Name == "FieldAlias")
                        {
                            Attributes(field, "Name", "Field"); Empty(field);
                            fieldAliases.Add(new(Text(field, "Name"), Text(field, "Field"))); continue;
                        }
                        if (field.Name != "Field") throw new InvalidDataException("Unknown record entry.");
                        Attributes(field, "Name", "Offset", "Bytes", "Encoding"); Empty(field);
                        fields.Add(new(Text(field, "Name"), Number(field, "Offset"), Number(field, "Bytes"), Text(field, "Encoding")));
                    }
                    var layout = new RegisterRecordLayout(Text(node, "Name"), fields, fieldAliases);
                    if (!records.TryAdd(layout.Name, layout)) throw new InvalidDataException("Duplicate record layout.");
                }
                else throw new InvalidDataException("Unknown register map entry.");
            }
            // Cross-entry catalogue failures belong to the document, not the last parsed field.
            location = root;
            return new(new RegisterDefinitionCatalog(definitions, aliases),
                new System.Collections.ObjectModel.ReadOnlyDictionary<string, RegisterRecordLayout>(records), hash, station);
        }
        catch (Exception error) when (error is InvalidDataException or ArgumentException or FormatException or OverflowException
            or KeyNotFoundException or NotSupportedException or InvalidOperationException)
        {
            var line = (IXmlLineInfo)location;
            string identity = (string?)location.Attribute("Id") ?? (string?)location.Attribute("Name") ?? location.Name.LocalName;
            throw new InvalidDataException($"Register map '{identity}', line {line.LineNumber}, position {line.LinePosition}: {error.Message}", error);
        }
    }

    private static IRegisterDefinition Create(string id, RegisterBinding b, RegisterAccess access, string description, string group)
        => b.ValueType.Value switch
        {
            "BIT" => new RegisterDefinition<bool>(id, b, access, description, group),
            "INT8" => new RegisterDefinition<sbyte>(id, b, access, description, group),
            "UINT8" => new RegisterDefinition<byte>(id, b, access, description, group),
            "INT16" => new RegisterDefinition<short>(id, b, access, description, group),
            "UINT16" => new RegisterDefinition<ushort>(id, b, access, description, group),
            "INT32" => new RegisterDefinition<int>(id, b, access, description, group),
            "REAL32" => new RegisterDefinition<float>(id, b, access, description, group),
            "UINT32" => new RegisterDefinition<uint>(id, b, access, description, group),
            "INT64" => new RegisterDefinition<long>(id, b, access, description, group),
            "UINT64" => new RegisterDefinition<ulong>(id, b, access, description, group),
            "REAL64" => new RegisterDefinition<double>(id, b, access, description, group),
            "DATETIME" => new RegisterDefinition<DateTime>(id, b, access, description, group),
            "ASCII" => new RegisterDefinition<string>(id, b, access, description, group),
            "BINARY" => new RegisterDefinition<byte[]>(id, b, access, description, group),
            _ => throw new InvalidDataException("Unsupported generated register value type.")
        };
    private static string Text(XElement element, string name)
        => (string?)element.Attribute(name) is { } value && !string.IsNullOrWhiteSpace(value) ? value : throw new InvalidDataException($"Missing {name}.");
    private static int Number(XElement element, string name) => int.Parse(Text(element, name), NumberStyles.None, CultureInfo.InvariantCulture);
    private static void Empty(XElement element) { if (element.Nodes().Any()) throw new InvalidDataException("Unexpected entry content."); }
    private static void Attributes(XElement element, params string[] names)
    {
        if (element.Attributes().Count() != names.Length || element.Attributes().Any(a => !names.Contains(a.Name.ToString()))
            || element.Nodes().Any(n => n is not XElement && (n is not XText text || !string.IsNullOrWhiteSpace(text.Value))))
            throw new InvalidDataException("Unexpected register map content.");
    }
}
