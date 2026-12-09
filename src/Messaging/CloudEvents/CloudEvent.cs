using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Contracts;

namespace Messaging.CloudEvents;

/// <summary>
/// An event on the wire: a CloudEvents 1.0 JSON document (structured mode) with
/// the event in "data". SNS raw delivery passes the document to SQS unchanged,
/// so any consumer can read it, not only .NET ones.
/// </summary>
public sealed record CloudEvent(string Id, string Type, string Source, DateTimeOffset Time, JsonElement Data)
{
    /// <summary>
    /// Rules for event data: camelCase; reading fails if a required field (a
    /// constructor parameter without a default) is missing or a non-nullable one
    /// is null, so a malformed event is rejected instead of handled with empty
    /// values. Unknown fields are ignored, so producers can add fields.
    /// </summary>
    public static JsonSerializerOptions Json { get; } = new(JsonSerializerDefaults.Web)
    {
        RespectRequiredConstructorParameters = true,
        RespectNullableAnnotations = true,
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping
    };

    /// <summary>The CloudEvents "type" of an event class, from its [EventType].</summary>
    public static string TypeOf(Type eventType) =>
        eventType.GetCustomAttribute<EventTypeAttribute>()?.Name
        ?? throw new InvalidOperationException($"{eventType.Name} needs an [EventType] attribute.");

    /// <summary>
    /// Builds the event's CloudEvent. The ID is derived from the type and
    /// <paramref name="key"/> (the business key, such as the PNR), so the same
    /// event raised twice gets the same ID and consumers handle it once.
    /// </summary>
    public static CloudEvent Create<TEvent>(TEvent data, string key, string source, DateTimeOffset time)
        where TEvent : notnull
    {
        var type = TypeOf(typeof(TEvent));
        return new CloudEvent(
            DeterministicId(type, key).ToString(),
            type,
            source,
            time,
            JsonSerializer.SerializeToElement(data, Json));
    }

    public string ToJson()
    {
        using var buffer = new MemoryStream();
        using (var json = new Utf8JsonWriter(buffer, new JsonWriterOptions { Encoder = Json.Encoder }))
        {
            json.WriteStartObject();
            json.WriteString("specversion", "1.0");
            json.WriteString("id", Id);
            json.WriteString("type", Type);
            json.WriteString("source", Source);
            json.WriteString("time", Time.ToString("O"));
            json.WriteString("datacontenttype", "application/json");
            json.WritePropertyName("data");
            Data.WriteTo(json);
            json.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.GetBuffer(), 0, (int)buffer.Length);
    }

    /// <summary>Reads a CloudEvents document; throws <see cref="JsonException"/> if it is not one.</summary>
    public static CloudEvent Parse(string json)
    {
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;

        if (root.ValueKind != JsonValueKind.Object || GetString(root, "specversion") != "1.0")
        {
            throw new JsonException("Not a CloudEvents 1.0 document.");
        }

        if (!root.TryGetProperty("data", out var data) || data.ValueKind == JsonValueKind.Null)
        {
            throw new JsonException("The CloudEvent has no data.");
        }

        return new CloudEvent(
            GetString(root, "id"),
            GetString(root, "type"),
            GetString(root, "source"),
            GetTime(root),
            data.Clone());
    }

    // "time" is optional in CloudEvents; when present it must be an RFC 3339 timestamp.
    private static DateTimeOffset GetTime(JsonElement root)
    {
        if (!root.TryGetProperty("time", out var time))
        {
            return default;
        }

        return time.ValueKind == JsonValueKind.String && time.TryGetDateTimeOffset(out var value)
            ? value
            : throw new JsonException("The CloudEvent \"time\" is not a valid timestamp.");
    }

    public TEvent ReadData<TEvent>() =>
        Data.Deserialize<TEvent>(Json) ?? throw new JsonException("The CloudEvent data is null.");

    private static string GetString(JsonElement root, string name) =>
        root.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String
                                                 && value.GetString() is { Length: > 0 } text
            ? text
            : throw new JsonException($"The CloudEvent has no \"{name}\".");

    // RFC 9562 version 5 (SHA-1, name-based) UUID in a namespace of our own.
    private static readonly Guid IdNamespace = new("6f1c2a4e-3b7d-5e8f-9a0b-1c2d3e4f5a6b");

    private static Guid DeterministicId(string type, string key)
    {
        var name = Encoding.UTF8.GetBytes($"{type}:{key}");
        var input = new byte[16 + name.Length];
        IdNamespace.TryWriteBytes(input, bigEndian: true, out _);
        name.CopyTo(input, 16);

        Span<byte> hash = stackalloc byte[20];
        SHA1.HashData(input, hash);
        hash[6] = (byte)((hash[6] & 0x0F) | 0x50);
        hash[8] = (byte)((hash[8] & 0x3F) | 0x80);
        return new Guid(hash[..16], bigEndian: true);
    }
}
