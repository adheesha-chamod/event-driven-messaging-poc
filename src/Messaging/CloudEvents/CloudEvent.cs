using System.Reflection;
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
    /// Builds the event's CloudEvent with a new ID: a UUIDv7, so IDs sort by
    /// time. Every event is unique; a retried request is recognised by its
    /// idempotency key in the outbox, not by the event ID.
    /// </summary>
    public static CloudEvent Create<TEvent>(TEvent data, string source, DateTimeOffset time)
        where TEvent : notnull =>
        new(Guid.CreateVersion7(time).ToString(),
            TypeOf(typeof(TEvent)),
            source,
            time,
            JsonSerializer.SerializeToElement(data, Json));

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
}
