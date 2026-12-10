using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using Wolverine;

namespace Messaging.CloudEvents;

/// <summary>For logs: a received event as its CloudEvents document, indented, exactly as it came in.</summary>
public static class CloudEventLog
{
    private static readonly JsonSerializerOptions Readable = new()
    {
        WriteIndented = true,
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping
    };

    public static string Indented(Envelope envelope) =>
        envelope.Data is { Length: > 0 } body ? JsonNode.Parse(body)!.ToJsonString(Readable) : "(no body)";

    /// <summary>
    /// The CloudEvent's own "id". Usually the envelope ID too, but a replayed
    /// dead letter gets its own envelope ID (see <see cref="CloudEventEnvelopeMapper"/>).
    /// </summary>
    public static string EventId(Envelope envelope) =>
        envelope.Data is { Length: > 0 } body && JsonNode.Parse(body)?["id"]?.GetValue<string>() is { } id
            ? id
            : envelope.Id.ToString();
}
