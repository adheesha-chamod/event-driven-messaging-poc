using System.Text.Json;
using System.Text.Json.Nodes;
using Wolverine;

namespace Messaging;

/// <summary>For logs: a received event's data, as indented JSON.</summary>
public static class EventLog
{
    private static readonly JsonSerializerOptions Readable = new(EventJson.Options) { WriteIndented = true };

    public static string Indented(Envelope envelope) =>
        envelope.Data is { Length: > 0 } body ? JsonNode.Parse(body)!.ToJsonString(Readable) : "(no body)";
}
