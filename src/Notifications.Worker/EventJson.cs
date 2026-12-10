using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using Messaging.CloudEvents;
using Messaging.Consumers;

namespace Notifications.Worker;

/// <summary>
/// Shows a received event as its CloudEvents JSON document, indented, so the
/// log shows exactly what the event carries. Rebuilt from the handler's event
/// and context: the same document that was published, except fields the event
/// record does not know (there are none today).
/// </summary>
internal static class EventJson
{
    private static readonly JsonSerializerOptions Readable = new()
    {
        WriteIndented = true,
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping
    };

    public static string Format<TEvent>(TEvent data, EventContext context)
    {
        var cloudEvent = new CloudEvent(context.EventId, context.EventType, context.Source, context.Time,
            JsonSerializer.SerializeToElement(data, CloudEvent.Json));
        return JsonNode.Parse(cloudEvent.ToJson())!.ToJsonString(Readable);
    }
}
