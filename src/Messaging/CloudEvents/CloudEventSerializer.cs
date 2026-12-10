using System.Text;
using System.Text.Json;
using Wolverine;
using Wolverine.Runtime.Serialization;

namespace Messaging.CloudEvents;

/// <summary>
/// Wolverine serializer that writes each event as its whole CloudEvents
/// document, so the body Wolverine stores in its outbox is exactly what goes on
/// the wire. An event reloaded from the outbox after a restart is sent as
/// saved: Wolverine's own CloudEvents mapper needs the event object, which a
/// reloaded envelope no longer has, and fails on it.
/// </summary>
internal sealed class CloudEventSerializer(EventTypes eventTypes, string source) : IMessageSerializer
{
    public const string MediaType = "application/cloudevents+json";

    public string ContentType => MediaType;

    public byte[] Write(Envelope envelope)
    {
        var message = envelope.Message
                      ?? throw new InvalidOperationException($"Envelope {envelope.Id} has no event to write.");
        var time = envelope.SentAt == default ? DateTimeOffset.UtcNow : envelope.SentAt;
        return ToBytes(envelope.Id, message, time);
    }

    public byte[] WriteMessage(object message) => ToBytes(Guid.CreateVersion7(), message, DateTimeOffset.UtcNow);

    public object ReadFromData(Type messageType, Envelope envelope) =>
        Read(envelope.Data ?? throw new InvalidOperationException($"Envelope {envelope.Id} has no body."), messageType);

    public object ReadFromData(byte[] data) => Read(data, messageType: null);

    private byte[] ToBytes(Guid id, object message, DateTimeOffset time)
    {
        var data = JsonSerializer.SerializeToElement(message, message.GetType(), CloudEvent.Json);
        var cloudEvent = new CloudEvent(id.ToString(), eventTypes.NameOf(message.GetType()), source, time, data);
        return Encoding.UTF8.GetBytes(cloudEvent.ToJson());
    }

    /// <summary>
    /// Reads the event in "data". Throws <see cref="JsonException"/> if the body
    /// is not a CloudEvent or the data breaks the contract (for example a
    /// required field is missing); Wolverine then dead-letters the message.
    /// </summary>
    private object Read(byte[] body, Type? messageType)
    {
        var cloudEvent = CloudEvent.Parse(Encoding.UTF8.GetString(body));
        var type = messageType ?? eventTypes.TypeOf(cloudEvent.Type);
        return cloudEvent.Data.Deserialize(type, CloudEvent.Json)
               ?? throw new JsonException($"Event {cloudEvent.Id} has null data.");
    }
}
