using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Wolverine;
using Wolverine.AmazonSns;
using Wolverine.AmazonSqs;
using SnsAttribute = Amazon.SimpleNotificationService.Model.MessageAttributeValue;
using SqsAttribute = Amazon.SQS.Model.MessageAttributeValue;

namespace Messaging.CloudEvents;

/// <summary>
/// Puts Wolverine envelopes on SNS and SQS as plain CloudEvents documents (the
/// body <see cref="CloudEventSerializer"/> wrote), with no Wolverine headers,
/// so consumers in any language can read them. SNS raw delivery passes the
/// document to each queue unchanged.
/// </summary>
internal sealed class CloudEventEnvelopeMapper : ISnsEnvelopeMapper, ISqsEnvelopeMapper
{
    /// <summary>
    /// The type given to a body that is not a CloudEvent. No handler has it, so
    /// Wolverine moves the message, unchanged, to the dead-letter queue.
    /// </summary>
    public const string UnreadableType = "unreadable";

    public string BuildMessageBody(Envelope envelope) =>
        Encoding.UTF8.GetString(envelope.Data
                                ?? throw new InvalidOperationException($"Envelope {envelope.Id} has no body."));

    IEnumerable<KeyValuePair<string, SnsAttribute>> ISnsEnvelopeMapper.ToAttributes(Envelope envelope) => [];

    /// <summary>
    /// SQS is only sent to when an event is dead-lettered: the attributes say
    /// why, next to the unchanged body.
    /// </summary>
    IEnumerable<KeyValuePair<string, SqsAttribute>> ISqsEnvelopeMapper.ToAttributes(Envelope envelope)
    {
        foreach (var header in FailureHeaders)
        {
            if (envelope.Headers.TryGetValue(header, out var value) && !string.IsNullOrEmpty(value))
            {
                yield return new(header, new SqsAttribute { DataType = "String", StringValue = value });
            }
        }
    }

    /// <summary>The failure headers Wolverine sets on a dead letter; the stack trace stays in the logs.</summary>
    private static readonly string[] FailureHeaders = ["exception-type", "exception-message", FailedAt];

    /// <summary>When Wolverine dead-lettered the event (Unix milliseconds).</summary>
    public const string FailedAt = "failed-at";

    public string? DetermineGroupId(Envelope envelope) => null;

    void ISnsEnvelopeMapper.ReadEnvelopeData(Envelope envelope, string messageBody, IDictionary<string, SnsAttribute> attributes) =>
        Read(envelope, messageBody, deadLetteredAt: null);

    void ISqsEnvelopeMapper.ReadEnvelopeData(Envelope envelope, string messageBody, IDictionary<string, SqsAttribute> attributes) =>
        Read(envelope, messageBody, attributes.TryGetValue(FailedAt, out var failedAt) ? failedAt.StringValue : null);

    /// <summary>
    /// Keeps the whole body as the envelope's data, so a dead-lettered message
    /// is the original document and can be replayed as it is. The envelope's
    /// ID, which the durable inbox uses to drop duplicates, is the event's ID.
    /// This never throws: a body that cannot be read is dead-lettered instead.
    /// </summary>
    /// <param name="deadLetteredAt">
    /// Set when the message is a dead letter moved back for replay. Wolverine
    /// records a dead-lettered event as handled in its inbox, so the replay
    /// gets its own inbox ID (from the event ID and this time) or it would be
    /// dropped as a duplicate. Copies of one replay still share that ID.
    /// </param>
    private static void Read(Envelope envelope, string messageBody, string? deadLetteredAt)
    {
        envelope.Data = Encoding.UTF8.GetBytes(messageBody);
        envelope.ContentType = CloudEventSerializer.MediaType;

        try
        {
            var cloudEvent = CloudEvent.Parse(messageBody);
            envelope.Id = deadLetteredAt is null ? IdOf(cloudEvent) : HashToGuid($"{IdOf(cloudEvent)}\nreplay\n{deadLetteredAt}");
            envelope.MessageType = cloudEvent.Type;
            if (cloudEvent.Time != default)
            {
                envelope.SentAt = cloudEvent.Time;
            }
        }
        catch (JsonException)
        {
            envelope.Id = Guid.CreateVersion7();
            envelope.MessageType = UnreadableType;
        }
    }

    /// <summary>
    /// The event ID as a GUID. This service's IDs are UUIDs; another producer's
    /// may be any string, unique together with its source (CloudEvents rule), so
    /// those are hashed into a stable GUID.
    /// </summary>
    internal static Guid IdOf(CloudEvent cloudEvent)
    {
        if (Guid.TryParse(cloudEvent.Id, out var id))
        {
            return id;
        }

        return HashToGuid($"{cloudEvent.Source}\n{cloudEvent.Id}");
    }

    private static Guid HashToGuid(string text) => new(SHA256.HashData(Encoding.UTF8.GetBytes(text)).AsSpan(0, 16));
}
