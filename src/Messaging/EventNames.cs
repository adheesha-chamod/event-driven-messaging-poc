using System.Reflection;
using Wolverine.Attributes;

namespace Messaging;

/// <summary>An event class's name on the wire and the SNS topic it is published to.</summary>
public static class EventNames
{
    /// <summary>
    /// The event's wire name, from its Wolverine [MessageIdentity], for example
    /// "booking.confirmed.v1": independent of the .NET type name, so a class can
    /// be renamed or moved. A breaking change to an event needs a new name (for
    /// example booking.confirmed.v2), and so a new topic; adding optional fields
    /// does not.
    /// </summary>
    public static string NameOf(Type eventType) =>
        eventType.GetCustomAttribute<MessageIdentityAttribute>()?.Alias
        ?? throw new InvalidOperationException($"{eventType.Name} needs a [MessageIdentity] attribute with its wire name.");

    /// <summary>
    /// The event's own SNS topic: its name with dots as dashes, for example
    /// "booking-confirmed-v1". One event type per topic, so a queue gets only
    /// the event types it subscribed to, with no filter policy.
    /// </summary>
    public static string TopicOf(Type eventType) => NameOf(eventType).Replace('.', '-');
}
