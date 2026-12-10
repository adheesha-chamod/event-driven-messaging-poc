using System.Text.Json;
using Messaging.CloudEvents;
using Microsoft.Extensions.DependencyInjection;

namespace Messaging.Consumers;

/// <summary>
/// The event types one consumer queue receives, the topic each comes from and
/// the handler for each. A service has one queue for all the events it
/// handles, so one slow handler type never blocks another service.
/// </summary>
public sealed class EventConsumerBuilder
{
    private readonly Dictionary<string, EventRoute> _routes = new();

    /// <summary>Handles <typeparamref name="TEvent"/>, published to <paramref name="topic"/>, with <typeparamref name="THandler"/>.</summary>
    public EventConsumerBuilder Handle<TEvent, THandler>(string topic)
        where THandler : class, IEventHandler<TEvent>
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        var eventType = CloudEvent.TypeOf(typeof(TEvent));
        if (_routes.ContainsKey(eventType))
        {
            throw new InvalidOperationException($"Event type '{eventType}' already has a handler on this queue.");
        }

        _routes[eventType] = new EventRoute(
            topic,
            eventType,
            typeof(THandler),
            cloudEvent => (object?)cloudEvent.ReadData<TEvent>()
                          ?? throw new JsonException($"Event {cloudEvent.Id} has no data."),
            (services, data, context, ct) =>
                services.GetRequiredService<THandler>().HandleAsync((TEvent)data, context, ct));
        return this;
    }

    internal IReadOnlyDictionary<string, EventRoute> Routes => _routes;
}

/// <summary>How one event type is read and handled on a queue.</summary>
/// <param name="Read">Reads the event's data; throws for data that does not match the contract.</param>
/// <param name="Handle">Runs the handler, resolved from the given (scoped) services.</param>
internal sealed record EventRoute(
    string Topic,
    string EventType,
    Type HandlerType,
    Func<CloudEvent, object> Read,
    Func<IServiceProvider, object, EventContext, CancellationToken, Task> Handle);
