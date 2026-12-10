using Messaging.Aws;
using Messaging.Consumers;
using Wolverine;

namespace Messaging;

/// <summary>
/// What a service publishes and what it consumes. Each event type has its own
/// SNS topic (<see cref="EventNames.TopicOf"/>). Handlers are plain Wolverine
/// handlers in the service's own assembly (a class named *Handler with a Handle
/// method taking the event); Wolverine finds them at startup.
/// </summary>
public sealed class MessagingBuilder
{
    private readonly List<Type> _published = [];

    /// <summary>Publishes <typeparamref name="TEvent"/> to its own topic through the outbox.</summary>
    public MessagingBuilder Publish<TEvent>()
    {
        EventNames.NameOf(typeof(TEvent));
        if (_published.Contains(typeof(TEvent)))
        {
            throw new InvalidOperationException($"{typeof(TEvent).Name} is already published.");
        }

        _published.Add(typeof(TEvent));
        return this;
    }

    /// <summary>
    /// Consumes this service's own <paramref name="queue"/>: one queue (and one
    /// dead-letter queue) for every event type in <paramref name="events"/>,
    /// subscribed to each of their topics. A service has one queue, so one slow
    /// event type never holds up another service.
    /// </summary>
    public MessagingBuilder Consume(string queue, Action<ConsumerBuilder> events, Action<ConsumerOptions>? configure = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        if (Consumer is not null)
        {
            throw new InvalidOperationException(
                $"This service already consumes '{Consumer.Queue}'; a service has one queue for all the events it handles.");
        }

        var consumer = new ConsumerBuilder();
        events(consumer);
        if (consumer.Events.Count == 0)
        {
            throw new InvalidOperationException($"Queue '{queue}' receives no event types.");
        }

        var options = new ConsumerOptions();
        configure?.Invoke(options);
        options.Validate(queue);

        Consumer = new ConsumerRegistration(queue, consumer.Events, options);
        return this;
    }

    /// <summary>
    /// Further Wolverine settings this service needs, such as its EF Core
    /// integration (<c>UseEntityFrameworkCoreTransactions</c>).
    /// </summary>
    public MessagingBuilder Wolverine(Action<WolverineOptions> configure)
    {
        ConfigureWolverine += configure;
        return this;
    }

    internal Action<WolverineOptions>? ConfigureWolverine { get; private set; }

    internal IReadOnlyList<Type> Published => _published;

    internal IEnumerable<string> PublishedTopics => _published.Select(EventNames.TopicOf);

    internal ConsumerRegistration? Consumer { get; private set; }

    internal EventSubscription? Subscription => Consumer is null
        ? null
        : new EventSubscription(Consumer.Queue, Consumer.Events.Select(EventNames.TopicOf).ToArray());

    /// <summary>Every event type this service publishes or receives, with its wire name; names must be unique.</summary>
    internal IReadOnlyDictionary<Type, string> EventTypes
    {
        get
        {
            var byName = new Dictionary<string, Type>();
            foreach (var type in _published.Concat(Consumer?.Events ?? []).Distinct())
            {
                var name = EventNames.NameOf(type);
                if (!byName.TryAdd(name, type))
                {
                    throw new InvalidOperationException($"{type.Name} and {byName[name].Name} have the same event type '{name}'.");
                }
            }

            return byName.ToDictionary(e => e.Value, e => e.Key);
        }
    }
}

/// <summary>The event types one consumer queue receives.</summary>
public sealed class ConsumerBuilder
{
    private readonly List<Type> _events = [];

    /// <summary>Receives <typeparamref name="TEvent"/> from its topic.</summary>
    public ConsumerBuilder Receive<TEvent>()
    {
        EventNames.NameOf(typeof(TEvent));
        if (_events.Contains(typeof(TEvent)))
        {
            throw new InvalidOperationException($"{typeof(TEvent).Name} is already received on this queue.");
        }

        _events.Add(typeof(TEvent));
        return this;
    }

    internal IReadOnlyList<Type> Events => _events;
}

internal sealed record ConsumerRegistration(string Queue, IReadOnlyList<Type> Events, ConsumerOptions Options);
