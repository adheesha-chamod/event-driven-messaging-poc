using Messaging.Aws;
using Messaging.CloudEvents;
using Messaging.Consumers;
using Wolverine;

namespace Messaging;

/// <summary>
/// What a service publishes and what it consumes. Handlers are plain Wolverine
/// handlers in the service's own assembly (a class named *Handler with a
/// Handle method taking the event); Wolverine finds them at startup.
/// </summary>
public sealed class MessagingBuilder
{
    private readonly Dictionary<Type, string> _published = new();

    /// <summary>Publishes <typeparamref name="TEvent"/> to <paramref name="topic"/> through the outbox.</summary>
    public MessagingBuilder Publish<TEvent>(string topic)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        CloudEvent.TypeOf(typeof(TEvent));
        if (!_published.TryAdd(typeof(TEvent), topic))
        {
            throw new InvalidOperationException($"{typeof(TEvent).Name} is already published to '{_published[typeof(TEvent)]}'.");
        }

        return this;
    }

    /// <summary>
    /// Consumes this service's own <paramref name="queue"/>: one queue (and one
    /// dead-letter queue) for every event type in <paramref name="events"/>,
    /// subscribed to each topic for those types only. A service has one queue,
    /// so one slow event type never holds up another service.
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
        if (consumer.Topics.Count == 0)
        {
            throw new InvalidOperationException($"Queue '{queue}' receives no event types.");
        }

        var options = new ConsumerOptions();
        configure?.Invoke(options);
        options.Validate(queue);

        Consumer = new ConsumerRegistration(queue, consumer.Topics, options);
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

    internal IReadOnlyDictionary<Type, string> Published => _published;

    internal IEnumerable<string> PublishedTopics => _published.Values.Distinct();

    internal ConsumerRegistration? Consumer { get; private set; }

    internal EventSubscription? Subscription => Consumer is null
        ? null
        : new EventSubscription(Consumer.Queue, Consumer.Topics
            .GroupBy(e => e.Value)
            .ToDictionary(g => g.Key, g => (IReadOnlyList<string>)g.Select(e => CloudEvent.TypeOf(e.Key)).ToArray()));

    internal EventTypes EventTypes =>
        new(_published.Keys.Concat(Consumer?.Topics.Keys ?? Enumerable.Empty<Type>()));
}

/// <summary>The event types one consumer queue receives and the topic each comes from.</summary>
public sealed class ConsumerBuilder
{
    private readonly Dictionary<Type, string> _topics = new();

    /// <summary>Receives <typeparamref name="TEvent"/>, published to <paramref name="topic"/>.</summary>
    public ConsumerBuilder Receive<TEvent>(string topic)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        CloudEvent.TypeOf(typeof(TEvent));
        if (!_topics.TryAdd(typeof(TEvent), topic))
        {
            throw new InvalidOperationException($"{typeof(TEvent).Name} is already received on this queue.");
        }

        return this;
    }

    internal IReadOnlyDictionary<Type, string> Topics => _topics;
}

internal sealed record ConsumerRegistration(string Queue, IReadOnlyDictionary<Type, string> Topics, ConsumerOptions Options);
