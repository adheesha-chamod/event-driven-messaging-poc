namespace Messaging;

/// <summary>
/// Settings shared by every service. Topic and queue names belong to the
/// services that own them; retry settings are per consumer
/// (<see cref="Consumers.ConsumerOptions"/>). On real AWS, Terraform creates
/// the topics, queues and subscriptions with these settings; locally,
/// <see cref="Aws.LocalAwsProvisioner"/> does.
/// </summary>
public static class Topology
{
    /// <summary>Each queue's dead-letter queue is its own name plus "-dlq".</summary>
    public static string DeadLetterQueueFor(string queue) => $"{queue}-dlq";

    /// <summary>How long published events stay in the outbox table.</summary>
    public static readonly TimeSpan OutboxRetention = TimeSpan.FromDays(7);

    /// <summary>
    /// How long a handled event ID is remembered: longer than SQS keeps any
    /// message, including in a dead-letter queue, so no copy can outlive it.
    /// </summary>
    public static readonly TimeSpan ProcessedEventRetention = TimeSpan.FromDays(15);

    /// <summary>
    /// How long queues and dead-letter queues keep a message: the SQS maximum
    /// (the default is 4 days), so a consumer can be down for up to 14 days
    /// without losing events.
    /// </summary>
    public static readonly TimeSpan MessageRetention = TimeSpan.FromDays(14);
}
