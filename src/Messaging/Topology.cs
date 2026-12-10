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

    /// <summary>
    /// PostgreSQL schema of Wolverine's outbox, inbox and scheduled messages,
    /// in each service's own database.
    /// </summary>
    public const string WolverineSchema = "wolverine";

    /// <summary>
    /// How long a handled event ID stays in the inbox, so a duplicate is
    /// dropped: longer than SQS keeps any message, including in a dead-letter
    /// queue, so no copy can outlive it.
    /// </summary>
    public static readonly TimeSpan ProcessedEventRetention = TimeSpan.FromDays(15);

    /// <summary>
    /// How long queues and dead-letter queues keep a message: the SQS maximum
    /// (the default is 4 days), so a consumer can be down for up to 14 days
    /// without losing events.
    /// </summary>
    public static readonly TimeSpan MessageRetention = TimeSpan.FromDays(14);

    /// <summary>
    /// Receives after which SQS itself moves a message to the dead-letter
    /// queue. Wolverine retries failed events from its own inbox and
    /// dead-letters them itself; this is only a safety net for a message the
    /// consumer receives but never manages to take in.
    /// </summary>
    public const int MaxReceiveCount = 10;
}
