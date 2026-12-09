namespace Messaging;

/// <summary>
/// Names of the SNS topics and SQS queues, and the delivery settings. On real
/// AWS, Terraform creates the topics, queues and subscriptions with these names
/// and settings; locally, <see cref="LocalAwsProvisioner"/> does.
/// </summary>
public static class Topology
{
    public const string BookingEventsTopic = "booking-events";

    public const string NotificationsQueue = "notifications-booking-events";
    public const string ReportingQueue = "reporting-booking-events";

    /// <summary>Each queue's dead-letter queue is its own name plus "-dlq".</summary>
    public static string DeadLetterQueueFor(string queue) => $"{queue}-dlq";

    /// <summary>
    /// Deliveries before SQS moves a message to the dead-letter queue. With
    /// <see cref="FirstRetryDelay"/> doubling after each failure, the retries wait
    /// 4 + 8 + 16 + 32 = 60 seconds in total.
    /// </summary>
    public const int MaxReceiveCount = 5;

    public static readonly TimeSpan FirstRetryDelay = TimeSpan.FromSeconds(4);

    /// <summary>
    /// How long a received message stays hidden while it is handled. If the
    /// consumer stops mid-way, the message is delivered again after this long.
    /// </summary>
    public static readonly TimeSpan VisibilityTimeout = TimeSpan.FromSeconds(30);

    /// <summary>Longest a handler may run before the attempt counts as failed.</summary>
    public static readonly TimeSpan HandlerTimeout = TimeSpan.FromSeconds(10);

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

    /// <summary>
    /// The wait before redelivery after the given failed delivery: 4 s after the
    /// first, then 8, 16, 32. After the last delivery there is no wait, so SQS
    /// moves the message to the dead-letter queue straight away.
    /// </summary>
    public static TimeSpan RetryDelayAfter(int failedDelivery) =>
        failedDelivery >= MaxReceiveCount
            ? TimeSpan.Zero
            : FirstRetryDelay * Math.Pow(2, failedDelivery - 1);
}
