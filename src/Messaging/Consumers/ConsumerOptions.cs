namespace Messaging.Consumers;

/// <summary>
/// Delivery and retry settings of one consumer's queue. The defaults suit
/// quick work such as sending a message or recording a sale: retries after 4,
/// 8, 16 and 32 seconds, then the dead-letter queue. Slower dependencies (for
/// example a payment gateway's status check) can wait minutes between tries.
/// </summary>
public sealed class ConsumerOptions
{
    /// <summary>The longest wait SQS allows for a message (12 hours).</summary>
    private static readonly TimeSpan MaxVisibility = TimeSpan.FromHours(12);

    /// <summary>
    /// Deliveries before SQS moves a message to the dead-letter queue (the
    /// queue's redrive policy). Between 1 and 1000.
    /// </summary>
    public int MaxReceiveCount { get; set; } = 5;

    /// <summary>Wait after the first failure; it doubles after each further failure.</summary>
    public TimeSpan FirstRetryDelay { get; set; } = TimeSpan.FromSeconds(4);

    /// <summary>
    /// How long a received message stays hidden while it is handled. If the
    /// consumer stops mid-way, the message is delivered again after this long.
    /// </summary>
    public TimeSpan VisibilityTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Longest a handler may run before the attempt counts as failed.</summary>
    public TimeSpan HandlerTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// The wait before redelivery after the given failed delivery: with the
    /// defaults 4 s after the first, then 8, 16, 32. After the last delivery
    /// there is no wait, so SQS moves the message to the dead-letter queue.
    /// </summary>
    public TimeSpan RetryDelayAfter(int failedDelivery) =>
        failedDelivery >= MaxReceiveCount
            ? TimeSpan.Zero
            : FirstRetryDelay * Math.Pow(2, failedDelivery - 1);

    /// <summary>Total wait between the first delivery and the dead-letter queue.</summary>
    public TimeSpan TotalRetryDelay =>
        TimeSpan.FromTicks(Enumerable.Range(1, MaxReceiveCount).Sum(d => RetryDelayAfter(d).Ticks));

    /// <summary>Rejects settings SQS cannot apply, at startup rather than on the first failure.</summary>
    internal void Validate(string queue)
    {
        string? problem = null;
        if (MaxReceiveCount is < 1 or > 1000)
        {
            problem = $"MaxReceiveCount must be between 1 and 1000, not {MaxReceiveCount}.";
        }
        else if (!IsWholeSeconds(FirstRetryDelay) || FirstRetryDelay < TimeSpan.Zero)
        {
            problem = $"FirstRetryDelay must be a whole number of seconds, zero or more, not {FirstRetryDelay}.";
        }
        else if (!IsWholeSeconds(VisibilityTimeout) || VisibilityTimeout < TimeSpan.FromSeconds(1) || VisibilityTimeout > MaxVisibility)
        {
            problem = $"VisibilityTimeout must be whole seconds from 1 second to 12 hours, not {VisibilityTimeout}.";
        }
        else if (HandlerTimeout <= TimeSpan.Zero || HandlerTimeout >= VisibilityTimeout)
        {
            problem = $"HandlerTimeout ({HandlerTimeout}) must be positive and shorter than VisibilityTimeout ({VisibilityTimeout}), "
                      + "or a slow handler's message is delivered twice.";
        }
        else if (MaxReceiveCount > 1 && RetryDelayAfter(MaxReceiveCount - 1) > MaxVisibility)
        {
            problem = $"The longest retry wait ({RetryDelayAfter(MaxReceiveCount - 1)}) exceeds the SQS limit of 12 hours.";
        }

        if (problem is not null)
        {
            throw new InvalidOperationException($"Consumer options for queue '{queue}' are invalid: {problem}");
        }
    }

    private static bool IsWholeSeconds(TimeSpan value) => value.Ticks % TimeSpan.TicksPerSecond == 0;
}
