namespace Messaging.Consumers;

/// <summary>
/// Retry settings of a service's consumer. The defaults suit quick work such as
/// sending a message or recording a sale: retries after 4, 8, 16 and 32
/// seconds, then the dead-letter queue. Slower dependencies (for example a
/// payment gateway's status check) can wait minutes between tries.
/// </summary>
public sealed class ConsumerOptions
{
    /// <summary>Tries in all, the first included, before the dead-letter queue. 1 to 20.</summary>
    public int MaxAttempts { get; set; } = 5;

    /// <summary>Wait after the first failure; it doubles after each further failure.</summary>
    public TimeSpan FirstRetryDelay { get; set; } = TimeSpan.FromSeconds(4);

    /// <summary>Longest a handler may run before the attempt counts as failed.</summary>
    public TimeSpan HandlerTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>The wait before each retry: with the defaults 4, 8, 16 and 32 seconds.</summary>
    public TimeSpan[] RetryDelays =>
        Enumerable.Range(0, MaxAttempts - 1).Select(i => FirstRetryDelay * Math.Pow(2, i)).ToArray();

    /// <summary>Rejects unusable settings at startup rather than on the first failure.</summary>
    internal void Validate(string queue)
    {
        string? problem = null;
        if (MaxAttempts is < 1 or > 20)
        {
            problem = $"MaxAttempts must be between 1 and 20, not {MaxAttempts}.";
        }
        else if (FirstRetryDelay < TimeSpan.Zero)
        {
            problem = $"FirstRetryDelay must be zero or more, not {FirstRetryDelay}.";
        }
        else if (HandlerTimeout <= TimeSpan.Zero)
        {
            problem = $"HandlerTimeout must be positive, not {HandlerTimeout}.";
        }

        if (problem is not null)
        {
            throw new InvalidOperationException($"Consumer options for queue '{queue}' are invalid: {problem}");
        }
    }
}
