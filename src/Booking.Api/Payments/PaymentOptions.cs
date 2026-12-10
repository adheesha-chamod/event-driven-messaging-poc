namespace Booking.Api.Payments;

public sealed class PaymentOptions
{
    public const string SectionName = "Payments";

    /// <summary>How long after a card payment starts its status is checked with the gateway.</summary>
    public TimeSpan StatusCheckDelay { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Development only: payment references starting with this prefix get the
    /// answer "status unknown" from the simulated gateway, to show the growing
    /// retry waits and the dead-letter queue. Read on every check.
    /// </summary>
    public string? UnknownStatusRefPrefix { get; set; }
}
