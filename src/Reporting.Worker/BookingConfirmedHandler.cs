using Contracts;
using Messaging.CloudEvents;
using Microsoft.Extensions.Options;
using Wolverine;

namespace Reporting.Worker;

/// <summary>Stands in for the reporting service: logs each confirmed sale.</summary>
public sealed class BookingConfirmedHandler(
    IOptionsMonitor<FailureDemoOptions> failureDemo,
    ILogger<BookingConfirmedHandler> logger)
{
    public void Handle(BookingConfirmed message, Envelope envelope)
    {
        logger.LogInformation("Received event (attempt {Attempt}):{NewLine}{Event}",
            envelope.Attempts, Environment.NewLine, CloudEventLog.Indented(envelope));

        var failPrefix = failureDemo.CurrentValue.FailPnrPrefix;
        if (!string.IsNullOrEmpty(failPrefix) && message.Pnr.StartsWith(failPrefix, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"Simulated failure for {message.Pnr} (FailureDemo:FailPnrPrefix).");
        }

        logger.LogInformation(
            "Recorded sale for booking {Pnr}: {Amount} {Currency}, event {EventId}",
            message.Pnr, message.TotalAmount, message.Currency, CloudEventLog.EventId(envelope));
    }
}

/// <summary>
/// Development only: makes the handler fail for PNRs starting with a prefix, to
/// show retries, the dead-letter queue and replay. Read on every event, so it
/// can be changed in appsettings.Development.json while the worker runs.
/// </summary>
public sealed class FailureDemoOptions
{
    public string? FailPnrPrefix { get; set; }
}
