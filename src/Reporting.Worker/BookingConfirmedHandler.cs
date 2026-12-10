using Contracts;
using Messaging.Consumers;
using Microsoft.Extensions.Options;

namespace Reporting.Worker;

/// <summary>
/// Stands in for the reporting service: logs each confirmed sale. Reporting
/// records every event whatever order it arrives in, so it does not skip older
/// booking versions.
/// </summary>
public sealed class BookingConfirmedHandler(
    IOptionsMonitor<FailureDemoOptions> failureDemo,
    ILogger<BookingConfirmedHandler> logger) : IEventHandler<BookingConfirmed>
{
    public Task HandleAsync(BookingConfirmed message, EventContext context, CancellationToken ct)
    {
        logger.LogInformation("Received {EventType} (delivery {Delivery}):{NewLine}{Event}",
            context.EventType, context.Delivery, Environment.NewLine, EventJson.Format(message, context));

        var failPrefix = failureDemo.CurrentValue.FailPnrPrefix;
        if (!string.IsNullOrEmpty(failPrefix) && message.Pnr.StartsWith(failPrefix, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"Simulated failure for {message.Pnr} (FailureDemo:FailPnrPrefix).");
        }

        logger.LogInformation(
            "Recorded sale for booking {Pnr} (version {Version}): {Amount} {Currency}, event {EventId}",
            message.Pnr, message.BookingVersion, message.TotalAmount, message.Currency, context.EventId);
        return Task.CompletedTask;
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
