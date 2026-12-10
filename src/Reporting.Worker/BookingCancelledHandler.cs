using Contracts;
using Messaging.Consumers;

namespace Reporting.Worker;

/// <summary>Stands in for the reporting service: logs each cancellation.</summary>
public sealed class BookingCancelledHandler(ILogger<BookingCancelledHandler> logger) : IEventHandler<BookingCancelled>
{
    public Task HandleAsync(BookingCancelled message, EventContext context, CancellationToken ct)
    {
        logger.LogInformation("Received {EventType} (delivery {Delivery}):{NewLine}{Event}",
            context.EventType, context.Delivery, Environment.NewLine, EventJson.Format(message, context));

        logger.LogInformation("Recorded cancellation of booking {Pnr} (version {Version}, {Reason}), event {EventId}",
            message.Pnr, message.BookingVersion, message.Reason, context.EventId);
        return Task.CompletedTask;
    }
}
