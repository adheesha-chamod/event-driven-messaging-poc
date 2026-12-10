using Contracts;
using Messaging.Consumers;

namespace Reporting.Worker;

/// <summary>Stands in for the reporting service: logs each cancellation.</summary>
public sealed class BookingCancelledHandler(ILogger<BookingCancelledHandler> logger) : IEventHandler<BookingCancelled>
{
    public Task HandleAsync(BookingCancelled message, EventContext context, CancellationToken ct)
    {
        logger.LogInformation("Recorded cancellation of booking {Pnr} ({Reason}), event {EventId}",
            message.Pnr, message.Reason, context.EventId);
        return Task.CompletedTask;
    }
}
