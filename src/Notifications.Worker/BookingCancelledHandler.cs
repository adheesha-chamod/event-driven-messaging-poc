using Contracts;
using Messaging.Consumers;

namespace Notifications.Worker;

/// <summary>Stands in for sending the cancellation message. It only logs.</summary>
public sealed class BookingCancelledHandler(ILogger<BookingCancelledHandler> logger) : IEventHandler<BookingCancelled>
{
    public Task HandleAsync(BookingCancelled message, EventContext context, CancellationToken ct)
    {
        logger.LogInformation("Received {EventType} (delivery {Delivery}):{NewLine}{Event}",
            context.EventType, context.Delivery, Environment.NewLine, EventJson.Format(message, context));

        logger.LogInformation("Sending cancellation notice for booking {Pnr} ({Reason}), event {EventId}",
            message.Pnr, message.Reason, context.EventId);
        return Task.CompletedTask;
    }
}
