using Contracts;
using Messaging.Consumers;

namespace Notifications.Worker;

/// <summary>
/// Stands in for sending the cancellation message. It only logs. Like the
/// itinerary, it is skipped for an event older than one already handled.
/// </summary>
public sealed class BookingCancelledHandler(EntityVersions versions, ILogger<BookingCancelledHandler> logger)
    : IEventHandler<BookingCancelled>
{
    public async Task HandleAsync(BookingCancelled message, EventContext context, CancellationToken ct)
    {
        logger.LogInformation("Received {EventType} (delivery {Delivery}):{NewLine}{Event}",
            context.EventType, context.Delivery, Environment.NewLine, EventJson.Format(message, context));

        if (!await versions.RecordIfLatestAsync(BookingKey.For(message.Pnr), message.BookingVersion, ct))
        {
            logger.LogInformation(
                "Skipped cancellation notice for booking {Pnr}: version {Version} is older than one already handled, event {EventId}",
                message.Pnr, message.BookingVersion, context.EventId);
            return;
        }

        logger.LogInformation("Sending cancellation notice for booking {Pnr} ({Reason}, version {Version}), event {EventId}",
            message.Pnr, message.Reason, message.BookingVersion, context.EventId);
    }
}
