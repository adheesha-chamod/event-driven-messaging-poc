using Contracts;
using Messaging.Consumers;

namespace Notifications.Worker;

/// <summary>
/// Stands in for the service that sends the customer their itinerary. It only
/// logs; a real sender would call the email or SMS provider here.
/// </summary>
public sealed class BookingConfirmedHandler(ILogger<BookingConfirmedHandler> logger) : IEventHandler<BookingConfirmed>
{
    public Task HandleAsync(BookingConfirmed message, EventContext context, CancellationToken ct)
    {
        logger.LogInformation("Received {EventType} (delivery {Delivery}):{NewLine}{Event}",
            context.EventType, context.Delivery, Environment.NewLine, EventJson.Format(message, context));

        logger.LogInformation(
            "Sending itinerary for booking {Pnr} ({PassengerCount} passengers), event {EventId}",
            message.Pnr, message.PassengerCount, context.EventId);
        return Task.CompletedTask;
    }
}
