using Contracts;
using Messaging.Consumers;

namespace Notifications.Worker;

/// <summary>
/// Stands in for the service that sends the customer their itinerary. It only
/// logs; a real sender would call the email or SMS provider here. Messages
/// reflect the booking's latest state, so an event older than one already
/// handled (for example a confirmation arriving after the cancellation) is
/// skipped.
/// </summary>
public sealed class BookingConfirmedHandler(EntityVersions versions, ILogger<BookingConfirmedHandler> logger)
    : IEventHandler<BookingConfirmed>
{
    public async Task HandleAsync(BookingConfirmed message, EventContext context, CancellationToken ct)
    {
        logger.LogInformation("Received {EventType} (delivery {Delivery}):{NewLine}{Event}",
            context.EventType, context.Delivery, Environment.NewLine, EventJson.Format(message, context));

        if (!await versions.RecordIfLatestAsync(BookingKey.For(message.Pnr), message.BookingVersion, ct))
        {
            logger.LogInformation(
                "Skipped itinerary for booking {Pnr}: version {Version} is older than one already handled, event {EventId}",
                message.Pnr, message.BookingVersion, context.EventId);
            return;
        }

        logger.LogInformation(
            "Sending itinerary for booking {Pnr} ({PassengerCount} passengers, version {Version}), event {EventId}",
            message.Pnr, message.PassengerCount, message.BookingVersion, context.EventId);
    }
}

/// <summary>The <see cref="EntityVersions"/> key of a booking.</summary>
internal static class BookingKey
{
    public static string For(string pnr) => $"booking:{pnr}";
}
