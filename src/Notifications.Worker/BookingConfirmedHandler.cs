using Contracts;
using Messaging.CloudEvents;
using Wolverine;

namespace Notifications.Worker;

/// <summary>Stands in for the service that sends the customer their itinerary. It only logs; a real sender would call the email or SMS provider here.</summary>
public sealed class BookingConfirmedHandler(ILogger<BookingConfirmedHandler> logger)
{
    public void Handle(BookingConfirmed message, Envelope envelope)
    {
        logger.LogInformation("Received event (attempt {Attempt}):{NewLine}{Event}",
            envelope.Attempts, Environment.NewLine, CloudEventLog.Indented(envelope));

        logger.LogInformation(
            "Sending itinerary for booking {Pnr} ({PassengerCount} passengers), event {EventId}",
            message.Pnr, message.PassengerCount, CloudEventLog.EventId(envelope));
    }
}
