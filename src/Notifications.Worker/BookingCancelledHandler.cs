using Contracts;
using Messaging.CloudEvents;
using Wolverine;

namespace Notifications.Worker;

/// <summary>Stands in for sending the cancellation message. It only logs.</summary>
public sealed class BookingCancelledHandler(ILogger<BookingCancelledHandler> logger)
{
    public void Handle(BookingCancelled message, Envelope envelope)
    {
        logger.LogInformation("Received event (attempt {Attempt}):{NewLine}{Event}",
            envelope.Attempts, Environment.NewLine, CloudEventLog.Indented(envelope));

        logger.LogInformation("Sending cancellation notice for booking {Pnr} ({Reason}), event {EventId}",
            message.Pnr, message.Reason, CloudEventLog.EventId(envelope));
    }
}
