using Contracts;
using Messaging;
using Wolverine;

namespace Notifications.Worker;

/// <summary>Stands in for sending the cancellation message. It only logs.</summary>
public sealed class BookingCancelledHandler(ILogger<BookingCancelledHandler> logger)
{
    public void Handle(BookingCancelled message, Envelope envelope)
    {
        logger.LogInformation("Received event (attempt {Attempt}):{NewLine}{Event}",
            envelope.Attempts, Environment.NewLine, EventLog.Indented(envelope));

        logger.LogInformation("Sending cancellation notice for booking {Pnr} ({Reason}), event {EventId}",
            message.Pnr, message.Reason, envelope.Id);
    }
}
