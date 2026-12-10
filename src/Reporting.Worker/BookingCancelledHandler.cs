using Contracts;
using Messaging.CloudEvents;
using Wolverine;

namespace Reporting.Worker;

/// <summary>Stands in for the reporting service: logs each cancellation.</summary>
public sealed class BookingCancelledHandler(ILogger<BookingCancelledHandler> logger)
{
    public void Handle(BookingCancelled message, Envelope envelope)
    {
        logger.LogInformation("Received event (attempt {Attempt}):{NewLine}{Event}",
            envelope.Attempts, Environment.NewLine, CloudEventLog.Indented(envelope));

        logger.LogInformation("Recorded cancellation of booking {Pnr} ({Reason}), event {EventId}",
            message.Pnr, message.Reason, CloudEventLog.EventId(envelope));
    }
}
