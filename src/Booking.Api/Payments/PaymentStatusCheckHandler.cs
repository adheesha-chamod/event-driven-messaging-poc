using Contracts;
using Messaging.CloudEvents;
using Microsoft.Extensions.Options;
using Wolverine;

namespace Booking.Api.Payments;

/// <summary>
/// Stands in for the payment status check: a real one asks the gateway for the
/// payment's status and publishes the result. If the gateway cannot tell yet,
/// the handler fails, so the check is retried with growing waits and, if the
/// status stays unknown, ends in the dead-letter queue for operations.
/// </summary>
public sealed class PaymentStatusCheckHandler(
    IOptionsMonitor<PaymentOptions> payments,
    ILogger<PaymentStatusCheckHandler> logger)
{
    public void Handle(PaymentStatusCheckDue message, Envelope envelope)
    {
        var unknownPrefix = payments.CurrentValue.UnknownStatusRefPrefix;
        if (!string.IsNullOrEmpty(unknownPrefix) && message.PaymentRef.StartsWith(unknownPrefix, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"The gateway does not know the status of payment {message.PaymentRef} yet (Payments:UnknownStatusRefPrefix).");
        }

        logger.LogInformation(
            "Checked status of payment {PaymentRef} for booking {Pnr} (started {StartedAt}, attempt {Attempt}), event {EventId}",
            message.PaymentRef, message.Pnr, message.PaymentStartedAt, envelope.Attempts, CloudEventLog.EventId(envelope));
    }
}
