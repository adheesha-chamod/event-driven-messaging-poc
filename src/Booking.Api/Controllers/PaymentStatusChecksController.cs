using System.ComponentModel.DataAnnotations;
using Booking.Api.Payments;
using Contracts;
using Messaging.Outbox;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;
using System.Data.Common;

namespace Booking.Api.Controllers;

[ApiController]
[Route("v1/payments/{paymentRef}/status-check")]
public sealed class PaymentStatusChecksController(
    EventOutbox outbox,
    IOptionsMonitor<PaymentOptions> payments,
    TimeProvider clock,
    ILogger<PaymentStatusChecksController> logger) : ControllerBase
{
    public sealed record ScheduleCheckRequest([RegularExpression("^[A-Z0-9]{6}$")] string Pnr);

    /// <summary>
    /// Schedules the status check for a card payment that has just started: a
    /// PaymentStatusCheckDue event published after Payments:StatusCheckDelay.
    /// The wait is kept in the outbox table, so a restart does not lose it.
    /// A retry with the same Idempotency-Key schedules nothing new; a different
    /// request with it gets 422.
    /// </summary>
    [HttpPost]
    [ProducesResponseType<EventAccepted>(StatusCodes.Status202Accepted)]
    [ProducesResponseType(StatusCodes.Status422UnprocessableEntity)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    public async Task<IActionResult> Schedule(
        [RegularExpression("^[A-Z0-9-]{4,40}$")] string paymentRef,
        [FromHeader(Name = Idempotency.Header), Required, StringLength(IdempotencyKey.MaxLength)] string idempotencyKey,
        ScheduleCheckRequest request,
        CancellationToken ct)
    {
        var now = clock.GetUtcNow();
        var delay = payments.CurrentValue.StatusCheckDelay;
        var check = new PaymentStatusCheckDue(paymentRef, request.Pnr, now);

        try
        {
            var (cloudEvent, isNew) = await outbox.RaiseAsync(check, ct, delay: delay,
                idempotencyKey: IdempotencyKey.For(idempotencyKey, new { paymentRef, request }));
            return Accepted(new EventAccepted(cloudEvent.Id, cloudEvent.Type, isNew, isNew ? now + delay : null));
        }
        catch (IdempotencyKeyReusedException e)
        {
            return Idempotency.KeyReused(this, e);
        }
        catch (DbException e)
        {
            logger.LogError(e, "Could not schedule the status check for payment {PaymentRef}", paymentRef);
            return Problem("The check could not be saved; retry the request.",
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }
    }
}

/// <summary>The saved event; <paramref name="DueAt"/> is set for a newly scheduled, delayed event.</summary>
public sealed record EventAccepted(string EventId, string EventType, bool IsNew, DateTimeOffset? DueAt);
