using System.ComponentModel.DataAnnotations;
using Booking.Api.Data;
using Booking.Api.Payments;
using Contracts;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;

namespace Booking.Api.Controllers;

[ApiController]
[Route("v1/payments/{paymentRef}/status-check")]
public sealed class PaymentStatusChecksController(
    IdempotentEvents events,
    IOptionsMonitor<PaymentOptions> payments,
    TimeProvider clock,
    ILogger<PaymentStatusChecksController> logger) : ControllerBase
{
    public sealed record ScheduleCheckRequest([RegularExpression("^[A-Z0-9]{6}$")] string Pnr);

    /// <summary>
    /// Schedules the status check for a card payment that has just started: a
    /// PaymentStatusCheckDue event published after Payments:StatusCheckDelay.
    /// Wolverine keeps the wait in its database, so a restart does not lose it.
    /// A retry with the same Idempotency-Key schedules nothing new; a different
    /// request with it gets 422.
    /// </summary>
    [HttpPost]
    [ProducesResponseType<EventAccepted>(StatusCodes.Status202Accepted)]
    [ProducesResponseType(StatusCodes.Status422UnprocessableEntity)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    public Task<IActionResult> Schedule(
        [RegularExpression("^[A-Z0-9-]{4,40}$")] string paymentRef,
        [FromHeader(Name = EventRequests.IdempotencyHeader), Required, StringLength(IdempotencyKey.MaxLength)] string idempotencyKey,
        ScheduleCheckRequest request,
        CancellationToken ct)
    {
        var check = new PaymentStatusCheckDue(paymentRef, request.Pnr, clock.GetUtcNow());

        return EventRequests.AcceptAsync(this, events, logger, check,
            IdempotencyKey.For(idempotencyKey, new { paymentRef, request }), ct,
            delay: payments.CurrentValue.StatusCheckDelay);
    }
}
