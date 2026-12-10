using System.ComponentModel.DataAnnotations;
using Booking.Api.Data;
using Contracts;
using Microsoft.AspNetCore.Mvc;

namespace Booking.Api.Controllers;

[ApiController]
[Route("v1/bookings/{pnr}/confirmation")]
public sealed class BookingConfirmationsController(
    IdempotentEvents events,
    TimeProvider clock,
    ILogger<BookingConfirmationsController> logger) : ControllerBase
{
    public sealed record ConfirmBookingRequest(
        Guid BookingId,
        [Range(0.001, 1_000_000)] decimal TotalAmount,
        [Required, StringLength(3, MinimumLength = 3)] string Currency,
        [Range(1, 9)] int PassengerCount);

    /// <summary>
    /// Raises BookingConfirmed. The event is saved to the outbox and published to
    /// SNS in the background, so this returns 202 even while SNS is unreachable.
    /// A retry with the same Idempotency-Key raises nothing new; the same key
    /// with a different request is refused with 422.
    /// </summary>
    [HttpPost]
    [ProducesResponseType<EventAccepted>(StatusCodes.Status202Accepted)]
    [ProducesResponseType(StatusCodes.Status422UnprocessableEntity)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    public Task<IActionResult> Confirm(
        [RegularExpression("^[A-Z0-9]{6}$")] string pnr,
        [FromHeader(Name = EventRequests.IdempotencyHeader), Required, StringLength(IdempotencyKey.MaxLength)] string idempotencyKey,
        ConfirmBookingRequest request,
        CancellationToken ct)
    {
        var bookingConfirmed = new BookingConfirmed(
            request.BookingId,
            pnr,
            request.TotalAmount,
            request.Currency.ToUpperInvariant(),
            request.PassengerCount,
            clock.GetUtcNow());

        return EventRequests.AcceptAsync(this, events, logger, bookingConfirmed,
            IdempotencyKey.For(idempotencyKey, new { pnr, request }), ct);
    }
}
