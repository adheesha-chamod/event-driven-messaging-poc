using System.ComponentModel.DataAnnotations;
using Booking.Api.Data;
using Contracts;
using Microsoft.AspNetCore.Mvc;

namespace Booking.Api.Controllers;

[ApiController]
[Route("v1/bookings/{pnr}/cancellation")]
public sealed class BookingCancellationsController(
    IdempotentEvents events,
    TimeProvider clock,
    ILogger<BookingCancellationsController> logger) : ControllerBase
{
    public sealed record CancelBookingRequest(
        Guid BookingId,
        [Required, StringLength(100, MinimumLength = 1)] string Reason);

    /// <summary>
    /// Raises BookingCancelled through the outbox. A retry with the same
    /// Idempotency-Key raises nothing new; a different request with it gets 422.
    /// </summary>
    [HttpPost]
    [ProducesResponseType<EventAccepted>(StatusCodes.Status202Accepted)]
    [ProducesResponseType(StatusCodes.Status422UnprocessableEntity)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    public Task<IActionResult> Cancel(
        [RegularExpression("^[A-Z0-9]{6}$")] string pnr,
        [FromHeader(Name = EventRequests.IdempotencyHeader), Required, StringLength(IdempotencyKey.MaxLength)] string idempotencyKey,
        CancelBookingRequest request,
        CancellationToken ct)
    {
        var bookingCancelled = new BookingCancelled(request.BookingId, pnr, request.Reason, clock.GetUtcNow());

        return EventRequests.AcceptAsync(this, events, logger, bookingCancelled,
            IdempotencyKey.For(idempotencyKey, new { pnr, request }), ct);
    }
}
