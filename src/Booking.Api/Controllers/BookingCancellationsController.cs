using System.ComponentModel.DataAnnotations;
using Contracts;
using Messaging.Outbox;
using Microsoft.AspNetCore.Mvc;
using System.Data.Common;

namespace Booking.Api.Controllers;

[ApiController]
[Route("v1/bookings/{pnr}/cancellation")]
public sealed class BookingCancellationsController(EventOutbox outbox, TimeProvider clock, ILogger<BookingCancellationsController> logger)
    : ControllerBase
{
    public sealed record CancelBookingRequest(
        Guid BookingId,
        [Range(1, long.MaxValue)] long BookingVersion,
        [Required, StringLength(100, MinimumLength = 1)] string Reason);

    /// <summary>
    /// Raises BookingCancelled through the outbox. A retry with the same
    /// Idempotency-Key raises nothing new; a different request with it gets 422.
    /// </summary>
    [HttpPost]
    [ProducesResponseType<EventAccepted>(StatusCodes.Status202Accepted)]
    [ProducesResponseType(StatusCodes.Status422UnprocessableEntity)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    public async Task<IActionResult> Cancel(
        [RegularExpression("^[A-Z0-9]{6}$")] string pnr,
        [FromHeader(Name = Idempotency.Header), Required, StringLength(IdempotencyKey.MaxLength)] string idempotencyKey,
        CancelBookingRequest request,
        CancellationToken ct)
    {
        var bookingCancelled = new BookingCancelled(
            request.BookingId, pnr, request.BookingVersion, request.Reason, clock.GetUtcNow());

        try
        {
            var (cloudEvent, isNew) = await outbox.RaiseAsync(bookingCancelled, ct,
                idempotencyKey: IdempotencyKey.For(idempotencyKey, new { pnr, request }));
            return Accepted(new EventAccepted(cloudEvent.Id, cloudEvent.Type, isNew, DueAt: null));
        }
        catch (IdempotencyKeyReusedException e)
        {
            return Idempotency.KeyReused(this, e);
        }
        catch (DbException e)
        {
            logger.LogError(e, "Could not save BookingCancelled for {Pnr}", pnr);
            return Problem("The event could not be saved; retry the request.",
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }
    }
}
