using System.ComponentModel.DataAnnotations;
using Contracts;
using Messaging.Outbox;
using Microsoft.AspNetCore.Mvc;
using System.Data.Common;

namespace Booking.Api.Controllers;

[ApiController]
[Route("v1/bookings/{pnr}/confirmation")]
public sealed class BookingConfirmationsController(EventOutbox outbox, TimeProvider clock, ILogger<BookingConfirmationsController> logger)
    : ControllerBase
{
    public sealed record ConfirmBookingRequest(
        Guid BookingId,
        [Range(1, long.MaxValue)] long BookingVersion,
        [Range(0.001, 1_000_000)] decimal TotalAmount,
        [Required, StringLength(3, MinimumLength = 3)] string Currency,
        [Range(1, 9)] int PassengerCount);

    public sealed record ConfirmBookingResponse(string EventId, string EventType, bool IsNew);

    /// <summary>
    /// Raises BookingConfirmed. The event is saved to the outbox and published to
    /// SNS in the background, so this returns 202 even while SNS is unreachable.
    /// A retry with the same Idempotency-Key raises nothing new (same event ID);
    /// the same key with a different request is refused with 422.
    /// </summary>
    [HttpPost]
    [ProducesResponseType<ConfirmBookingResponse>(StatusCodes.Status202Accepted)]
    [ProducesResponseType(StatusCodes.Status422UnprocessableEntity)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    public async Task<IActionResult> Confirm(
        [RegularExpression("^[A-Z0-9]{6}$")] string pnr,
        [FromHeader(Name = Idempotency.Header), Required, StringLength(IdempotencyKey.MaxLength)] string idempotencyKey,
        ConfirmBookingRequest request,
        CancellationToken ct)
    {
        var bookingConfirmed = new BookingConfirmed(
            request.BookingId,
            pnr,
            request.BookingVersion,
            request.TotalAmount,
            request.Currency.ToUpperInvariant(),
            request.PassengerCount,
            clock.GetUtcNow());

        try
        {
            var (cloudEvent, isNew) = await outbox.RaiseAsync(bookingConfirmed, ct,
                idempotencyKey: IdempotencyKey.For(idempotencyKey, new { pnr, request }));
            return Accepted(new ConfirmBookingResponse(cloudEvent.Id, cloudEvent.Type, isNew));
        }
        catch (IdempotencyKeyReusedException e)
        {
            return Idempotency.KeyReused(this, e);
        }
        catch (DbException e)
        {
            // Only the outbox database being down fails the call: nothing was
            // saved, so the caller must retry.
            logger.LogError(e, "Could not save BookingConfirmed for {Pnr}", pnr);
            return Problem("The event could not be saved; retry the request.",
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }
    }
}
