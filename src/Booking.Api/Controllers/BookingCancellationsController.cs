using System.ComponentModel.DataAnnotations;
using Contracts;
using Messaging.Outbox;
using Microsoft.AspNetCore.Mvc;
using MySqlConnector;

namespace Booking.Api.Controllers;

[ApiController]
[Route("v1/bookings/{pnr}/cancellation")]
public sealed class BookingCancellationsController(EventOutbox outbox, TimeProvider clock, ILogger<BookingCancellationsController> logger)
    : ControllerBase
{
    public sealed record CancelBookingRequest(
        Guid BookingId,
        [Required, StringLength(100, MinimumLength = 1)] string Reason);

    /// <summary>
    /// Raises BookingCancelled through the outbox. Calling again for the same PNR
    /// raises nothing new (same event ID).
    /// </summary>
    [HttpPost]
    [ProducesResponseType<EventAccepted>(StatusCodes.Status202Accepted)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    public async Task<IActionResult> Cancel(
        [RegularExpression("^[A-Z0-9]{6}$")] string pnr,
        CancelBookingRequest request,
        CancellationToken ct)
    {
        var bookingCancelled = new BookingCancelled(request.BookingId, pnr, request.Reason, clock.GetUtcNow());

        try
        {
            var (cloudEvent, isNew) = await outbox.RaiseAsync(bookingCancelled, key: pnr, ct);
            return Accepted(new EventAccepted(cloudEvent.Id, cloudEvent.Type, isNew, DueAt: null));
        }
        catch (MySqlException e)
        {
            logger.LogError(e, "Could not save BookingCancelled for {Pnr}", pnr);
            return Problem("The event could not be saved; retry the request.",
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }
    }
}
