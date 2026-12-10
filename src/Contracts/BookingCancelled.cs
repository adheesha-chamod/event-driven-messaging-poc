using Wolverine.Attributes;

namespace Contracts;

/// <summary>
/// Published when a booking is cancelled. Carries IDs and key facts only;
/// refund amounts and rules stay with the booking service.
/// </summary>
[MessageIdentity("booking.cancelled.v1")]
public sealed record BookingCancelled(
    Guid BookingId,
    string Pnr,
    string Reason,
    DateTimeOffset CancelledAt);
