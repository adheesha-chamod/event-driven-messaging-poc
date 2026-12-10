namespace Contracts;

/// <summary>
/// Published when a booking is cancelled. Carries IDs and key facts only;
/// refund amounts and rules stay with the booking service. See
/// <see cref="BookingConfirmed"/> for <c>BookingVersion</c>.
/// </summary>
[EventType("booking.cancelled.v1")]
public sealed record BookingCancelled(
    Guid BookingId,
    string Pnr,
    long BookingVersion,
    string Reason,
    DateTimeOffset CancelledAt);
