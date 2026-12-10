namespace Contracts;

/// <summary>
/// Published once a booking is paid and confirmed. Carries IDs and key facts
/// only, never card data; consumers fetch anything else from the booking service.
/// </summary>
/// <remarks>
/// <para>
/// Every constructor parameter is required on the wire: an event missing one is
/// rejected. Add new fields as optional parameters with a default, so events
/// from older producers stay valid and older consumers ignore the new field.
/// </para>
/// <para>
/// <c>BookingVersion</c> is the booking's version in the booking service, raised
/// by every change. SNS and SQS do not keep order, so a consumer that acts on
/// the latest state only skips an event older than one it already handled.
/// </para>
/// </remarks>
[EventType("booking.confirmed.v1")]
public sealed record BookingConfirmed(
    Guid BookingId,
    string Pnr,
    long BookingVersion,
    decimal TotalAmount,
    string Currency,
    int PassengerCount,
    DateTimeOffset ConfirmedAt);
