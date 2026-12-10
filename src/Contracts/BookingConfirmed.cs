using Wolverine.Attributes;

namespace Contracts;

/// <summary>
/// Published once a booking is paid and confirmed. Carries IDs and key facts
/// only, never card data; consumers fetch anything else from the booking service.
/// </summary>
/// <remarks>
/// Every constructor parameter is required on the wire: an event missing one is
/// rejected. Add new fields as optional parameters with a default, so events
/// from older producers stay valid and older consumers ignore the new field.
/// </remarks>
[MessageIdentity("booking.confirmed.v1")]
public sealed record BookingConfirmed(
    Guid BookingId,
    string Pnr,
    decimal TotalAmount,
    string Currency,
    int PassengerCount,
    DateTimeOffset ConfirmedAt);
