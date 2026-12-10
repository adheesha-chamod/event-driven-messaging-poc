namespace Contracts;

/// <summary>
/// SNS topic names, owned by the publishing service. Consumers subscribe their
/// own queues to these topics.
/// </summary>
public static class Topics
{
    /// <summary>Booking lifecycle events, published by the booking service.</summary>
    public const string BookingEvents = "booking-events";

    /// <summary>Payment events, published by the booking service.</summary>
    public const string PaymentEvents = "payment-events";
}
