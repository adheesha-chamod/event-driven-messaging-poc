using Wolverine.Attributes;

namespace Contracts;

/// <summary>
/// Raised with a delay when a card payment starts: when it arrives, the booking
/// service asks the payment gateway for the payment's real status. A safety net
/// for gateway notifications that never arrive.
/// </summary>
[MessageIdentity("payment.status-check-due.v1")]
public sealed record PaymentStatusCheckDue(
    string PaymentRef,
    string Pnr,
    DateTimeOffset PaymentStartedAt);
