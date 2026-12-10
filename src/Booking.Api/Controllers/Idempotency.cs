using Messaging.Outbox;
using Microsoft.AspNetCore.Mvc;

namespace Booking.Api.Controllers;

/// <summary>
/// The Idempotency-Key request header (IETF draft "The Idempotency-Key HTTP
/// Header Field"): every POST that raises an event requires one, so a retried
/// request raises nothing twice.
/// </summary>
internal static class Idempotency
{
    public const string Header = "Idempotency-Key";

    /// <summary>422: the key was already used for a different request.</summary>
    public static IActionResult KeyReused(ControllerBase controller, IdempotencyKeyReusedException e) =>
        controller.Problem(
            $"The {Header} was already used for a different request; send a new key for a new request.",
            statusCode: StatusCodes.Status422UnprocessableEntity,
            title: "Idempotency key reused");
}
