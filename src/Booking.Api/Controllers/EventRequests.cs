using System.Data.Common;
using Booking.Api.Data;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;

namespace Booking.Api.Controllers;

/// <summary>
/// The Idempotency-Key request header (IETF draft "The Idempotency-Key HTTP
/// Header Field"): every POST that raises an event requires one, so a retried
/// request raises nothing twice.
/// </summary>
internal static class EventRequests
{
    public const string IdempotencyHeader = "Idempotency-Key";

    /// <summary>
    /// Raises the event and answers: 202 once it is saved (published in the
    /// background, so SNS being down does not fail the call), 422 if the key
    /// was used for a different request, 503 if the database is unreachable
    /// (nothing was saved; the caller retries).
    /// </summary>
    public static async Task<IActionResult> AcceptAsync<TEvent>(
        ControllerBase controller,
        IdempotentEvents events,
        ILogger logger,
        TEvent @event,
        IdempotencyKey key,
        CancellationToken ct,
        TimeSpan? delay = null)
        where TEvent : notnull
    {
        try
        {
            var isNew = await events.RaiseAsync(@event, key, ct, delay);
            var dueAt = isNew && delay is { } wait ? DateTimeOffset.UtcNow + wait : (DateTimeOffset?)null;
            return controller.Accepted(new EventAccepted(Messaging.CloudEvents.CloudEvent.TypeOf(typeof(TEvent)), isNew, dueAt));
        }
        catch (IdempotencyKeyReusedException)
        {
            return controller.Problem(
                $"The {IdempotencyHeader} was already used for a different request; send a new key for a new request.",
                statusCode: StatusCodes.Status422UnprocessableEntity,
                title: "Idempotency key reused");
        }
        catch (Exception e) when (IsDatabaseFailure(e))
        {
            logger.LogError(e, "Could not save {EventType}", typeof(TEvent).Name);
            return controller.Problem("The event could not be saved; retry the request.",
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }
    }

    /// <summary>
    /// A database error, also when EF Core wraps it (its execution strategy
    /// reports a transient one as an InvalidOperationException).
    /// </summary>
    private static bool IsDatabaseFailure(Exception e)
    {
        for (var current = e; current is not null; current = current.InnerException)
        {
            if (current is DbException or DbUpdateException)
            {
                return true;
            }
        }

        return false;
    }
}

/// <summary>The event was saved; <paramref name="DueAt"/> is set for a newly scheduled, delayed event.</summary>
public sealed record EventAccepted(string EventType, bool IsNew, DateTimeOffset? DueAt);
