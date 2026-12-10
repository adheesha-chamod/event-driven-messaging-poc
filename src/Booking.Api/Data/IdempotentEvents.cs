using Messaging.CloudEvents;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Wolverine;
using Wolverine.EntityFrameworkCore;

namespace Booking.Api.Data;

/// <summary>
/// Raises an event once per Idempotency-Key: the key and the event are saved
/// in one transaction (Wolverine's EF Core outbox), and Wolverine publishes the
/// event after the commit, or after a restart if SNS is down.
/// </summary>
public sealed class IdempotentEvents(IDbContextOutbox<BookingDbContext> outbox, TimeProvider clock)
{
    /// <summary>
    /// Saves <paramref name="event"/> for publishing, after <paramref name="delay"/> if given.
    /// Returns false if the key was already used for the same request: nothing new is raised.
    /// </summary>
    /// <exception cref="IdempotencyKeyReusedException">The key was used before with a different request.</exception>
    public async Task<bool> RaiseAsync<TEvent>(TEvent @event, IdempotencyKey key, CancellationToken ct, TimeSpan? delay = null)
        where TEvent : notnull
    {
        var scope = CloudEvent.TypeOf(typeof(TEvent));
        var db = outbox.DbContext;
        if (await FindAsync(db, scope, key, ct) is { } existing)
        {
            return IsNew(existing, key);
        }

        db.IdempotencyKeys.Add(new IdempotencyRecord(scope, key.Key, key.RequestHash, clock.GetUtcNow()));
        await outbox.PublishAsync(@event, delay is null ? null : new DeliveryOptions { ScheduleDelay = delay });

        try
        {
            await outbox.SaveChangesAndFlushMessagesAsync(ct);
            return true;
        }
        catch (DbUpdateException e) when (e.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
        {
            // A parallel request with the same key committed first; nothing of
            // this one was saved, and the winner's request decides the answer.
            db.ChangeTracker.Clear();
            var winner = await FindAsync(db, scope, key, ct)
                         ?? throw new InvalidOperationException($"Idempotency key '{key.Key}' clashed but is not saved.", e);
            return IsNew(winner, key);
        }
    }

    private static Task<IdempotencyRecord?> FindAsync(BookingDbContext db, string scope, IdempotencyKey key, CancellationToken ct) =>
        db.IdempotencyKeys.AsNoTracking().SingleOrDefaultAsync(k => k.Scope == scope && k.Key == key.Key, ct);

    private static bool IsNew(IdempotencyRecord saved, IdempotencyKey key) =>
        saved.RequestHash == key.RequestHash ? false : throw new IdempotencyKeyReusedException(key.Key, saved.Scope);
}
