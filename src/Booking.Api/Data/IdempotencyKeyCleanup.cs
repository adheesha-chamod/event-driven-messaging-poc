using Microsoft.EntityFrameworkCore;

namespace Booking.Api.Data;

/// <summary>
/// Deletes idempotency keys older than <see cref="Retention"/>, once an hour.
/// A client retries within minutes, so a week is plenty.
/// </summary>
public sealed class IdempotencyKeyCleanup(
    IServiceScopeFactory scopes,
    TimeProvider clock,
    ILogger<IdempotencyKeyCleanup> logger) : BackgroundService
{
    public static readonly TimeSpan Retention = TimeSpan.FromDays(7);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromHours(1), clock);
        do
        {
            try
            {
                await using var scope = scopes.CreateAsyncScope();
                var db = scope.ServiceProvider.GetRequiredService<BookingDbContext>();
                var cutoff = clock.GetUtcNow() - Retention;
                var deleted = await db.IdempotencyKeys.Where(k => k.CreatedAt < cutoff).ExecuteDeleteAsync(stoppingToken);
                if (deleted > 0)
                {
                    logger.LogInformation("Deleted {Count} expired idempotency keys", deleted);
                }
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                logger.LogWarning(e, "Could not delete expired idempotency keys; trying again in an hour");
            }
        } while (await timer.WaitForNextTickAsync(stoppingToken));
    }
}
