using Messaging;
using Microsoft.EntityFrameworkCore;
using Wolverine.EntityFrameworkCore;

namespace Booking.Api.Data;

/// <summary>
/// The booking service's database. A real service keeps its bookings here;
/// the POC keeps only the idempotency keys. Wolverine's outbox tables are
/// mapped too, so an event is saved in the same transaction as the change
/// that raised it.
/// </summary>
public sealed class BookingDbContext(DbContextOptions<BookingDbContext> options) : DbContext(options)
{
    /// <summary>Creates this context's own tables; Wolverine creates its own. Safe to run again.</summary>
    public const string CreateTablesSql =
        """
        CREATE TABLE IF NOT EXISTS idempotency_keys (
            scope        text        NOT NULL,
            key          text        NOT NULL,
            request_hash text        NOT NULL,
            created_at   timestamptz NOT NULL,
            PRIMARY KEY (scope, key)
        );
        CREATE INDEX IF NOT EXISTS ix_idempotency_keys_created_at ON idempotency_keys (created_at);
        """;

    public DbSet<IdempotencyRecord> IdempotencyKeys => Set<IdempotencyRecord>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<IdempotencyRecord>(entity =>
        {
            entity.ToTable("idempotency_keys");
            entity.HasKey(k => new { k.Scope, k.Key });
            entity.Property(k => k.Scope).HasColumnName("scope");
            entity.Property(k => k.Key).HasColumnName("key");
            entity.Property(k => k.RequestHash).HasColumnName("request_hash");
            entity.Property(k => k.CreatedAt).HasColumnName("created_at");
        });

        modelBuilder.MapWolverineEnvelopeStorage(Topology.WolverineSchema);
    }
}

/// <summary>A client's Idempotency-Key, used once per event type, and a hash of its request.</summary>
public sealed record IdempotencyRecord(string Scope, string Key, string RequestHash, DateTimeOffset CreatedAt);
