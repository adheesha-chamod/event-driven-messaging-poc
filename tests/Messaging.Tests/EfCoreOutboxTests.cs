using Contracts;
using Messaging.Outbox;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using NSubstitute;

namespace Messaging.Tests;

/// <summary>
/// The outbox inside an EF Core 10 transaction, with Oracle's MySQL provider
/// (MySql.EntityFrameworkCore, which uses the MySql.Data driver rather than
/// MySqlConnector): the event is saved with the business change, or neither is.
/// </summary>
public sealed class EfCoreOutboxTests(MySqlFixture mySql) : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private MySqlDataSource _db = null!;

    public async ValueTask InitializeAsync()
    {
        _db = await mySql.CreateDatabaseAsync("outbox_events.sql");
        await _db.ExecuteAsync("CREATE TABLE bookings (id INT AUTO_INCREMENT PRIMARY KEY, pnr VARCHAR(6) NOT NULL)");
    }

    public ValueTask DisposeAsync() => _db.DisposeAsync();

    private BookingDbContext Context() =>
        new(new DbContextOptionsBuilder<BookingDbContext>().UseMySQL(_db.ConnectionString).Options);

    private EventOutbox Outbox()
    {
        var environment = Substitute.For<IHostEnvironment>();
        environment.ApplicationName.Returns("booking-api");
        return new EventOutbox(_db, new EventRoutes().Publish<BookingConfirmed>("booking-events"), new OutboxSignal(),
            TimeProvider.System, environment, NullLogger<EventOutbox>.Instance);
    }

    /// <summary>Saves a booking with EF Core and raises its event in the same transaction.</summary>
    private async Task ConfirmAsync(string pnr, bool commit)
    {
        await using var context = Context();
        await using var transaction = await context.Database.BeginTransactionAsync(Ct);

        context.Bookings.Add(new BookingRow { Pnr = pnr });
        await context.SaveChangesAsync(Ct);
        var dbTransaction = transaction.GetDbTransaction();
        Assert.Equal("MySql.Data.MySqlClient.MySqlTransaction", dbTransaction.GetType().FullName);
        await Outbox().RaiseAsync(CloudEventTests.Booking(pnr), pnr, Ct, dbTransaction);

        if (commit)
        {
            await transaction.CommitAsync(Ct);
        }
        else
        {
            await transaction.RollbackAsync(Ct);
        }
    }

    private async Task<(long Bookings, long Events)> CountAsync(string pnr) =>
        (await _db.ScalarAsync<long>("SELECT COUNT(*) FROM bookings WHERE pnr = @p", ("@p", pnr)),
         await _db.ScalarAsync<long>("SELECT COUNT(*) FROM outbox_events WHERE body LIKE @p", ("@p", $"%\"pnr\":\"{pnr}\"%")));

    [Fact]
    public async Task Committed_ef_core_transaction_saves_the_booking_and_its_event()
    {
        await ConfirmAsync("EFC001", commit: true);

        Assert.Equal((1, 1), await CountAsync("EFC001"));
    }

    [Fact]
    public async Task Rolled_back_ef_core_transaction_saves_neither()
    {
        await ConfirmAsync("EFR001", commit: false);

        Assert.Equal((0, 0), await CountAsync("EFR001"));
    }

    [Fact]
    public async Task Event_waits_unseen_until_the_ef_core_transaction_commits()
    {
        await using var context = Context();
        await using var transaction = await context.Database.BeginTransactionAsync(Ct);
        await Outbox().RaiseAsync(CloudEventTests.Booking("EFW001"), "EFW001", Ct, transaction.GetDbTransaction());

        // The relay reads with its own connection: an uncommitted row is invisible to it.
        Assert.Equal((0, 0), await CountAsync("EFW001"));

        await transaction.CommitAsync(Ct);
        Assert.Equal((0, 1), await CountAsync("EFW001"));
    }

    private sealed class BookingDbContext(DbContextOptions<BookingDbContext> options) : DbContext(options)
    {
        public DbSet<BookingRow> Bookings => Set<BookingRow>();

        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            modelBuilder.Entity<BookingRow>(entity =>
            {
                entity.ToTable("bookings");
                entity.Property(b => b.Id).HasColumnName("id");
                entity.Property(b => b.Pnr).HasColumnName("pnr");
            });
    }

    private sealed class BookingRow
    {
        public int Id { get; set; }

        public required string Pnr { get; set; }
    }
}
