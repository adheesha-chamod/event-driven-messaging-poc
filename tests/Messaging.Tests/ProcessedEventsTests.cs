using Messaging.Consumers;
using MySqlConnector;

namespace Messaging.Tests;

public sealed class ProcessedEventsTests(MySqlFixture mySql) : IAsyncLifetime
{
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private MySqlDataSource _db = null!;
    private ProcessedEvents _events = null!;

    public async ValueTask InitializeAsync()
    {
        _db = await mySql.CreateDatabaseAsync("processed_events.sql");
        _events = new ProcessedEvents(_db);
    }

    public ValueTask DisposeAsync() => _db.DisposeAsync();

    private static string NewId() => Guid.NewGuid().ToString();

    [Fact]
    public async Task First_delivery_claims_the_event()
    {
        Assert.Equal(ClaimResult.Claimed, await _events.ClaimAsync(NewId(), "booking.confirmed.v1", Lease, Ct));
    }

    [Fact]
    public async Task Second_delivery_while_the_first_is_handling_is_told_it_is_in_progress()
    {
        var id = NewId();
        await _events.ClaimAsync(id, "booking.confirmed.v1", Lease, Ct);

        Assert.Equal(ClaimResult.InProgress, await _events.ClaimAsync(id, "booking.confirmed.v1", Lease, Ct));
    }

    [Fact]
    public async Task Delivery_after_success_is_a_duplicate()
    {
        var id = NewId();
        await _events.ClaimAsync(id, "booking.confirmed.v1", Lease, Ct);
        await _events.MarkProcessedAsync(id, Ct);

        Assert.Equal(ClaimResult.AlreadyProcessed, await _events.ClaimAsync(id, "booking.confirmed.v1", Lease, Ct));
    }

    [Fact]
    public async Task Delivery_after_a_failure_can_claim_again()
    {
        var id = NewId();
        await _events.ClaimAsync(id, "booking.confirmed.v1", Lease, Ct);
        await _events.ReleaseAsync(id, Ct);

        Assert.Equal(ClaimResult.Claimed, await _events.ClaimAsync(id, "booking.confirmed.v1", Lease, Ct));
    }

    [Fact]
    public async Task Lease_of_a_crashed_delivery_is_taken_over_once_it_expires()
    {
        var id = NewId();
        await _events.ClaimAsync(id, "booking.confirmed.v1", TimeSpan.FromMilliseconds(1), Ct);
        await Task.Delay(50, Ct);

        Assert.Equal(ClaimResult.Claimed, await _events.ClaimAsync(id, "booking.confirmed.v1", Lease, Ct));
        Assert.Equal(ClaimResult.InProgress, await _events.ClaimAsync(id, "booking.confirmed.v1", Lease, Ct));
    }

    [Fact]
    public async Task Release_never_forgets_a_processed_event()
    {
        var id = NewId();
        await _events.ClaimAsync(id, "booking.confirmed.v1", Lease, Ct);
        await _events.MarkProcessedAsync(id, Ct);
        await _events.ReleaseAsync(id, Ct);

        Assert.Equal(ClaimResult.AlreadyProcessed, await _events.ClaimAsync(id, "booking.confirmed.v1", Lease, Ct));
    }

    [Fact]
    public async Task Parallel_deliveries_of_one_event_give_exactly_one_claim()
    {
        var id = NewId();

        var results = await Task.WhenAll(Enumerable.Range(0, 20)
            .Select(_ => Task.Run(() => _events.ClaimAsync(id, "booking.confirmed.v1", Lease, Ct))));

        Assert.Single(results, r => r == ClaimResult.Claimed);
        Assert.All(results.Where(r => r != ClaimResult.Claimed), r => Assert.Equal(ClaimResult.InProgress, r));
    }

    [Fact]
    public async Task Cleanup_forgets_only_processed_events_older_than_the_retention()
    {
        string old = NewId(), recent = NewId(), handling = NewId();
        foreach (var id in new[] { old, recent })
        {
            await _events.ClaimAsync(id, "booking.confirmed.v1", Lease, Ct);
            await _events.MarkProcessedAsync(id, Ct);
        }

        await _events.ClaimAsync(handling, "booking.confirmed.v1", Lease, Ct);
        await _db.ExecuteAsync(
            "UPDATE processed_events SET processed_at = UTC_TIMESTAMP(6) - INTERVAL 16 DAY, created_at = UTC_TIMESTAMP(6) - INTERVAL 16 DAY WHERE event_id IN (@old, @handling)",
            ("@old", old), ("@handling", handling));

        var deleted = await _events.DeleteExpiredAsync(Ct);

        Assert.Equal(1, deleted);
        Assert.Equal(ClaimResult.Claimed, await _events.ClaimAsync(old, "booking.confirmed.v1", Lease, Ct));
        Assert.Equal(ClaimResult.AlreadyProcessed, await _events.ClaimAsync(recent, "booking.confirmed.v1", Lease, Ct));
        Assert.Equal(ClaimResult.InProgress, await _events.ClaimAsync(handling, "booking.confirmed.v1", Lease, Ct));
    }

    [Fact]
    public async Task Ping_fails_when_the_database_is_unreachable()
    {
        await using var down = new MySqlDataSource(MySqlFixture.UnreachableConnectionString);

        await Assert.ThrowsAsync<MySqlException>(() => new ProcessedEvents(down).PingAsync(Ct));
        await _events.PingAsync(Ct);
    }
}
