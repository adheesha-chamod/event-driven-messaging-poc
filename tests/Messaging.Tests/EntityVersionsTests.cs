using Messaging.Consumers;
using Npgsql;

namespace Messaging.Tests;

public sealed class EntityVersionsTests(PostgresFixture postgres) : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private NpgsqlDataSource _db = null!;
    private EntityVersions _versions = null!;

    public async ValueTask InitializeAsync()
    {
        _db = await postgres.CreateDatabaseAsync("entity_versions.sql");
        _versions = new EntityVersions(_db);
    }

    public ValueTask DisposeAsync() => _db.DisposeAsync();

    [Fact]
    public async Task Newer_versions_are_latest_in_turn()
    {
        Assert.True(await _versions.RecordIfLatestAsync("booking:ABC123", 1, Ct));
        Assert.True(await _versions.RecordIfLatestAsync("booking:ABC123", 2, Ct));
        Assert.Equal(2L, await _db.ScalarAsync<long>("SELECT version FROM entity_versions WHERE entity_key = 'booking:ABC123'"));
    }

    [Fact]
    public async Task Older_version_arriving_after_a_newer_one_is_stale()
    {
        await _versions.RecordIfLatestAsync("booking:ABC123", 3, Ct);

        Assert.False(await _versions.RecordIfLatestAsync("booking:ABC123", 2, Ct));
        Assert.Equal(3L, await _db.ScalarAsync<long>("SELECT version FROM entity_versions WHERE entity_key = 'booking:ABC123'"));
    }

    [Fact]
    public async Task Same_version_again_is_not_stale_so_a_retry_is_handled()
    {
        await _versions.RecordIfLatestAsync("booking:ABC123", 2, Ct);

        Assert.True(await _versions.RecordIfLatestAsync("booking:ABC123", 2, Ct));
    }

    [Fact]
    public async Task Each_entity_has_its_own_version()
    {
        await _versions.RecordIfLatestAsync("booking:ABC123", 5, Ct);

        Assert.True(await _versions.RecordIfLatestAsync("booking:XYZ789", 1, Ct));
    }

    [Fact]
    public async Task Parallel_versions_leave_the_newest_recorded()
    {
        await Task.WhenAll(Enumerable.Range(1, 20).Reverse()
            .Select(v => Task.Run(() => _versions.RecordIfLatestAsync("booking:PAR001", v, Ct))));

        Assert.Equal(20L, await _db.ScalarAsync<long>("SELECT version FROM entity_versions WHERE entity_key = 'booking:PAR001'"));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public async Task Version_must_be_positive(long version)
    {
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => _versions.RecordIfLatestAsync("booking:ABC123", version, Ct));
    }

    [Fact]
    public async Task Clean_up_forgets_only_entities_not_updated_for_the_retention()
    {
        await _versions.RecordIfLatestAsync("booking:OLD001", 1, Ct);
        await _versions.RecordIfLatestAsync("booking:NEW001", 1, Ct);
        await _db.ExecuteAsync("UPDATE entity_versions SET updated_at = now() - interval '16 days' WHERE entity_key = 'booking:OLD001'");

        Assert.Equal(1, await _versions.DeleteExpiredAsync(Ct));
        Assert.Equal("booking:NEW001", await _db.ScalarAsync<string>("SELECT string_agg(entity_key, ',') FROM entity_versions"));
    }
}
