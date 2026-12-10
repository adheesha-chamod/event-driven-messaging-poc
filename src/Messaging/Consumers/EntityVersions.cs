using Npgsql;

namespace Messaging.Consumers;

/// <summary>
/// The newest version of each entity (such as a booking) this consumer has
/// handled, in the entity_versions table of its own database. SNS and SQS do
/// not keep order, so a booking's cancellation can arrive before its
/// confirmation; a handler that acts on the latest state only (for example,
/// sending the customer a message) asks here first and skips older events.
/// </summary>
/// <remarks>
/// A handler that must see every event, such as one recording sales, does not
/// use this. Retrying the same event is not stale: an equal version passes.
/// </remarks>
public sealed class EntityVersions(NpgsqlDataSource dataSource)
{
    /// <summary>
    /// Records <paramref name="version"/> for <paramref name="entityKey"/> unless
    /// a newer one is already recorded.
    /// </summary>
    /// <param name="entityKey">The entity, prefixed with its kind, such as "booking:ABC123".</param>
    /// <returns>True if this is the newest version seen; false if the event is stale.</returns>
    public async Task<bool> RecordIfLatestAsync(string entityKey, long version, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(entityKey);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(version);

        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await using var command = new NpgsqlCommand(
            """
            INSERT INTO entity_versions (entity_key, version, updated_at)
            VALUES (@key, @version, clock_timestamp())
            ON CONFLICT (entity_key) DO UPDATE
            SET version = excluded.version, updated_at = excluded.updated_at
            WHERE entity_versions.version <= excluded.version
            """, connection);
        command.Parameters.AddWithValue("@key", entityKey);
        command.Parameters.AddWithValue("@version", version);
        return await command.ExecuteNonQueryAsync(ct) == 1;
    }

    /// <summary>
    /// Forgets entities not updated for longer than SQS keeps any message, so no
    /// older event of theirs can still arrive.
    /// </summary>
    public async Task<int> DeleteExpiredAsync(CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await using var command = new NpgsqlCommand(
            """
            DELETE FROM entity_versions
            WHERE entity_key IN (
                SELECT entity_key FROM entity_versions
                WHERE updated_at < clock_timestamp() - @retention
                LIMIT 1000)
            """, connection);
        command.Parameters.AddWithValue("@retention", Topology.ProcessedEventRetention);
        return await command.ExecuteNonQueryAsync(ct);
    }
}
