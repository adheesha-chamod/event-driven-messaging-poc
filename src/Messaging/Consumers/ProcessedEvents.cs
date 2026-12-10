using Npgsql;

namespace Messaging.Consumers;

public enum ClaimResult
{
    /// <summary>This delivery may handle the event.</summary>
    Claimed,

    /// <summary>The event was handled before: drop this delivery.</summary>
    AlreadyProcessed,

    /// <summary>Another delivery is handling the event right now.</summary>
    InProgress
}

/// <summary>
/// Records which events this consumer has handled (the processed_events table
/// in the consumer's own database), so each event is handled once even though
/// SNS and SQS deliver at least once.
/// </summary>
/// <remarks>
/// A delivery first claims the event with a short lease, then marks it processed
/// after the handler succeeds, or releases it if the handler fails. If the
/// process dies between handling and marking, the lease expires and the event is
/// handled again: at-least-once handling, as with any broker. A handler whose
/// effect must happen exactly once has to write that effect in the same database
/// transaction as the mark.
/// </remarks>
public sealed class ProcessedEvents(NpgsqlDataSource dataSource)
{
    public async Task<ClaimResult> ClaimAsync(string eventId, string eventType, TimeSpan lease, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var inserted = await ExecuteAsync(connection,
            """
            INSERT INTO processed_events (event_id, event_type, status, locked_until, created_at)
            VALUES (@id, @type, 'Processing', clock_timestamp() + @lease, clock_timestamp())
            ON CONFLICT (event_id) DO NOTHING
            """, ct, ("@id", eventId), ("@type", eventType), ("@lease", lease));
        if (inserted == 1)
        {
            return ClaimResult.Claimed;
        }

        // An earlier delivery's lease that ran out (its process died) is taken over.
        var takenOver = await ExecuteAsync(connection,
            """
            UPDATE processed_events
            SET locked_until = clock_timestamp() + @lease
            WHERE event_id = @id AND status = 'Processing' AND locked_until < clock_timestamp()
            """, ct, ("@id", eventId), ("@lease", lease));
        if (takenOver == 1)
        {
            return ClaimResult.Claimed;
        }

        await using var select = new NpgsqlCommand("SELECT status FROM processed_events WHERE event_id = @id", connection);
        select.Parameters.AddWithValue("@id", eventId);
        var status = (string?)await select.ExecuteScalarAsync(ct);

        return status switch
        {
            "Processed" => ClaimResult.AlreadyProcessed,
            "Processing" => ClaimResult.InProgress,
            // Released between our statements: let the next delivery claim it.
            _ => ClaimResult.InProgress
        };
    }

    public async Task MarkProcessedAsync(string eventId, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await ExecuteAsync(connection,
            "UPDATE processed_events SET status = 'Processed', processed_at = clock_timestamp(), locked_until = NULL WHERE event_id = @id",
            ct, ("@id", eventId));
    }

    public async Task ReleaseAsync(string eventId, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await ExecuteAsync(connection,
            "DELETE FROM processed_events WHERE event_id = @id AND status = 'Processing'",
            ct, ("@id", eventId));
    }

    /// <summary>Throws if the database cannot be reached.</summary>
    public async Task PingAsync(CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await ExecuteAsync(connection, "SELECT 1", ct);
    }

    public async Task<int> DeleteExpiredAsync(CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        return await ExecuteAsync(connection,
            """
            DELETE FROM processed_events
            WHERE event_id IN (
                SELECT event_id FROM processed_events
                WHERE status = 'Processed' AND processed_at < clock_timestamp() - @retention
                LIMIT 1000)
            """, ct, ("@retention", Topology.ProcessedEventRetention));
    }

    private static async Task<int> ExecuteAsync(
        NpgsqlConnection connection, string sql, CancellationToken ct, params (string Name, object Value)[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        return await command.ExecuteNonQueryAsync(ct);
    }
}
