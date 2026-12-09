using MySqlConnector;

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
public sealed class ProcessedEvents(MySqlDataSource dataSource)
{
    public async Task<ClaimResult> ClaimAsync(string eventId, string eventType, TimeSpan lease, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var leaseMicroseconds = (long)(lease.TotalMilliseconds * 1000);

        var inserted = await ExecuteAsync(connection,
            """
            INSERT IGNORE INTO processed_events (event_id, event_type, status, locked_until, created_at)
            VALUES (@id, @type, 'Processing', TIMESTAMPADD(MICROSECOND, @lease, UTC_TIMESTAMP(6)), UTC_TIMESTAMP(6))
            """, ct, ("@id", eventId), ("@type", eventType), ("@lease", leaseMicroseconds));
        if (inserted == 1)
        {
            return ClaimResult.Claimed;
        }

        // An earlier delivery's lease that ran out (its process died) is taken over.
        var takenOver = await ExecuteAsync(connection,
            """
            UPDATE processed_events
            SET locked_until = TIMESTAMPADD(MICROSECOND, @lease, UTC_TIMESTAMP(6))
            WHERE event_id = @id AND status = 'Processing' AND locked_until < UTC_TIMESTAMP(6)
            """, ct, ("@id", eventId), ("@lease", leaseMicroseconds));
        if (takenOver == 1)
        {
            return ClaimResult.Claimed;
        }

        await using var select = new MySqlCommand("SELECT status FROM processed_events WHERE event_id = @id", connection);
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
            "UPDATE processed_events SET status = 'Processed', processed_at = UTC_TIMESTAMP(6), locked_until = NULL WHERE event_id = @id",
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
            WHERE status = 'Processed' AND processed_at < TIMESTAMPADD(SECOND, -@retention, UTC_TIMESTAMP(6))
            LIMIT 1000
            """, ct, ("@retention", (long)Topology.ProcessedEventRetention.TotalSeconds));
    }

    private static async Task<int> ExecuteAsync(
        MySqlConnection connection, string sql, CancellationToken ct, params (string Name, object Value)[] parameters)
    {
        await using var command = new MySqlCommand(sql, connection);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        return await command.ExecuteNonQueryAsync(ct);
    }
}
