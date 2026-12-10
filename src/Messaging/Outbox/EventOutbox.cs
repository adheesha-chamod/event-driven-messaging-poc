using System.Data.Common;
using Messaging.CloudEvents;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Messaging.Outbox;

/// <summary>
/// Raises events. An event is saved to the outbox table, which is all the caller
/// waits for; <see cref="OutboxRelay"/> then publishes it to SNS and keeps
/// retrying until SNS accepts it, so a broker outage never fails the caller and
/// never loses the event.
/// </summary>
public sealed class EventOutbox(
    NpgsqlDataSource dataSource,
    EventRoutes routes,
    OutboxSignal signal,
    TimeProvider clock,
    IHostEnvironment environment,
    ILogger<EventOutbox> logger)
{
    /// <summary>
    /// Saves the event for publishing, with a new event ID. Every call raises a
    /// new event unless it carries an <paramref name="idempotencyKey"/>: the
    /// same key again (for the same event type) returns the event saved the
    /// first time and saves nothing new, so a retried request publishes nothing
    /// twice. The key is kept as long as the outbox row, at least
    /// <see cref="Topology.OutboxRetention"/> after publishing.
    /// </summary>
    /// <param name="transaction">
    /// The caller's transaction, when the event belongs with a business change
    /// in the same database: both are then saved, or neither is. Any Npgsql
    /// transaction works, including EF Core's
    /// (<c>dbContext.Database.CurrentTransaction.GetDbTransaction()</c>).
    /// </param>
    /// <param name="delay">
    /// Publish the event only after this long, for example a payment status
    /// check a few minutes after the payment starts. The wait is kept in the
    /// database, so it survives restarts and has no upper limit.
    /// </param>
    /// <returns>The event, and whether it was new (false for a repeated key).</returns>
    /// <exception cref="IdempotencyKeyReusedException">The key was used before with a different request.</exception>
    public async Task<(CloudEvent Event, bool IsNew)> RaiseAsync<TEvent>(
        TEvent data,
        CancellationToken ct,
        DbTransaction? transaction = null,
        TimeSpan? delay = null,
        IdempotencyKey? idempotencyKey = null)
        where TEvent : notnull
    {
        if (delay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(delay), delay, "The delay cannot be negative.");
        }

        if (transaction is not null && transaction.Connection is null)
        {
            throw new ArgumentException("The transaction has no connection; it is already committed or rolled back.",
                nameof(transaction));
        }

        var now = clock.GetUtcNow();
        var dueAt = now + (delay ?? TimeSpan.Zero);
        var cloudEvent = CloudEvent.Create(data, environment.ApplicationName, now);

        // Built from the caller's own connection, so the insert joins its
        // transaction whichever ADO.NET driver it uses.
        await using var ownConnection = transaction is null ? await dataSource.OpenConnectionAsync(ct) : null;
        var connection = transaction?.Connection ?? ownConnection!;

        // The insert finds nothing to do only when the key was saved before. In
        // the rare case that row is deleted (retention) before it is read, the
        // insert is tried once more.
        for (var attempt = 1; ; attempt++)
        {
            await using (var insert = CreateCommand(connection, transaction,
                             """
                             INSERT INTO outbox_events
                                 (id, type, topic, body, created_at, due_at, next_attempt_at, idempotency_key, request_hash)
                             VALUES (@id, @type, @topic, @body, @now, @due, @due, @key, @hash)
                             ON CONFLICT DO NOTHING
                             """))
            {
                AddParameter(insert, "@id", cloudEvent.Id);
                AddParameter(insert, "@type", cloudEvent.Type);
                AddParameter(insert, "@topic", routes.TopicFor(typeof(TEvent)));
                AddParameter(insert, "@body", cloudEvent.ToJson());
                AddParameter(insert, "@now", now.UtcDateTime);
                AddParameter(insert, "@due", dueAt.UtcDateTime);
                AddParameter(insert, "@key", idempotencyKey?.Key);
                AddParameter(insert, "@hash", idempotencyKey?.RequestHash);

                if (await insert.ExecuteNonQueryAsync(ct) == 1)
                {
                    logger.LogInformation("Saved event {EventId} ({EventType}) for publishing at {DueAt}",
                        cloudEvent.Id, cloudEvent.Type, dueAt);
                    if (transaction is null && dueAt <= now)
                    {
                        // Publish now rather than at the relay's next poll. Inside a caller's
                        // transaction the row is not visible until it commits, and a delayed
                        // event is not due yet; the poll picks both up later.
                        signal.Notify();
                    }

                    return (cloudEvent, true);
                }
            }

            if (idempotencyKey is null)
            {
                // Only a key can conflict: event IDs are new UUIDs.
                throw new InvalidOperationException($"Event {cloudEvent.Id} was not saved.");
            }

            await using var select = CreateCommand(connection, transaction,
                "SELECT body, request_hash FROM outbox_events WHERE type = @type AND idempotency_key = @key");
            AddParameter(select, "@type", cloudEvent.Type);
            AddParameter(select, "@key", idempotencyKey.Key);
            await using var reader = await select.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct))
            {
                if (reader.GetString(1) != idempotencyKey.RequestHash)
                {
                    throw new IdempotencyKeyReusedException(idempotencyKey.Key, cloudEvent.Type);
                }

                var saved = CloudEvent.Parse(reader.GetString(0));
                logger.LogInformation("Event {EventId} ({EventType}) was already saved for this idempotency key; nothing new to publish",
                    saved.Id, saved.Type);
                return (saved, false);
            }

            if (attempt == 2)
            {
                throw new InvalidOperationException(
                    $"The {cloudEvent.Type} event for idempotency key '{idempotencyKey.Key}' could not be saved or read.");
            }
        }
    }

    private static DbCommand CreateCommand(DbConnection connection, DbTransaction? transaction, string sql)
    {
        var command = connection.CreateCommand();
        try
        {
            command.Transaction = transaction;
        }
        catch (InvalidOperationException e)
        {
            command.Dispose();
            // Some drivers (Npgsql) keep the connection on a finished transaction
            // and reject it only here.
            throw new ArgumentException("The transaction is already committed or rolled back.", nameof(transaction), e);
        }

        command.CommandText = sql;
        return command;
    }

    private static void AddParameter(DbCommand command, string name, object? value)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.Value = value ?? DBNull.Value;
        if (value is null)
        {
            parameter.DbType = System.Data.DbType.String;
        }

        command.Parameters.Add(parameter);
    }
}

/// <summary>Which SNS topic each event type is published to.</summary>
public sealed class EventRoutes
{
    private readonly Dictionary<Type, string> _topics = new();

    public EventRoutes Publish<TEvent>(string topic)
    {
        CloudEvent.TypeOf(typeof(TEvent));
        _topics[typeof(TEvent)] = topic;
        return this;
    }

    public IReadOnlyCollection<string> Topics => _topics.Values.Distinct().ToArray();

    internal string TopicFor(Type eventType) =>
        _topics.TryGetValue(eventType, out var topic)
            ? topic
            : throw new InvalidOperationException($"No topic is configured for {eventType.Name}.");
}

/// <summary>Wakes the relay when a new event is saved.</summary>
public sealed class OutboxSignal
{
    private readonly SemaphoreSlim _signal = new(0, 1);

    public void Notify()
    {
        try
        {
            _signal.Release();
        }
        catch (SemaphoreFullException)
        {
            // Already signalled; the relay will pick up every pending row.
        }
    }

    internal Task<bool> WaitAsync(TimeSpan timeout, CancellationToken ct) => _signal.WaitAsync(timeout, ct);
}
