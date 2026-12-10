using System.Data.Common;
using Messaging.CloudEvents;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MySqlConnector;

namespace Messaging.Outbox;

/// <summary>
/// Raises events. An event is saved to the outbox table, which is all the caller
/// waits for; <see cref="OutboxRelay"/> then publishes it to SNS and keeps
/// retrying until SNS accepts it, so a broker outage never fails the caller and
/// never loses the event.
/// </summary>
public sealed class EventOutbox(
    MySqlDataSource dataSource,
    EventRoutes routes,
    OutboxSignal signal,
    TimeProvider clock,
    IHostEnvironment environment,
    ILogger<EventOutbox> logger)
{
    /// <summary>
    /// Saves the event for publishing. <paramref name="key"/> is its business key
    /// (such as the PNR): the same event raised again with the same key gets the
    /// same ID and is saved once, so a retried request publishes nothing new.
    /// </summary>
    /// <param name="transaction">
    /// The caller's transaction, when the event belongs with a business change
    /// in the same database: both are then saved, or neither is. Any MySQL
    /// driver's transaction works, including EF Core's
    /// (<c>dbContext.Database.CurrentTransaction.GetDbTransaction()</c>).
    /// </param>
    /// <param name="delay">
    /// Publish the event only after this long, for example a payment status
    /// check a few minutes after the payment starts. The wait is kept in the
    /// database, so it survives restarts and has no upper limit.
    /// </param>
    /// <returns>The event, and whether it was new (false for a repeat).</returns>
    public async Task<(CloudEvent Event, bool IsNew)> RaiseAsync<TEvent>(
        TEvent data,
        string key,
        CancellationToken ct,
        DbTransaction? transaction = null,
        TimeSpan? delay = null)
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
        var cloudEvent = CloudEvent.Create(data, key, environment.ApplicationName, now);

        // Built from the caller's own connection, so the insert joins its
        // transaction whichever ADO.NET driver it uses.
        await using var ownConnection = transaction is null ? await dataSource.OpenConnectionAsync(ct) : null;
        await using var command = (transaction?.Connection ?? ownConnection!).CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            """
            INSERT IGNORE INTO outbox_events (id, type, topic, body, created_at, due_at, next_attempt_at)
            VALUES (@id, @type, @topic, @body, @now, @due, @due)
            """;
        AddParameter(command, "@id", cloudEvent.Id);
        AddParameter(command, "@type", cloudEvent.Type);
        AddParameter(command, "@topic", routes.TopicFor(typeof(TEvent)));
        AddParameter(command, "@body", cloudEvent.ToJson());
        AddParameter(command, "@now", now.UtcDateTime);
        AddParameter(command, "@due", dueAt.UtcDateTime);

        var isNew = await command.ExecuteNonQueryAsync(ct) == 1;

        if (isNew)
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
        }
        else
        {
            logger.LogInformation("Event {EventId} ({EventType}) was already saved; nothing new to publish",
                cloudEvent.Id, cloudEvent.Type);
        }

        return (cloudEvent, isNew);
    }

    private static void AddParameter(DbCommand command, string name, object value)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.Value = value;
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
