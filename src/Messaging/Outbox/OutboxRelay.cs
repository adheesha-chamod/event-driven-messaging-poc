using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Messaging.Aws;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MySqlConnector;

namespace Messaging.Outbox;

/// <summary>
/// Publishes saved events to SNS once they are due. Each pending row is retried with exponential
/// backoff (1 s, 2 s, 4 s ... up to 1 minute between attempts) until SNS accepts
/// it; nothing is ever dropped. Rows are claimed with SKIP LOCKED, so several
/// instances of the service never publish the same row at once.
/// </summary>
public sealed class OutboxRelay(
    MySqlDataSource dataSource,
    IAmazonSimpleNotificationService sns,
    TopicArns topicArns,
    OutboxSignal signal,
    ILogger<OutboxRelay> logger) : BackgroundService
{
    private const int BatchSize = 10;
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan MaxRetryDelay = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan PublishTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan CleanupInterval = TimeSpan.FromHours(1);

    /// <summary>An event still unpublished after this long is logged as an error, for alerting.</summary>
    private static readonly TimeSpan StuckAfter = TimeSpan.FromMinutes(5);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var nextCleanup = DateTimeOffset.MinValue;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                while (await PublishBatchAsync(stoppingToken) == BatchSize)
                {
                    // A full batch: there may be more waiting.
                }

                if (DateTimeOffset.UtcNow >= nextCleanup)
                {
                    await DeletePublishedAsync(stoppingToken);
                    nextCleanup = DateTimeOffset.UtcNow + CleanupInterval;
                }

                await signal.WaitAsync(PollInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception e)
            {
                // The database is unreachable: nothing can be lost (the rows are
                // in it), so wait and try again.
                logger.LogError(e, "Outbox relay failed; retrying in {Delay}", PollInterval);
                await Task.Delay(PollInterval, stoppingToken);
            }
        }
    }

    private async Task<int> PublishBatchAsync(CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);

        var pending = new List<PendingEvent>();
        await using (var select = new MySqlCommand(
            """
            SELECT id, type, topic, body, attempts, due_at
            FROM outbox_events
            WHERE sent_at IS NULL AND next_attempt_at <= UTC_TIMESTAMP(6)
            ORDER BY due_at
            LIMIT @batch
            FOR UPDATE SKIP LOCKED
            """, connection, transaction))
        {
            select.Parameters.AddWithValue("@batch", BatchSize);
            await using var reader = await select.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                pending.Add(new PendingEvent(
                    reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetString(3),
                    reader.GetInt32(4), DateTime.SpecifyKind(reader.GetDateTime(5), DateTimeKind.Utc)));
            }
        }

        // Once SNS fails in a batch, the rest of the batch is not sent this round:
        // they would most likely fail the same way, each after a full timeout.
        Exception? brokerFailure = null;

        foreach (var item in pending)
        {
            try
            {
                if (brokerFailure is not null)
                {
                    throw brokerFailure;
                }

                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
                timeout.CancelAfter(PublishTimeout);
                await sns.PublishAsync(new PublishRequest
                {
                    TopicArn = await topicArns.GetAsync(item.Topic, timeout.Token),
                    Message = item.Body
                }, timeout.Token);

                await ExecuteAsync(connection, transaction,
                    "UPDATE outbox_events SET sent_at = UTC_TIMESTAMP(6), attempts = attempts + 1, last_error = NULL WHERE id = @id",
                    ct, ("@id", item.Id));
                logger.LogInformation("Published event {EventId} ({EventType}) to {Topic}", item.Id, item.Type, item.Topic);
            }
            catch (OperationCanceledException e) when (!ct.IsCancellationRequested && brokerFailure is null)
            {
                brokerFailure = new TimeoutException($"SNS did not answer within {PublishTimeout.TotalSeconds:0} seconds.", e);
                await RecordFailureAsync(connection, transaction, item, brokerFailure, ct);
            }
            catch (Exception e) when (!ct.IsCancellationRequested)
            {
                brokerFailure ??= e;
                await RecordFailureAsync(connection, transaction, item, e, ct);
            }
        }

        await transaction.CommitAsync(ct);
        return pending.Count;
    }

    private async Task RecordFailureAsync(
        MySqlConnection connection, MySqlTransaction transaction, PendingEvent item, Exception e, CancellationToken ct)
    {
        var attempts = item.Attempts + 1;
        var delay = TimeSpan.FromSeconds(Math.Min(Math.Pow(2, attempts - 1), MaxRetryDelay.TotalSeconds));
        await ExecuteAsync(connection, transaction,
            """
            UPDATE outbox_events
            SET attempts = @attempts,
                next_attempt_at = TIMESTAMPADD(MICROSECOND, @delayMicroseconds, UTC_TIMESTAMP(6)),
                last_error = @error
            WHERE id = @id
            """,
            ct,
            ("@id", item.Id),
            ("@attempts", attempts),
            ("@delayMicroseconds", (long)(delay.TotalMilliseconds * 1000)),
            ("@error", Truncate($"{e.GetType().Name}: {e.Message}", 1000)));

        // Counted from when the event was due, so a delayed event is not
        // reported as stuck while it is still waiting for its time.
        var age = DateTime.UtcNow - item.DueAt;
        if (age > StuckAfter)
        {
            logger.LogError(e,
                "Event {EventId} ({EventType}) is still unpublished after {Age} and {Attempts} attempts; retrying in {Delay}",
                item.Id, item.Type, age, attempts, delay);
        }
        else
        {
            logger.LogWarning(
                "Publishing event {EventId} ({EventType}) failed (attempt {Attempts}: {Error}); retrying in {Delay}",
                item.Id, item.Type, attempts, e.Message, delay);
        }
    }

    private async Task DeletePublishedAsync(CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var deleted = await ExecuteAsync(connection, null,
            "DELETE FROM outbox_events WHERE sent_at < TIMESTAMPADD(SECOND, -@retentionSeconds, UTC_TIMESTAMP(6)) LIMIT 1000",
            ct, ("@retentionSeconds", (long)Topology.OutboxRetention.TotalSeconds));
        if (deleted > 0)
        {
            logger.LogInformation("Deleted {Count} published events older than {Retention}", deleted, Topology.OutboxRetention);
        }
    }

    private static async Task<int> ExecuteAsync(
        MySqlConnection connection, MySqlTransaction? transaction, string sql, CancellationToken ct,
        params (string Name, object Value)[] parameters)
    {
        await using var command = new MySqlCommand(sql, connection, transaction);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        return await command.ExecuteNonQueryAsync(ct);
    }

    private static string Truncate(string value, int length) => value.Length <= length ? value : value[..length];

    private sealed record PendingEvent(string Id, string Type, string Topic, string Body, int Attempts, DateTime DueAt);
}

/// <summary>
/// Finds topic ARNs by name, once per topic. Locally the topic is created
/// (idempotent); on real AWS it is looked up, as Terraform owns it.
/// </summary>
public sealed class TopicArns(IAmazonSimpleNotificationService sns, AwsMessagingOptions options)
{
    private readonly Dictionary<string, string> _arns = new();
    private readonly SemaphoreSlim _lock = new(1, 1);

    public async Task<string> GetAsync(string topic, CancellationToken ct)
    {
        await _lock.WaitAsync(ct);
        try
        {
            if (!_arns.TryGetValue(topic, out var arn))
            {
                // The AWS Emulator rejects the paging that FindTopicAsync uses
                // ("Invalid parameter: NextToken"), so locally the topic is found by
                // creating it, which returns the existing one.
                arn = options.AutoProvision
                    ? (await sns.CreateTopicAsync(topic, ct)).TopicArn
                    : (await sns.FindTopicAsync(topic))?.TopicArn
                      ?? throw new InvalidOperationException($"SNS topic '{topic}' does not exist.");
                _arns[topic] = arn;
            }

            return arn;
        }
        finally
        {
            _lock.Release();
        }
    }
}
