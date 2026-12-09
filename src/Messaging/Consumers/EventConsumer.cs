using Amazon.SQS;
using Amazon.SQS.Model;
using Messaging.CloudEvents;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MySqlConnector;

namespace Messaging.Consumers;

/// <summary>Handles one event type for a consumer.</summary>
public interface IEventHandler<in TEvent>
{
    Task HandleAsync(TEvent message, EventContext context, CancellationToken ct);
}

/// <param name="Delivery">Which delivery of the message this is, from 1 to <see cref="Topology.MaxReceiveCount"/>.</param>
public sealed record EventContext(string EventId, string EventType, string Source, DateTimeOffset Time, int Delivery);

/// <summary>
/// Reads one SQS queue and hands each event to its handler.
/// </summary>
/// <remarks>
/// A message is deleted only after its handler succeeds. On failure it stays on
/// the queue, hidden for a delay that doubles each time (4, 8, 16, 32 seconds);
/// after the last allowed delivery the queue's redrive policy moves the original
/// message to the dead-letter queue, from where it can be moved back to replay.
/// Malformed messages take the same path. Each event ID is handled once (see
/// <see cref="ProcessedEvents"/>).
/// <para>
/// If the consumer's database is unreachable, that is an outage, not a bad
/// message: the consumer stops receiving until the database answers again, so
/// waiting messages do not use up their deliveries and end in the dead-letter
/// queue. SQS counts every receive, so a message received just as the outage
/// starts still uses one delivery.
/// </para>
/// </remarks>
public sealed class EventConsumer<TEvent, THandler>(
    string queue,
    IAmazonSQS sqs,
    ProcessedEvents processedEvents,
    IServiceScopeFactory scopes,
    ILogger<EventConsumer<TEvent, THandler>> logger) : BackgroundService
    where THandler : IEventHandler<TEvent>
{
    private static readonly string EventType = CloudEvent.TypeOf(typeof(TEvent));
    private static readonly TimeSpan CleanupInterval = TimeSpan.FromHours(1);
    private static readonly TimeSpan DatabaseCheckInterval = TimeSpan.FromSeconds(5);

    private volatile bool _databaseDown;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        string? queueUrl = null;
        var nextCleanup = DateTimeOffset.MinValue;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (_databaseDown && !await DatabaseIsBackAsync(stoppingToken))
                {
                    await Task.Delay(DatabaseCheckInterval, stoppingToken);
                    continue;
                }

                queueUrl ??= (await sqs.GetQueueUrlAsync(queue, stoppingToken)).QueueUrl;

                var response = await sqs.ReceiveMessageAsync(new ReceiveMessageRequest
                {
                    QueueUrl = queueUrl,
                    MaxNumberOfMessages = 10,
                    WaitTimeSeconds = 20,
                    VisibilityTimeout = (int)Topology.VisibilityTimeout.TotalSeconds,
                    MessageSystemAttributeNames = ["ApproximateReceiveCount"]
                }, stoppingToken);

                if (response.Messages is { Count: > 0 } messages)
                {
                    await Task.WhenAll(messages.Select(m => HandleMessageAsync(queueUrl, m, stoppingToken)));
                }

                if (DateTimeOffset.UtcNow >= nextCleanup)
                {
                    var deleted = await processedEvents.DeleteExpiredAsync(stoppingToken);
                    if (deleted > 0)
                    {
                        logger.LogInformation("Forgot {Count} event IDs older than {Retention}", deleted, Topology.ProcessedEventRetention);
                    }

                    nextCleanup = DateTimeOffset.UtcNow + CleanupInterval;
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception e)
            {
                // SQS or the database is unreachable. Messages stay on the queue.
                logger.LogError(e, "Receiving from {Queue} failed; retrying in 5 seconds", queue);
                queueUrl = null;
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }
    }

    private async Task HandleMessageAsync(string queueUrl, Message message, CancellationToken stoppingToken)
    {
        var delivery = message.Attributes is not null
                       && message.Attributes.TryGetValue("ApproximateReceiveCount", out var count)
                       && int.TryParse(count, out var parsed)
            ? parsed
            : 1;
        string? claimedEventId = null;

        try
        {
            var cloudEvent = CloudEvent.Parse(message.Body);
            if (cloudEvent.Type != EventType)
            {
                throw new InvalidOperationException(
                    $"Received event type '{cloudEvent.Type}' on a queue for '{EventType}'; check the subscription filter.");
            }

            var data = cloudEvent.ReadData<TEvent>();

            switch (await processedEvents.ClaimAsync(cloudEvent.Id, cloudEvent.Type, Topology.VisibilityTimeout, stoppingToken))
            {
                case ClaimResult.AlreadyProcessed:
                    logger.LogInformation("Event {EventId} was already handled; dropping the duplicate", cloudEvent.Id);
                    await sqs.DeleteMessageAsync(queueUrl, message.ReceiptHandle, stoppingToken);
                    return;

                case ClaimResult.InProgress:
                    // Another delivery is handling it; look again when its lease ends.
                    logger.LogInformation("Event {EventId} is being handled by another delivery", cloudEvent.Id);
                    await sqs.ChangeMessageVisibilityAsync(queueUrl, message.ReceiptHandle,
                        (int)Topology.VisibilityTimeout.TotalSeconds, stoppingToken);
                    return;
            }

            claimedEventId = cloudEvent.Id;
            using (var timeout = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken))
            {
                timeout.CancelAfter(Topology.HandlerTimeout);
                await using var scope = scopes.CreateAsyncScope();
                var handler = scope.ServiceProvider.GetRequiredService<THandler>();
                var context = new EventContext(cloudEvent.Id, cloudEvent.Type, cloudEvent.Source, cloudEvent.Time, delivery);
                await handler.HandleAsync(data, context, timeout.Token);
            }

            await processedEvents.MarkProcessedAsync(cloudEvent.Id, stoppingToken);
            claimedEventId = null;
            await sqs.DeleteMessageAsync(queueUrl, message.ReceiptHandle, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Shutting down: the message reappears after its visibility timeout.
            await ReleaseAsync(claimedEventId);
        }
        catch (Exception e)
        {
            if (e is MySqlException && !await DatabaseAnswersAsync(stoppingToken))
            {
                // The database is down: pause receiving and give the message back
                // without the retry backoff. Its claim, if any, expires on its own.
                if (!_databaseDown)
                {
                    _databaseDown = true;
                    logger.LogError(e, "Database for {Queue} is unreachable; pausing until it answers", queue);
                }

                await SetVisibilityAsync(queueUrl, message, Topology.FirstRetryDelay, stoppingToken);
                return;
            }

            // A database error while the database answers (for example a bad
            // query in a handler) is a failure of this message, like any other.
            await ReleaseAsync(claimedEventId);
            await RetryLaterAsync(queueUrl, message, delivery, e, stoppingToken);
        }
    }

    private async Task<bool> DatabaseAnswersAsync(CancellationToken ct)
    {
        try
        {
            await processedEvents.PingAsync(ct);
            return true;
        }
        catch (Exception) when (!ct.IsCancellationRequested)
        {
            return false;
        }
    }

    private async Task<bool> DatabaseIsBackAsync(CancellationToken ct)
    {
        if (!await DatabaseAnswersAsync(ct))
        {
            return false;
        }

        _databaseDown = false;
        logger.LogInformation("Database for {Queue} is back; receiving again", queue);
        return true;
    }

    private async Task SetVisibilityAsync(string queueUrl, Message message, TimeSpan delay, CancellationToken ct)
    {
        try
        {
            await sqs.ChangeMessageVisibilityAsync(queueUrl, message.ReceiptHandle, (int)delay.TotalSeconds, ct);
        }
        catch (Exception e) when (!ct.IsCancellationRequested)
        {
            // The message still reappears, after the queue's visibility timeout.
            logger.LogWarning(e, "Could not change the visibility of message {MessageId}", message.MessageId);
        }
    }

    private async Task RetryLaterAsync(string queueUrl, Message message, int delivery, Exception error, CancellationToken ct)
    {
        var delay = Topology.RetryDelayAfter(delivery);
        if (delay == TimeSpan.Zero)
        {
            logger.LogError(error,
                "Message {MessageId} on {Queue} failed on delivery {Delivery} of {Max}; moving it to the dead-letter queue",
                message.MessageId, queue, delivery, Topology.MaxReceiveCount);
        }
        else
        {
            logger.LogWarning(
                "Message {MessageId} on {Queue} failed on delivery {Delivery} of {Max} ({Error}); retrying in {Delay}",
                message.MessageId, queue, delivery, Topology.MaxReceiveCount, error.Message, delay);
        }

        await SetVisibilityAsync(queueUrl, message, delay, ct);
    }

    private async Task ReleaseAsync(string? eventId)
    {
        if (eventId is null)
        {
            return;
        }

        try
        {
            await processedEvents.ReleaseAsync(eventId, CancellationToken.None);
        }
        catch (Exception e)
        {
            // The lease expires on its own; the next delivery takes it over.
            logger.LogWarning(e, "Could not release event {EventId}", eventId);
        }
    }
}
