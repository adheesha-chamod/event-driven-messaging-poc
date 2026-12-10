using System.Text.Json;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using Messaging.Consumers;
using Microsoft.Extensions.Logging;

namespace Messaging.Aws;

/// <summary>
/// A consumer's queue: its delivery settings and, per topic, the event types
/// it receives from that topic.
/// </summary>
internal sealed record EventSubscription(
    string Queue,
    ConsumerOptions Options,
    IReadOnlyDictionary<string, IReadOnlyList<string>> EventTypesByTopic);

/// <summary>
/// Creates this app's topics, queues and subscriptions in the local AWS
/// Emulator, the way Terraform does on real AWS. Each consumer owns its queue,
/// its dead-letter queue and one subscription per topic it reads. Every step
/// can run again: it creates what is missing and brings settings up to date.
/// </summary>
internal sealed class LocalAwsProvisioner(
    IAmazonSimpleNotificationService sns,
    IAmazonSQS sqs,
    IEnumerable<EventSubscription> subscriptions,
    ILogger<LocalAwsProvisioner> logger)
{
    public async Task ProvisionAsync(IEnumerable<string> publishedTopics, CancellationToken ct)
    {
        foreach (var topic in publishedTopics)
        {
            await sns.CreateTopicAsync(topic, ct);
            logger.LogInformation("Topic {Topic} is ready", topic);
        }

        foreach (var subscription in subscriptions)
        {
            await ProvisionQueueAsync(subscription, ct);
        }
    }

    private async Task ProvisionQueueAsync(EventSubscription subscription, CancellationToken ct)
    {
        // The consumer may start before the publisher, so it creates the topics too.
        var topicArns = new Dictionary<string, string>();
        foreach (var topic in subscription.EventTypesByTopic.Keys)
        {
            topicArns[topic] = (await sns.CreateTopicAsync(topic, ct)).TopicArn;
        }

        // Queues are created bare, then configured, so a queue left from an older
        // setup is brought up to date instead of failing with QueueAlreadyExists.
        var deadLetterQueue = Topology.DeadLetterQueueFor(subscription.Queue);
        var deadLetterUrl = (await sqs.CreateQueueAsync(deadLetterQueue, ct)).QueueUrl;
        var deadLetterArn = await GetQueueArnAsync(deadLetterUrl, ct);
        await sqs.SetQueueAttributesAsync(deadLetterUrl, new Dictionary<string, string>
        {
            [QueueAttributeName.MessageRetentionPeriod] = ((int)Topology.MessageRetention.TotalSeconds).ToString(),
            // SNS writes here directly when it cannot deliver to the main queue.
            [QueueAttributeName.Policy] = AllowTopicsToSend(deadLetterArn, topicArns.Values)
        }, ct);

        var queueUrl = (await sqs.CreateQueueAsync(subscription.Queue, ct)).QueueUrl;
        var queueArn = await GetQueueArnAsync(queueUrl, ct);
        await sqs.SetQueueAttributesAsync(queueUrl, new Dictionary<string, string>
        {
            [QueueAttributeName.VisibilityTimeout] = ((int)subscription.Options.VisibilityTimeout.TotalSeconds).ToString(),
            [QueueAttributeName.MessageRetentionPeriod] = ((int)Topology.MessageRetention.TotalSeconds).ToString(),
            [QueueAttributeName.RedrivePolicy] = JsonSerializer.Serialize(new
            {
                deadLetterTargetArn = deadLetterArn,
                maxReceiveCount = subscription.Options.MaxReceiveCount
            }),
            [QueueAttributeName.Policy] = AllowTopicsToSend(queueArn, topicArns.Values)
        }, ct);

        foreach (var (topic, eventTypes) in subscription.EventTypesByTopic)
        {
            var subscriptionArn = (await sns.SubscribeAsync(new SubscribeRequest(topicArns[topic], "sqs", queueArn)
            {
                ReturnSubscriptionArn = true
            }, ct)).SubscriptionArn;

            // Raw delivery: the queue gets the CloudEvents document itself, not an
            // SNS wrapper. The filter on the document's "type" keeps out event
            // types this consumer does not handle. The redrive policy catches
            // events SNS cannot deliver to the queue (for example after a bad
            // policy change).
            await SetSubscriptionAttributeAsync(subscriptionArn, "RawMessageDelivery", "true", ct);
            await SetSubscriptionAttributeAsync(subscriptionArn, "FilterPolicyScope", "MessageBody", ct);
            await SetSubscriptionAttributeAsync(subscriptionArn, "FilterPolicy",
                JsonSerializer.Serialize(new { type = eventTypes }), ct);
            await SetSubscriptionAttributeAsync(subscriptionArn, "RedrivePolicy",
                JsonSerializer.Serialize(new { deadLetterTargetArn = deadLetterArn }), ct);

            logger.LogInformation(
                "Queue {Queue} (dead-letter queue {DeadLetterQueue}) is subscribed to {Topic} for {EventTypes}",
                subscription.Queue, deadLetterQueue, topic, eventTypes);
        }
    }

    /// <summary>One statement per topic: only these topics may send to the queue.</summary>
    private static string AllowTopicsToSend(string queueArn, IEnumerable<string> topicArns) =>
        JsonSerializer.Serialize(new
        {
            Version = "2012-10-17",
            Statement = topicArns.Select(topicArn => new
            {
                Effect = "Allow",
                Principal = new { Service = "sns.amazonaws.com" },
                Action = "sqs:SendMessage",
                Resource = queueArn,
                Condition = new { ArnEquals = new Dictionary<string, string> { ["aws:SourceArn"] = topicArn } }
            }).ToArray()
        });

    private async Task<string> GetQueueArnAsync(string queueUrl, CancellationToken ct)
    {
        var attributes = await sqs.GetQueueAttributesAsync(queueUrl, [QueueAttributeName.QueueArn], ct);
        return attributes.QueueARN;
    }

    private Task SetSubscriptionAttributeAsync(string subscriptionArn, string name, string value, CancellationToken ct) =>
        sns.SetSubscriptionAttributesAsync(new SetSubscriptionAttributesRequest(subscriptionArn, name, value), ct);
}
