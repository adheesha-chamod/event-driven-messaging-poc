using System.Text.Json.Nodes;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using Messaging.Aws;
using Contracts;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;

namespace Messaging.Tests;

public sealed class LocalAwsProvisionerTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly IAmazonSimpleNotificationService _sns = Substitute.For<IAmazonSimpleNotificationService>();
    private readonly IAmazonSQS _sqs = Substitute.For<IAmazonSQS>();

    public LocalAwsProvisionerTests()
    {
        _sns.CreateTopicAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(call => new CreateTopicResponse { TopicArn = $"arn:aws:sns:us-east-1:000000000000:{call.Arg<string>()}" });
        _sns.SubscribeAsync(Arg.Any<SubscribeRequest>(), Arg.Any<CancellationToken>())
            .Returns(call => new SubscribeResponse { SubscriptionArn = call.Arg<SubscribeRequest>().TopicArn + ":sub" });
        _sqs.CreateQueueAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(call => new CreateQueueResponse { QueueUrl = $"https://sqs.test/000000000000/{call.Arg<string>()}" });
        _sqs.GetQueueAttributesAsync(Arg.Any<string>(), Arg.Any<List<string>>(), Arg.Any<CancellationToken>())
            .Returns(call => new GetQueueAttributesResponse
            {
                Attributes = new Dictionary<string, string>
                {
                    ["QueueArn"] = "arn:aws:sqs:us-east-1:000000000000:" + call.Arg<string>().Split('/')[^1]
                }
            });
    }

    [Fact]
    public async Task Queue_gets_a_raw_subscription_per_event_topic_and_a_policy_allowing_each()
    {
        var messaging = new MessagingBuilder().Consume("reporting", events => events
            .Receive<BookingConfirmed>()
            .Receive<BookingCancelled>());

        await new LocalAwsProvisioner(_sns, _sqs, messaging, NullLogger<LocalAwsProvisioner>.Instance)
            .ProvisionAsync(Ct);

        var queueAttributes = (Dictionary<string, string>)_sqs.ReceivedCalls()
            .Single(c => c.GetMethodInfo().Name == nameof(IAmazonSQS.SetQueueAttributesAsync)
                         && (string)c.GetArguments()[0]! == "https://sqs.test/000000000000/reporting")
            .GetArguments()[1]!;
        var allowed = JsonNode.Parse(queueAttributes["Policy"])!["Statement"]!.AsArray()
            .Select(s => (string)s!["Condition"]!["ArnEquals"]!["aws:SourceArn"]!);
        Assert.Equal(["arn:aws:sns:us-east-1:000000000000:booking-confirmed-v1", "arn:aws:sns:us-east-1:000000000000:booking-cancelled-v1"], allowed);
        Assert.Equal(Topology.MaxReceiveCount, (int)JsonNode.Parse(queueAttributes["RedrivePolicy"])!["maxReceiveCount"]!);

        var subscriptionAttributes = _sns.ReceivedCalls()
            .Select(c => c.GetArguments()[0])
            .OfType<SetSubscriptionAttributesRequest>()
            .ToLookup(r => r.SubscriptionArn, r => r.AttributeName);
        Assert.Equal(2, subscriptionAttributes.Count);
        foreach (var attributes in subscriptionAttributes)
        {
            // One event type per topic: raw delivery and a redrive policy, no filter policy.
            Assert.Equal(["RawMessageDelivery", "RedrivePolicy"], attributes.Order());
        }
    }
}
