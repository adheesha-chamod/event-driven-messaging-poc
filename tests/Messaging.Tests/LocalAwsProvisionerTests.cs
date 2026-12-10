using System.Text.Json.Nodes;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using Messaging.Aws;
using Messaging.Consumers;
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
    public async Task Queue_reading_two_topics_gets_a_subscription_per_topic_and_a_policy_allowing_both()
    {
        var subscription = new EventSubscription("reporting", new ConsumerOptions { MaxReceiveCount = 3 },
            new Dictionary<string, IReadOnlyList<string>>
            {
                ["booking-events"] = ["booking.confirmed.v1", "booking.cancelled.v1"],
                ["payment-events"] = ["payment.status-check-due.v1"]
            });

        await new LocalAwsProvisioner(_sns, _sqs, [subscription], NullLogger<LocalAwsProvisioner>.Instance)
            .ProvisionAsync([], Ct);

        var queueAttributes = (Dictionary<string, string>)_sqs.ReceivedCalls()
            .Single(c => c.GetMethodInfo().Name == nameof(IAmazonSQS.SetQueueAttributesAsync)
                         && (string)c.GetArguments()[0]! == "https://sqs.test/000000000000/reporting")
            .GetArguments()[1]!;
        var allowed = JsonNode.Parse(queueAttributes["Policy"])!["Statement"]!.AsArray()
            .Select(s => (string)s!["Condition"]!["ArnEquals"]!["aws:SourceArn"]!);
        Assert.Equal(["arn:aws:sns:us-east-1:000000000000:booking-events", "arn:aws:sns:us-east-1:000000000000:payment-events"], allowed);
        Assert.Equal(3, (int)JsonNode.Parse(queueAttributes["RedrivePolicy"])!["maxReceiveCount"]!);

        var filters = _sns.ReceivedCalls()
            .Where(c => c.GetArguments()[0] is SetSubscriptionAttributesRequest { AttributeName: "FilterPolicy" })
            .Select(c => (SetSubscriptionAttributesRequest)c.GetArguments()[0]!)
            .ToDictionary(r => r.SubscriptionArn, r => r.AttributeValue);
        Assert.Equal("{\"type\":[\"booking.confirmed.v1\",\"booking.cancelled.v1\"]}",
            filters["arn:aws:sns:us-east-1:000000000000:booking-events:sub"]);
        Assert.Equal("{\"type\":[\"payment.status-check-due.v1\"]}",
            filters["arn:aws:sns:us-east-1:000000000000:payment-events:sub"]);
    }
}
