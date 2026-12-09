using Contracts;
using Messaging.Outbox;

namespace Messaging.Tests;

public sealed class TopologyTests
{
    [Theory]
    [InlineData(1, 4)]
    [InlineData(2, 8)]
    [InlineData(3, 16)]
    [InlineData(4, 32)]
    public void Retry_delay_doubles_after_each_failed_delivery(int failedDelivery, int expectedSeconds)
    {
        Assert.Equal(TimeSpan.FromSeconds(expectedSeconds), Topology.RetryDelayAfter(failedDelivery));
    }

    [Theory]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(100)]
    public void After_the_last_delivery_there_is_no_delay_so_sqs_dead_letters_at_once(int failedDelivery)
    {
        Assert.Equal(TimeSpan.Zero, Topology.RetryDelayAfter(failedDelivery));
    }

    [Fact]
    public void Retries_wait_one_minute_in_total_before_the_dead_letter_queue()
    {
        var total = Enumerable.Range(1, Topology.MaxReceiveCount).Sum(d => Topology.RetryDelayAfter(d).TotalSeconds);

        Assert.Equal(60, total);
    }

    [Fact]
    public void Every_retry_delay_fits_the_sqs_visibility_limit_and_the_handler_fits_the_visibility_timeout()
    {
        Assert.All(Enumerable.Range(1, Topology.MaxReceiveCount),
            d => Assert.InRange(Topology.RetryDelayAfter(d), TimeSpan.Zero, TimeSpan.FromHours(12)));
        Assert.True(Topology.HandlerTimeout < Topology.VisibilityTimeout);
    }

    [Fact]
    public void Remembered_ids_outlive_every_queued_message()
    {
        Assert.True(Topology.ProcessedEventRetention > Topology.MessageRetention);
    }

    [Fact]
    public void Dead_letter_queue_is_named_after_its_queue()
    {
        Assert.Equal("reporting-booking-events-dlq", Topology.DeadLetterQueueFor(Topology.ReportingQueue));
    }

    [Fact]
    public void Routes_give_each_event_type_its_topic()
    {
        var routes = new EventRoutes().Publish<BookingConfirmed>("booking-events");

        Assert.Equal("booking-events", routes.TopicFor(typeof(BookingConfirmed)));
        Assert.Equal(["booking-events"], routes.Topics);
    }

    [Fact]
    public void Route_for_an_unconfigured_event_type_is_an_error()
    {
        var routes = new EventRoutes();

        Assert.Throws<InvalidOperationException>(() => routes.TopicFor(typeof(BookingConfirmed)));
    }

    [Fact]
    public void Route_for_an_event_without_a_type_name_is_rejected_at_startup()
    {
        Assert.Throws<InvalidOperationException>(() => new EventRoutes().Publish<string>("booking-events"));
    }
}
