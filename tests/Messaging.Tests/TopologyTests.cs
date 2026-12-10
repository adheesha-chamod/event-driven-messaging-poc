using Contracts;
using Messaging.Outbox;

namespace Messaging.Tests;

public sealed class TopologyTests
{
    [Fact]
    public void Remembered_ids_outlive_every_queued_message()
    {
        Assert.True(Topology.ProcessedEventRetention > Topology.MessageRetention);
    }

    [Fact]
    public void Dead_letter_queue_is_named_after_its_queue()
    {
        Assert.Equal("reporting-booking-events-dlq", Topology.DeadLetterQueueFor("reporting-booking-events"));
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
