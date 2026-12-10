using Contracts;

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
    public void One_queue_subscribes_once_per_topic_to_the_event_types_from_that_topic()
    {
        var messaging = new MessagingBuilder().Consume("reporting", events => events
            .Receive<BookingConfirmed>("booking-events")
            .Receive<BookingCancelled>("booking-events")
            .Receive<PaymentStatusCheckDue>("payment-events"));

        var subscription = messaging.Subscription!;
        Assert.Equal("reporting", subscription.Queue);
        Assert.Equal(["booking.confirmed.v1", "booking.cancelled.v1"], subscription.EventTypesByTopic["booking-events"]);
        Assert.Equal(["payment.status-check-due.v1"], subscription.EventTypesByTopic["payment-events"]);
    }

    [Fact]
    public void Published_topics_are_listed_once()
    {
        var messaging = new MessagingBuilder()
            .Publish<BookingConfirmed>("booking-events")
            .Publish<BookingCancelled>("booking-events")
            .Publish<PaymentStatusCheckDue>("payment-events");

        Assert.Equal(["booking-events", "payment-events"], messaging.PublishedTopics);
    }

    [Fact]
    public void An_event_type_received_twice_on_a_queue_is_rejected()
    {
        Assert.Throws<InvalidOperationException>(() => new ConsumerBuilder()
            .Receive<BookingConfirmed>("booking-events")
            .Receive<BookingConfirmed>("other-events"));
    }

    [Fact]
    public void A_second_queue_for_one_service_is_rejected()
    {
        var messaging = new MessagingBuilder().Consume("reporting", e => e.Receive<BookingConfirmed>("booking-events"));

        Assert.Throws<InvalidOperationException>(() =>
            messaging.Consume("reporting-2", e => e.Receive<BookingCancelled>("booking-events")));
    }

    [Fact]
    public void A_queue_without_event_types_or_with_invalid_options_is_rejected()
    {
        Assert.Throws<InvalidOperationException>(() => new MessagingBuilder().Consume("empty", _ => { }));
        Assert.Throws<InvalidOperationException>(() => new MessagingBuilder().Consume("bad",
            e => e.Receive<BookingConfirmed>("booking-events"), o => o.MaxAttempts = 0));
    }

    [Fact]
    public void An_event_without_a_type_name_is_rejected_at_startup()
    {
        Assert.Throws<InvalidOperationException>(() => new MessagingBuilder().Publish<string>("booking-events"));
    }
}
