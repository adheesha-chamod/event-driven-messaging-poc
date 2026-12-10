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
    public void Each_event_type_has_its_wire_name_and_its_own_topic()
    {
        Assert.Equal("booking.confirmed.v1", EventNames.NameOf(typeof(BookingConfirmed)));
        Assert.Equal("booking-confirmed-v1", EventNames.TopicOf(typeof(BookingConfirmed)));
        Assert.Equal("payment-status-check-due-v1", EventNames.TopicOf(typeof(PaymentStatusCheckDue)));
    }

    [Fact]
    public void One_queue_subscribes_to_the_topic_of_each_event_type_it_receives()
    {
        var messaging = new MessagingBuilder().Consume("reporting", events => events
            .Receive<BookingConfirmed>()
            .Receive<BookingCancelled>());

        var subscription = messaging.Subscription!;
        Assert.Equal("reporting", subscription.Queue);
        Assert.Equal(["booking-confirmed-v1", "booking-cancelled-v1"], subscription.Topics);
    }

    [Fact]
    public void Published_topics_are_one_per_event_type()
    {
        var messaging = new MessagingBuilder()
            .Publish<BookingConfirmed>()
            .Publish<BookingCancelled>()
            .Publish<PaymentStatusCheckDue>();

        Assert.Equal(["booking-confirmed-v1", "booking-cancelled-v1", "payment-status-check-due-v1"], messaging.PublishedTopics);
    }

    [Fact]
    public void An_event_type_published_or_received_twice_is_rejected()
    {
        Assert.Throws<InvalidOperationException>(() => new MessagingBuilder().Publish<BookingConfirmed>().Publish<BookingConfirmed>());
        Assert.Throws<InvalidOperationException>(() => new ConsumerBuilder().Receive<BookingConfirmed>().Receive<BookingConfirmed>());
    }

    [Fact]
    public void Two_event_types_with_one_wire_name_are_rejected()
    {
        var messaging = new MessagingBuilder().Publish<BookingConfirmed>().Publish<DuplicateName>();

        Assert.Throws<InvalidOperationException>(() => messaging.EventTypes);
    }

    [Fact]
    public void A_second_queue_for_one_service_is_rejected()
    {
        var messaging = new MessagingBuilder().Consume("reporting", e => e.Receive<BookingConfirmed>());

        Assert.Throws<InvalidOperationException>(() =>
            messaging.Consume("reporting-2", e => e.Receive<BookingCancelled>()));
    }

    [Fact]
    public void A_queue_without_event_types_or_with_invalid_options_is_rejected()
    {
        Assert.Throws<InvalidOperationException>(() => new MessagingBuilder().Consume("empty", _ => { }));
        Assert.Throws<InvalidOperationException>(() => new MessagingBuilder().Consume("bad",
            e => e.Receive<BookingConfirmed>(), o => o.MaxAttempts = 0));
    }

    [Fact]
    public void An_event_without_a_type_name_is_rejected_at_startup()
    {
        var error = Assert.Throws<InvalidOperationException>(() => new MessagingBuilder().Publish<string>());
        Assert.Contains("[MessageIdentity]", error.Message);
    }

    [Wolverine.Attributes.MessageIdentity("booking.confirmed.v1")]
    private sealed record DuplicateName(string Pnr);
}
