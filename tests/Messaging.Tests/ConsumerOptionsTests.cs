using Contracts;
using Messaging.Aws;
using Messaging.Consumers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Messaging.Tests;

public sealed class ConsumerOptionsTests
{
    [Theory]
    [InlineData(1, 4)]
    [InlineData(2, 8)]
    [InlineData(3, 16)]
    [InlineData(4, 32)]
    public void Retry_delay_doubles_after_each_failed_delivery(int failedDelivery, int expectedSeconds)
    {
        Assert.Equal(TimeSpan.FromSeconds(expectedSeconds), new ConsumerOptions().RetryDelayAfter(failedDelivery));
    }

    [Theory]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(100)]
    public void After_the_last_delivery_there_is_no_delay_so_sqs_dead_letters_at_once(int failedDelivery)
    {
        Assert.Equal(TimeSpan.Zero, new ConsumerOptions().RetryDelayAfter(failedDelivery));
    }

    [Fact]
    public void Default_retries_wait_one_minute_in_total_before_the_dead_letter_queue()
    {
        Assert.Equal(TimeSpan.FromSeconds(60), new ConsumerOptions().TotalRetryDelay);
    }

    [Fact]
    public void Slow_retries_wait_minutes_in_total()
    {
        // The payment status check's production setting: 1, 2, 4, 8, 16 minutes.
        var options = new ConsumerOptions { FirstRetryDelay = TimeSpan.FromMinutes(1), MaxReceiveCount = 6 };

        Assert.Equal(TimeSpan.FromMinutes(31), options.TotalRetryDelay);
        options.Validate("payment-checks");
    }

    [Fact]
    public void Default_options_are_valid()
    {
        new ConsumerOptions().Validate("q");
    }

    public static TheoryData<Action<ConsumerOptions>> InvalidOptions => new()
    {
        o => o.MaxReceiveCount = 0,
        o => o.MaxReceiveCount = 1001,
        o => o.FirstRetryDelay = TimeSpan.FromMilliseconds(1500),
        o => o.FirstRetryDelay = TimeSpan.FromSeconds(-1),
        o => o.VisibilityTimeout = TimeSpan.Zero,
        o => o.VisibilityTimeout = TimeSpan.FromHours(13),
        o => o.HandlerTimeout = TimeSpan.FromSeconds(30),
        o => o.HandlerTimeout = TimeSpan.Zero,
        o => (o.FirstRetryDelay, o.MaxReceiveCount) = (TimeSpan.FromHours(1), 6) // 16 h wait
    };

    [Theory]
    [MemberData(nameof(InvalidOptions))]
    public void Settings_sqs_cannot_apply_are_rejected_at_startup(Action<ConsumerOptions> change)
    {
        var options = new ConsumerOptions();
        change(options);

        var error = Assert.Throws<InvalidOperationException>(() => options.Validate("my-queue"));
        Assert.Contains("my-queue", error.Message);
    }

    // --- Registration ---

    private sealed class ConfirmedHandler : IEventHandler<BookingConfirmed>
    {
        public Task HandleAsync(BookingConfirmed message, EventContext context, CancellationToken ct) => Task.CompletedTask;
    }

    private sealed class CancelledHandler : IEventHandler<BookingCancelled>
    {
        public Task HandleAsync(BookingCancelled message, EventContext context, CancellationToken ct) => Task.CompletedTask;
    }

    private sealed class CheckHandler : IEventHandler<PaymentStatusCheckDue>
    {
        public Task HandleAsync(PaymentStatusCheckDue message, EventContext context, CancellationToken ct) => Task.CompletedTask;
    }

    [Fact]
    public void One_queue_subscribes_once_per_topic_to_the_event_types_from_that_topic()
    {
        var builder = Host.CreateApplicationBuilder();

        builder.AddEventConsumer("reporting", handlers => handlers
                .Handle<BookingConfirmed, ConfirmedHandler>("booking-events")
                .Handle<BookingCancelled, CancelledHandler>("booking-events")
                .Handle<PaymentStatusCheckDue, CheckHandler>("payment-events"),
            options => options.MaxReceiveCount = 3);

        var subscription = Assert.Single(builder.Services.Select(d => d.ImplementationInstance).OfType<EventSubscription>());
        Assert.Equal(("reporting", 3), (subscription.Queue, subscription.Options.MaxReceiveCount));
        Assert.Equal(["booking.confirmed.v1", "booking.cancelled.v1"], subscription.EventTypesByTopic["booking-events"]);
        Assert.Equal(["payment.status-check-due.v1"], subscription.EventTypesByTopic["payment-events"]);
        Assert.Single(builder.Services, d => d.ServiceType == typeof(IHostedService));
    }

    [Fact]
    public void Two_handlers_for_one_event_type_on_a_queue_are_rejected()
    {
        Assert.Throws<InvalidOperationException>(() => new EventConsumerBuilder()
            .Handle<BookingConfirmed, ConfirmedHandler>("booking-events")
            .Handle<BookingConfirmed, ConfirmedHandler>("other-events"));
    }

    [Fact]
    public void A_queue_registered_twice_is_rejected()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.AddEventConsumer<BookingConfirmed, ConfirmedHandler>("booking-events", "reporting");

        Assert.Throws<InvalidOperationException>(() =>
            builder.AddEventConsumer<BookingCancelled, CancelledHandler>("booking-events", "reporting"));
    }

    [Fact]
    public void A_queue_without_handlers_or_with_invalid_options_is_rejected()
    {
        var builder = Host.CreateApplicationBuilder();

        Assert.Throws<InvalidOperationException>(() => builder.AddEventConsumer("empty", _ => { }));
        Assert.Throws<InvalidOperationException>(() => builder.AddEventConsumer<BookingConfirmed, ConfirmedHandler>(
            "booking-events", "bad", o => o.HandlerTimeout = TimeSpan.FromMinutes(1)));
    }
}
