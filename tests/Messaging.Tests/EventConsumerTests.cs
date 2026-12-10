using System.Text.Json.Nodes;
using System.Threading.Channels;
using Amazon.SQS;
using Amazon.SQS.Model;
using Contracts;
using Messaging.CloudEvents;
using Messaging.Consumers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NSubstitute;

namespace Messaging.Tests;

public sealed class EventConsumerTests(PostgresFixture postgres) : IAsyncLifetime
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(15);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly FakeQueue _queue = new();
    private readonly HandlerScript _handler = new();
    private NpgsqlDataSource _db = null!;

    public async ValueTask InitializeAsync() => _db = await postgres.CreateDatabaseAsync("processed_events.sql", "entity_versions.sql");

    public ValueTask DisposeAsync() => _db.DisposeAsync();

    private static string Event(string pnr = "ABC123") =>
        CloudEvent.Create(CloudEventTests.Booking(pnr), "test", DateTimeOffset.UtcNow).ToJson();

    private static string Cancellation(string pnr = "ABC123") =>
        CloudEvent.Create(new BookingCancelled(Guid.NewGuid(), pnr, 2, "Customer request", DateTimeOffset.UtcNow),
            "test", DateTimeOffset.UtcNow).ToJson();

    /// <summary>A consumer of one queue that carries two event types, each with its own handler.</summary>
    private EventConsumer Consumer(NpgsqlDataSource db, ConsumerOptions? options = null)
    {
        var services = new ServiceCollection().AddSingleton(_handler)
            .AddScoped<TestHandler>().AddScoped<CancelledHandler>().BuildServiceProvider();
        var routes = new EventConsumerBuilder()
            .Handle<BookingConfirmed, TestHandler>("booking-events")
            .Handle<BookingCancelled, CancelledHandler>("booking-events")
            .Routes;
        return new EventConsumer("test-queue", routes, options ?? new ConsumerOptions(), _queue.Sqs,
            new ProcessedEvents(db), new EntityVersions(db), services.GetRequiredService<IServiceScopeFactory>(), NullLogger<EventConsumer>.Instance);
    }

    /// <summary>Runs a consumer until the message is deleted or given a new visibility.</summary>
    private async Task<Outcome> DeliverAsync(string body, int delivery = 1, NpgsqlDataSource? db = null, ConsumerOptions? options = null)
    {
        var consumer = Consumer(db ?? _db, options);

        var handle = _queue.Send(body, delivery);
        await consumer.StartAsync(CancellationToken.None);
        try
        {
            return await _queue.OutcomeAsync(handle, Wait);
        }
        finally
        {
            await consumer.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Valid_event_is_handled_once_and_deleted()
    {
        var outcome = await DeliverAsync(Event("ABC123"));

        Assert.True(outcome.Deleted);
        var handled = Assert.Single(_handler.Calls);
        Assert.Equal("ABC123", handled.Message.Pnr);
        Assert.Equal(1, handled.Context.Delivery);
        Assert.Equal("Processed", await _db.ScalarAsync<string>("SELECT status FROM processed_events"));
    }

    [Fact]
    public async Task Each_event_type_on_a_shared_queue_goes_to_its_own_handler()
    {
        var confirmed = await DeliverAsync(Event("CONF01"));
        var cancelled = await DeliverAsync(Cancellation("CANC01"));

        Assert.True(confirmed.Deleted && cancelled.Deleted);
        Assert.Equal("CONF01", Assert.Single(_handler.Calls).Message.Pnr);
        var (message, context) = Assert.Single(_handler.CancelledCalls);
        Assert.Equal(("CANC01", "booking.cancelled.v1"), (message.Pnr, context.EventType));
        Assert.Equal(["booking.cancelled.v1", "booking.confirmed.v1"],
            (await _db.ScalarAsync<string>("SELECT string_agg(event_type, ',' ORDER BY event_type) FROM processed_events"))!.Split(','));
    }

    [Theory]
    [InlineData(1, 60)]
    [InlineData(2, 120)]
    [InlineData(3, 0)]
    public async Task Retry_waits_follow_the_consumers_own_options(int delivery, int expectedSeconds)
    {
        _handler.Behaviour = (_, _) => throw new InvalidOperationException("gateway cannot tell yet");
        var slowRetries = new ConsumerOptions { FirstRetryDelay = TimeSpan.FromMinutes(1), MaxReceiveCount = 3 };

        var outcome = await DeliverAsync(Event(), delivery, options: slowRetries);

        Assert.Equal((false, expectedSeconds), (outcome.Deleted, outcome.VisibilitySeconds));
    }

    [Fact]
    public async Task Handler_timeout_follows_the_consumers_own_options()
    {
        _handler.Behaviour = (_, ct) => Task.Delay(Timeout.Infinite, ct);
        var quickTimeout = new ConsumerOptions { HandlerTimeout = TimeSpan.FromSeconds(1) };

        var started = DateTime.UtcNow;
        var outcome = await DeliverAsync(Event(), options: quickTimeout);

        Assert.Equal(4, outcome.VisibilitySeconds);
        Assert.InRange(DateTime.UtcNow - started, TimeSpan.Zero, TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task Duplicate_of_a_handled_event_is_deleted_without_handling_it_again()
    {
        var body = Event();
        await DeliverAsync(body);

        var outcome = await DeliverAsync(body);

        Assert.True(outcome.Deleted);
        Assert.Single(_handler.Calls);
    }

    [Theory]
    [InlineData(1, 4)]
    [InlineData(2, 8)]
    [InlineData(3, 16)]
    [InlineData(4, 32)]
    [InlineData(5, 0)]
    public async Task Handler_failure_hides_the_message_for_the_backoff_delay(int delivery, int expectedSeconds)
    {
        _handler.Behaviour = (_, _) => throw new InvalidOperationException("downstream is down");

        var outcome = await DeliverAsync(Event(), delivery);

        Assert.False(outcome.Deleted);
        Assert.Equal(expectedSeconds, outcome.VisibilitySeconds);
        Assert.Equal(0, await _db.ScalarAsync<long>("SELECT COUNT(*) FROM processed_events"));
    }

    [Fact]
    public async Task Event_is_handled_after_an_earlier_failure()
    {
        var body = Event();
        _handler.Behaviour = (_, _) => throw new InvalidOperationException("first try fails");
        await DeliverAsync(body, delivery: 1);

        _handler.Behaviour = null;
        var outcome = await DeliverAsync(body, delivery: 2);

        Assert.True(outcome.Deleted);
        Assert.Equal(2, _handler.Calls.Count);
        Assert.Equal(2, _handler.Calls[^1].Context.Delivery);
    }

    [Fact]
    public async Task Handler_that_runs_past_the_timeout_counts_as_failed()
    {
        _handler.Behaviour = (_, ct) => Task.Delay(Timeout.Infinite, ct);

        var outcome = await DeliverAsync(Event());

        Assert.Equal(4, outcome.VisibilitySeconds);
    }

    [Theory]
    [InlineData("not json")]
    [InlineData("{}")]
    [InlineData("{\"specversion\":\"1.0\",\"id\":\"x\",\"type\":\"booking.confirmed.v1\",\"source\":\"t\",\"data\":null}")]
    public async Task Malformed_message_is_retried_then_dead_lettered_without_calling_the_handler(string body)
    {
        var first = await DeliverAsync(body, delivery: 1);
        var last = await DeliverAsync(body, delivery: 5);

        Assert.Equal((false, 4), (first.Deleted, first.VisibilitySeconds));
        Assert.Equal((false, 0), (last.Deleted, last.VisibilitySeconds));
        Assert.Empty(_handler.Calls);
    }

    [Fact]
    public async Task Event_data_missing_a_required_field_is_not_handled()
    {
        var json = JsonNode.Parse(Event())!;
        json["data"]!.AsObject().Remove("pnr");

        var outcome = await DeliverAsync(json.ToJsonString());

        Assert.Equal(4, outcome.VisibilitySeconds);
        Assert.Empty(_handler.Calls);
    }

    [Fact]
    public async Task Event_of_a_type_the_queue_has_no_handler_for_is_not_handled()
    {
        var json = JsonNode.Parse(Event())!;
        json["type"] = "booking.rebooked.v1";

        var outcome = await DeliverAsync(json.ToJsonString());

        Assert.Equal(4, outcome.VisibilitySeconds);
        Assert.Empty(_handler.Calls);
    }

    [Fact]
    public async Task Event_being_handled_elsewhere_is_put_back_for_the_lease_time()
    {
        var body = Event();
        var id = CloudEvent.Parse(body).Id;
        await new ProcessedEvents(_db).ClaimAsync(id, "booking.confirmed.v1", TimeSpan.FromMinutes(5), Ct);

        var outcome = await DeliverAsync(body);

        Assert.Equal((false, (int)new ConsumerOptions().VisibilityTimeout.TotalSeconds), (outcome.Deleted, outcome.VisibilitySeconds));
        Assert.Empty(_handler.Calls);
    }

    [Fact]
    public async Task Event_left_by_a_crashed_delivery_is_handled_once_its_lease_expires()
    {
        var body = Event();
        await new ProcessedEvents(_db).ClaimAsync(CloudEvent.Parse(body).Id, "booking.confirmed.v1", TimeSpan.FromMilliseconds(1), Ct);
        await Task.Delay(50, Ct);

        var outcome = await DeliverAsync(body);

        Assert.True(outcome.Deleted);
        Assert.Single(_handler.Calls);
    }

    [Fact]
    public async Task Unreachable_database_puts_the_message_back_without_using_up_its_last_retry()
    {
        await using var down = NpgsqlDataSource.Create(PostgresFixture.UnreachableConnectionString);

        // On its last delivery a failing message would get no delay (dead-letter);
        // an outage instead gives it the short pause delay.
        var outcome = await DeliverAsync(Event(), delivery: 5, db: down);

        Assert.Equal((false, (int)new ConsumerOptions().FirstRetryDelay.TotalSeconds), (outcome.Deleted, outcome.VisibilitySeconds));
        Assert.Empty(_handler.Calls);
    }

    [Fact]
    public async Task Consumer_stops_receiving_while_its_database_is_down()
    {
        await using var down = NpgsqlDataSource.Create(PostgresFixture.UnreachableConnectionString);
        await DeliverAsync(Event(), db: down);
        var receivesAfterOutage = _queue.Receives;

        var second = _queue.Send(Event(), 1);
        var consumer = Consumer(down);
        await consumer.StartAsync(CancellationToken.None);
        await _queue.OutcomeAsync(second, Wait);
        await Task.Delay(TimeSpan.FromSeconds(2), Ct);
        var receivesWhilePaused = _queue.Receives;
        await consumer.StopAsync(CancellationToken.None);

        // One receive found the outage; after that the consumer only checks the
        // database (every 5 s) and leaves the queue alone.
        Assert.True(receivesWhilePaused - receivesAfterOutage <= 2,
            $"Expected the consumer to pause, but it received {receivesWhilePaused - receivesAfterOutage} times.");
    }

    // --- Test doubles ---

    public sealed record Outcome(bool Deleted, int? VisibilitySeconds);

    public sealed class HandlerScript
    {
        public Func<BookingConfirmed, CancellationToken, Task>? Behaviour { get; set; }

        public List<(BookingConfirmed Message, EventContext Context)> Calls { get; } = [];

        public List<(BookingCancelled Message, EventContext Context)> CancelledCalls { get; } = [];
    }

    public sealed class CancelledHandler(HandlerScript script) : IEventHandler<BookingCancelled>
    {
        public Task HandleAsync(BookingCancelled message, EventContext context, CancellationToken ct)
        {
            lock (script.CancelledCalls)
            {
                script.CancelledCalls.Add((message, context));
            }

            return Task.CompletedTask;
        }
    }

    public sealed class TestHandler(HandlerScript script) : IEventHandler<BookingConfirmed>
    {
        public Task HandleAsync(BookingConfirmed message, EventContext context, CancellationToken ct)
        {
            lock (script.Calls)
            {
                script.Calls.Add((message, context));
            }

            return script.Behaviour?.Invoke(message, ct) ?? Task.CompletedTask;
        }
    }

    /// <summary>
    /// An SQS queue stand-in: delivers each sent message once and records what
    /// the consumer did with it (deleted, or a new visibility timeout).
    /// </summary>
    private sealed class FakeQueue
    {
        private readonly Channel<Message> _messages = Channel.CreateUnbounded<Message>();
        private int _receives;

        public FakeQueue()
        {
            Sqs.GetQueueUrlAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
                .Returns(new GetQueueUrlResponse { QueueUrl = "https://sqs.test/000000000000/test-queue" });
            Sqs.ReceiveMessageAsync(Arg.Any<ReceiveMessageRequest>(), Arg.Any<CancellationToken>())
                .Returns(call => ReceiveAsync(call.ArgAt<CancellationToken>(1)));
        }

        public IAmazonSQS Sqs { get; } = Substitute.For<IAmazonSQS>();

        public int Receives => Volatile.Read(ref _receives);

        public string Send(string body, int delivery)
        {
            var handle = Guid.NewGuid().ToString();
            _messages.Writer.TryWrite(new Message
            {
                MessageId = Guid.NewGuid().ToString(),
                ReceiptHandle = handle,
                Body = body,
                Attributes = new Dictionary<string, string> { ["ApproximateReceiveCount"] = delivery.ToString() }
            });
            return handle;
        }

        public async Task<Outcome> OutcomeAsync(string handle, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (DateTime.UtcNow < deadline)
            {
                foreach (var call in Sqs.ReceivedCalls())
                {
                    var args = call.GetArguments();
                    if (args.Length < 2 || !Equals(args[1], handle))
                    {
                        continue;
                    }

                    switch (call.GetMethodInfo().Name)
                    {
                        case nameof(IAmazonSQS.DeleteMessageAsync):
                            return new Outcome(true, null);
                        case nameof(IAmazonSQS.ChangeMessageVisibilityAsync):
                            return new Outcome(false, Convert.ToInt32(args[2]));
                    }
                }

                await Task.Delay(20);
            }

            throw new TimeoutException($"The consumer neither deleted nor released message {handle}.");
        }

        private async Task<ReceiveMessageResponse> ReceiveAsync(CancellationToken ct)
        {
            Interlocked.Increment(ref _receives);
            using var wait = CancellationTokenSource.CreateLinkedTokenSource(ct);
            wait.CancelAfter(TimeSpan.FromMilliseconds(200));
            try
            {
                return new ReceiveMessageResponse { Messages = [await _messages.Reader.ReadAsync(wait.Token)] };
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                return new ReceiveMessageResponse { Messages = [] };
            }
        }
    }
}
