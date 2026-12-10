using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Contracts;
using Messaging.Aws;
using Messaging.CloudEvents;
using Messaging.Outbox;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using NSubstitute;

namespace Messaging.Tests;

public sealed class OutboxTests(MySqlFixture mySql) : IAsyncLifetime
{
    private const string TopicArn = "arn:aws:sns:us-east-1:000000000000:booking-events";
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly IAmazonSimpleNotificationService _sns = Substitute.For<IAmazonSimpleNotificationService>();
    private readonly OutboxSignal _signal = new();
    private MySqlDataSource _db = null!;

    public async ValueTask InitializeAsync()
    {
        _db = await mySql.CreateDatabaseAsync("outbox_events.sql");
        _sns.CreateTopicAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(new CreateTopicResponse { TopicArn = TopicArn });
    }

    public ValueTask DisposeAsync() => _db.DisposeAsync();

    private EventOutbox Outbox(MySqlDataSource? db = null)
    {
        var environment = Substitute.For<IHostEnvironment>();
        environment.ApplicationName.Returns("booking-api");
        return new EventOutbox(db ?? _db, new EventRoutes().Publish<BookingConfirmed>("booking-events"), _signal,
            TimeProvider.System, environment, NullLogger<EventOutbox>.Instance);
    }

    private OutboxRelay Relay() =>
        new(_db, _sns, new TopicArns(_sns, new AwsMessagingOptions { AutoProvision = true }), _signal,
            NullLogger<OutboxRelay>.Instance);

    private static string NewPnr() => Guid.NewGuid().ToString("N")[..6].ToUpperInvariant();

    private Task<long> CountAsync(string where = "1 = 1") =>
        _db.ScalarAsync<long>($"SELECT COUNT(*) FROM outbox_events WHERE {where}");

    private async Task RunRelayAsync(Func<Task> whileRunning)
    {
        var relay = Relay();
        await relay.StartAsync(CancellationToken.None);
        try
        {
            await whileRunning();
        }
        finally
        {
            await relay.StopAsync(CancellationToken.None);
        }
    }

    // --- Raising events ---

    [Fact]
    public async Task Raise_saves_the_cloudevent_for_publishing()
    {
        var pnr = NewPnr();

        var (cloudEvent, isNew) = await Outbox().RaiseAsync(CloudEventTests.Booking(pnr), pnr, Ct);

        Assert.True(isNew);
        Assert.Equal("booking-events", await _db.ScalarAsync<string>("SELECT topic FROM outbox_events WHERE id = @id", ("@id", cloudEvent.Id)));
        Assert.Equal(0, await _db.ScalarAsync<int>("SELECT attempts FROM outbox_events WHERE id = @id", ("@id", cloudEvent.Id)));
        var body = await _db.ScalarAsync<string>("SELECT body FROM outbox_events WHERE id = @id", ("@id", cloudEvent.Id));
        Assert.Equal(pnr, CloudEvent.Parse(body!).ReadData<BookingConfirmed>().Pnr);
        Assert.Equal("booking-api", CloudEvent.Parse(body!).Source);
    }

    [Fact]
    public async Task Raising_the_same_event_again_saves_nothing_new_and_keeps_the_first_version()
    {
        var pnr = NewPnr();
        var first = await Outbox().RaiseAsync(CloudEventTests.Booking(pnr), pnr, Ct);

        var second = await Outbox().RaiseAsync(CloudEventTests.Booking(pnr) with { TotalAmount = 1m }, pnr, Ct);

        Assert.False(second.IsNew);
        Assert.Equal(first.Event.Id, second.Event.Id);
        Assert.Equal(1, await CountAsync());
        var body = await _db.ScalarAsync<string>("SELECT body FROM outbox_events WHERE id = @id", ("@id", first.Event.Id));
        Assert.Equal(125.5m, CloudEvent.Parse(body!).ReadData<BookingConfirmed>().TotalAmount);
    }

    [Fact]
    public async Task Parallel_raises_for_one_booking_save_one_event()
    {
        var pnr = NewPnr();

        var results = await Task.WhenAll(Enumerable.Range(0, 12)
            .Select(_ => Task.Run(() => Outbox().RaiseAsync(CloudEventTests.Booking(pnr), pnr, Ct))));

        Assert.Single(results, r => r.IsNew);
        Assert.Single(results.Select(r => r.Event.Id).Distinct());
        Assert.Equal(1, await CountAsync());
    }

    [Fact]
    public async Task Event_in_a_rolled_back_transaction_is_not_saved()
    {
        var pnr = NewPnr();
        await using var connection = await _db.OpenConnectionAsync(Ct);
        await using var transaction = await connection.BeginTransactionAsync(Ct);

        await Outbox().RaiseAsync(CloudEventTests.Booking(pnr), pnr, Ct, transaction);
        await transaction.RollbackAsync(Ct);

        Assert.Equal(0, await CountAsync());
    }

    [Fact]
    public async Task Event_in_a_committed_transaction_is_saved()
    {
        var pnr = NewPnr();
        await using var connection = await _db.OpenConnectionAsync(Ct);
        await using var transaction = await connection.BeginTransactionAsync(Ct);

        await Outbox().RaiseAsync(CloudEventTests.Booking(pnr), pnr, Ct, transaction);
        await transaction.CommitAsync(Ct);

        Assert.Equal(1, await CountAsync());
    }

    [Fact]
    public async Task Transaction_that_has_already_ended_is_rejected()
    {
        var pnr = NewPnr();
        await using var connection = await _db.OpenConnectionAsync(Ct);
        await using var transaction = await connection.BeginTransactionAsync(Ct);
        await transaction.CommitAsync(Ct);

        await Assert.ThrowsAsync<ArgumentException>(() => Outbox().RaiseAsync(CloudEventTests.Booking(pnr), pnr, Ct, transaction));
        Assert.Equal(0, await CountAsync());
    }

    [Fact]
    public async Task Delayed_event_is_saved_with_a_later_due_time()
    {
        var pnr = NewPnr();

        await Outbox().RaiseAsync(CloudEventTests.Booking(pnr), pnr, Ct, delay: TimeSpan.FromMinutes(5));

        Assert.Equal(1, await CountAsync(
            "due_at = next_attempt_at AND TIMESTAMPDIFF(SECOND, created_at, due_at) BETWEEN 299 AND 301"));
    }

    [Fact]
    public async Task Negative_delay_is_rejected()
    {
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            Outbox().RaiseAsync(CloudEventTests.Booking(), "ABC123", Ct, delay: TimeSpan.FromSeconds(-1)));
    }

    [Fact]
    public async Task Raise_fails_with_a_database_error_when_mysql_is_unreachable()
    {
        await using var down = new MySqlDataSource(MySqlFixture.UnreachableConnectionString);

        await Assert.ThrowsAsync<MySqlException>(() => Outbox(down).RaiseAsync(CloudEventTests.Booking(), "ABC123", Ct));
    }

    // --- Publishing ---

    [Fact]
    public async Task Relay_publishes_the_saved_document_to_the_topic_and_marks_it_sent()
    {
        var pnr = NewPnr();
        var (cloudEvent, _) = await Outbox().RaiseAsync(CloudEventTests.Booking(pnr), pnr, Ct);
        var body = await _db.ScalarAsync<string>("SELECT body FROM outbox_events WHERE id = @id", ("@id", cloudEvent.Id));

        await RunRelayAsync(() => Db.WaitUntilAsync(async () => await CountAsync("sent_at IS NOT NULL") == 1,
            TimeSpan.FromSeconds(10), "the event is marked sent"));

        await _sns.Received(1).PublishAsync(
            Arg.Is<PublishRequest>(r => r.TopicArn == TopicArn && r.Message == body), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Failed_publish_is_recorded_and_retried_until_sns_accepts_it()
    {
        var failures = 0;
        _sns.PublishAsync(Arg.Any<PublishRequest>(), Arg.Any<CancellationToken>())
            .Returns(_ => ++failures <= 2
                ? throw new AmazonSimpleNotificationServiceException("SNS is unavailable")
                : Task.FromResult(new PublishResponse()));
        var pnr = NewPnr();
        await Outbox().RaiseAsync(CloudEventTests.Booking(pnr), pnr, Ct);

        await RunRelayAsync(async () =>
        {
            await Db.WaitUntilAsync(async () => await CountAsync("attempts = 1 AND sent_at IS NULL") == 1,
                TimeSpan.FromSeconds(10), "the first failure is recorded");
            Assert.Contains("SNS is unavailable", await _db.ScalarAsync<string>("SELECT last_error FROM outbox_events"));
            Assert.Equal(1, await CountAsync("next_attempt_at > created_at"));

            // Backoff 1 s, then 2 s: the third attempt succeeds.
            await Db.WaitUntilAsync(async () => await CountAsync("sent_at IS NOT NULL") == 1,
                TimeSpan.FromSeconds(15), "the event is published after SNS recovers");
        });

        Assert.Equal(3, await _db.ScalarAsync<int>("SELECT attempts FROM outbox_events"));
        Assert.Null(await _db.ScalarAsync<string>("SELECT last_error FROM outbox_events"));
    }

    [Fact]
    public async Task Relay_skips_published_rows_and_rows_not_yet_due()
    {
        string sent = NewPnr(), notDue = NewPnr();
        await Outbox().RaiseAsync(CloudEventTests.Booking(sent), sent, Ct);
        await Outbox().RaiseAsync(CloudEventTests.Booking(notDue), notDue, Ct);
        await _db.ExecuteAsync("UPDATE outbox_events SET sent_at = UTC_TIMESTAMP(6) WHERE body LIKE @p", ("@p", $"%{sent}%"));
        await _db.ExecuteAsync("UPDATE outbox_events SET next_attempt_at = UTC_TIMESTAMP(6) + INTERVAL 1 HOUR WHERE body LIKE @p", ("@p", $"%{notDue}%"));

        await RunRelayAsync(() => Task.Delay(TimeSpan.FromSeconds(1), Ct));

        await _sns.DidNotReceive().PublishAsync(Arg.Any<PublishRequest>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Delayed_event_is_published_when_due_and_not_before()
    {
        string later = NewPnr(), soon = NewPnr();
        await Outbox().RaiseAsync(CloudEventTests.Booking(later), later, Ct, delay: TimeSpan.FromHours(1));
        var (soonEvent, _) = await Outbox().RaiseAsync(CloudEventTests.Booking(soon), soon, Ct, delay: TimeSpan.FromSeconds(2));
        var started = DateTime.UtcNow;

        await RunRelayAsync(async () =>
        {
            await Task.Delay(TimeSpan.FromSeconds(1), Ct);
            await _sns.DidNotReceive().PublishAsync(Arg.Any<PublishRequest>(), Arg.Any<CancellationToken>());

            await Db.WaitUntilAsync(async () => await CountAsync("sent_at IS NOT NULL") == 1,
                TimeSpan.FromSeconds(15), "the 2-second event is published once due");
        });

        Assert.True(DateTime.UtcNow - started >= TimeSpan.FromSeconds(2));
        await _sns.Received(1).PublishAsync(Arg.Is<PublishRequest>(r => r.Message.Contains(soonEvent.Id)), Arg.Any<CancellationToken>());
        Assert.Equal(1, await CountAsync($"sent_at IS NULL AND body LIKE '%{later}%'"));
    }

    [Fact]
    public async Task Relay_deletes_published_rows_older_than_the_retention_only()
    {
        string old = NewPnr(), recent = NewPnr();
        await Outbox().RaiseAsync(CloudEventTests.Booking(old), old, Ct);
        await Outbox().RaiseAsync(CloudEventTests.Booking(recent), recent, Ct);
        await _db.ExecuteAsync("UPDATE outbox_events SET sent_at = UTC_TIMESTAMP(6) - INTERVAL 8 DAY WHERE body LIKE @p", ("@p", $"%{old}%"));
        await _db.ExecuteAsync("UPDATE outbox_events SET sent_at = UTC_TIMESTAMP(6) - INTERVAL 6 DAY WHERE body LIKE @p", ("@p", $"%{recent}%"));

        await RunRelayAsync(() => Db.WaitUntilAsync(async () => await CountAsync() == 1,
            TimeSpan.FromSeconds(10), "the old row is deleted"));

        Assert.Equal(1, await CountAsync($"body LIKE '%{recent}%'"));
    }
}
