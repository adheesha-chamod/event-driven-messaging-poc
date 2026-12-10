using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json.Nodes;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Messaging.CloudEvents;
using Messaging.Tests;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;
using NSubstitute;

namespace Booking.Api.Tests;

public sealed class BookingConfirmationTests(PostgresFixture postgres) : IAsyncLifetime
{
    private const string TopicArn = "arn:aws:sns:us-east-1:000000000000:booking-events";
    private NpgsqlDataSource _db = null!;
    private BookingApi _api = null!;
    private HttpClient _client = null!;

    public async ValueTask InitializeAsync()
    {
        _db = await postgres.CreateDatabaseAsync("outbox_events.sql");
        _api = new BookingApi(_db.ConnectionString);
        _client = _api.CreateClient();
    }

    public async ValueTask DisposeAsync()
    {
        _client.Dispose();
        await _api.DisposeAsync();
        await _db.DisposeAsync();
    }

    private static readonly Guid BookingId = Guid.Parse("0b1f6d2e-6a4f-4f8e-9a51-3d1c2b7e8f90");

    private static object Body(
        decimal totalAmount = 125.5m, string? currency = "USD", int passengerCount = 2, long bookingVersion = 1) =>
        new { bookingId = BookingId, bookingVersion, totalAmount, currency, passengerCount };

    private static string NewPnr() => Guid.NewGuid().ToString("N")[..6].ToUpperInvariant();

    private static string NewKey() => Guid.NewGuid().ToString();

    /// <summary>POSTs <paramref name="body"/> as JSON with an Idempotency-Key, a new one unless given.</summary>
    private static Task<HttpResponseMessage> PostAsync(HttpClient client, string url, object body, string? key = "")
    {
        var request = new HttpRequestMessage(HttpMethod.Post, url) { Content = JsonContent.Create(body) };
        if (key is not null)
        {
            request.Headers.Add("Idempotency-Key", key == "" ? NewKey() : key);
        }

        return client.SendAsync(request, TestContext.Current.CancellationToken);
    }

    private Task<HttpResponseMessage> ConfirmAsync(string pnr, object? body = null, string? key = "") =>
        PostAsync(_client, $"/v1/bookings/{pnr}/confirmation", body ?? Body(), key);

    private static async Task<JsonNode> JsonAsync(HttpResponseMessage response) =>
        JsonNode.Parse(await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken))!;

    private Task<long> OutboxCountAsync() => _db.ScalarAsync<long>("SELECT COUNT(*) FROM outbox_events");

    [Fact]
    public async Task Confirming_a_booking_accepts_it_and_saves_one_event()
    {
        var pnr = NewPnr();

        var response = await ConfirmAsync(pnr);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var json = JsonNode.Parse(await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken))!;
        Assert.Equal("booking.confirmed.v1", (string?)json["eventType"]);
        Assert.True((bool)json["isNew"]!);
        var body = await _db.ScalarAsync<string>("SELECT body FROM outbox_events WHERE id = @id", ("@id", (string)json["eventId"]!));
        var data = CloudEvent.Parse(body!).ReadData<Contracts.BookingConfirmed>();
        Assert.Equal((pnr, 1L, 125.5m, 2), (data.Pnr, data.BookingVersion, data.TotalAmount, data.PassengerCount));
    }

    [Fact]
    public async Task Retry_with_the_same_idempotency_key_returns_the_same_event_and_saves_nothing_new()
    {
        var pnr = NewPnr();
        var key = NewKey();
        var first = await JsonAsync(await ConfirmAsync(pnr, key: key));

        var response = await ConfirmAsync(pnr, key: key);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var second = await JsonAsync(response);
        Assert.Equal((string?)first["eventId"], (string?)second["eventId"]);
        Assert.False((bool)second["isNew"]!);
        Assert.Equal(1, await OutboxCountAsync());
    }

    [Fact]
    public async Task Each_new_request_for_the_same_booking_raises_its_own_event()
    {
        var pnr = NewPnr();

        var first = await JsonAsync(await ConfirmAsync(pnr, Body(bookingVersion: 1)));
        var second = await JsonAsync(await ConfirmAsync(pnr, Body(bookingVersion: 2)));

        Assert.True((bool)first["isNew"]! && (bool)second["isNew"]!);
        Assert.NotEqual((string?)first["eventId"], (string?)second["eventId"]);
        Assert.Equal(2, await OutboxCountAsync());
    }

    [Fact]
    public async Task Same_idempotency_key_with_a_different_request_is_refused_with_422()
    {
        var pnr = NewPnr();
        var key = NewKey();
        await ConfirmAsync(pnr, Body(totalAmount: 125.5m), key);

        var response = await ConfirmAsync(pnr, Body(totalAmount: 99m), key);

        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
        Assert.Contains("Idempotency-Key", await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        Assert.Equal(1, await OutboxCountAsync());
    }

    [Fact]
    public async Task Request_without_an_idempotency_key_is_rejected()
    {
        var response = await ConfirmAsync(NewPnr(), key: null);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Contains("Idempotency-Key", await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        Assert.Equal(0, await OutboxCountAsync());
    }

    [Fact]
    public async Task Idempotency_key_longer_than_200_characters_is_rejected()
    {
        var response = await ConfirmAsync(NewPnr(), key: new string('k', 201));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal(0, await OutboxCountAsync());
    }

    [Fact]
    public async Task Parallel_retries_with_one_idempotency_key_raise_one_event()
    {
        var pnr = NewPnr();
        var key = NewKey();

        var responses = await Task.WhenAll(Enumerable.Range(0, 12).Select(_ => ConfirmAsync(pnr, key: key)));

        Assert.All(responses, r => Assert.Equal(HttpStatusCode.Accepted, r.StatusCode));
        var bodies = await Task.WhenAll(responses.Select(r => r.Content.ReadAsStringAsync()));
        Assert.Single(bodies, b => (bool)JsonNode.Parse(b)!["isNew"]!);
        Assert.Equal(1, await OutboxCountAsync());
    }

    [Fact]
    public async Task Currency_is_stored_in_upper_case()
    {
        var pnr = NewPnr();

        await ConfirmAsync(pnr, Body(currency: "omr"));

        var body = await _db.ScalarAsync<string>("SELECT body FROM outbox_events");
        Assert.Equal("OMR", CloudEvent.Parse(body!).ReadData<Contracts.BookingConfirmed>().Currency);
    }

    [Fact]
    public async Task Accepted_event_is_published_to_the_booking_events_topic()
    {
        _api.Sns.FindTopicAsync("booking-events").Returns(new Topic { TopicArn = TopicArn });
        var pnr = NewPnr();

        await ConfirmAsync(pnr);

        await Db.WaitUntilAsync(async () => await _db.ScalarAsync<long>("SELECT COUNT(*) FROM outbox_events WHERE sent_at IS NOT NULL") == 1,
            TimeSpan.FromSeconds(10), "the relay publishes the event");
        await _api.Sns.Received(1).PublishAsync(
            Arg.Is<PublishRequest>(r => r.TopicArn == TopicArn && r.Message.Contains(pnr)), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Booking_is_accepted_even_while_sns_is_down()
    {
        _api.Sns.FindTopicAsync(Arg.Any<string>())
            .Returns(Task.FromException<Topic>(new AmazonSimpleNotificationServiceException("SNS is unavailable")));

        var response = await ConfirmAsync(NewPnr());

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Equal(1, await OutboxCountAsync());
    }

    [Theory]
    [InlineData("abc123")]
    [InlineData("AB12")]
    [InlineData("ABCDEFG")]
    [InlineData("AB-123")]
    public async Task Invalid_pnr_is_rejected(string pnr)
    {
        var response = await ConfirmAsync(pnr);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal(0, await OutboxCountAsync());
    }

    public static TheoryData<string, object> InvalidBodies => new()
    {
        { "zero amount", Body(totalAmount: 0) },
        { "negative amount", Body(totalAmount: -10) },
        { "amount too large", Body(totalAmount: 2_000_000) },
        { "currency too short", Body(currency: "US") },
        { "currency too long", Body(currency: "USDD") },
        { "no currency", Body(currency: null) },
        { "no passengers", Body(passengerCount: 0) },
        { "too many passengers", Body(passengerCount: 10) },
        { "no booking version", new { bookingId = BookingId, totalAmount = 1m, currency = "USD", passengerCount = 1 } },
        { "zero booking version", Body(bookingVersion: 0) }
    };

    [Theory]
    [MemberData(nameof(InvalidBodies))]
    public async Task Invalid_request_body_is_rejected(string reason, object body)
    {
        var response = await ConfirmAsync(NewPnr(), body);

        Assert.True(response.StatusCode == HttpStatusCode.BadRequest, reason);
        Assert.Equal(0, await OutboxCountAsync());
    }

    [Theory]
    [InlineData("")]
    [InlineData("{not json")]
    [InlineData("[]")]
    public async Task Unreadable_request_body_is_rejected(string body)
    {
        var request = new HttpRequestMessage(HttpMethod.Post, $"/v1/bookings/{NewPnr()}/confirmation")
        {
            Content = new StringContent(body, Encoding.UTF8, "application/json"),
            Headers = { { "Idempotency-Key", NewKey() } }
        };

        var response = await _client.SendAsync(request, TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal(0, await OutboxCountAsync());
    }

    [Fact]
    public async Task Booking_is_refused_with_503_when_the_database_is_down()
    {
        await using var api = new BookingApi(PostgresFixture.UnreachableConnectionString);
        using var client = api.CreateClient();

        var response = await PostAsync(client, $"/v1/bookings/{NewPnr()}/confirmation", Body());

        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        Assert.Contains("retry", await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
    }

    /// <summary>The real API, on its own database, with SNS replaced by a stand-in.</summary>
    // --- Other events from the same service ---

    [Fact]
    public async Task Cancelling_a_booking_saves_booking_cancelled_for_the_booking_events_topic()
    {
        var pnr = NewPnr();

        var response = await PostAsync(_client, $"/v1/bookings/{pnr}/cancellation",
            new { bookingId = BookingId, bookingVersion = 3, reason = "Customer request" });

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var json = await JsonAsync(response);
        Assert.Equal("booking.cancelled.v1", (string?)json["eventType"]);
        Assert.Equal("booking-events", await _db.ScalarAsync<string>("SELECT topic FROM outbox_events WHERE id = @id", ("@id", (string)json["eventId"]!)));
        var body = await _db.ScalarAsync<string>("SELECT body FROM outbox_events WHERE id = @id", ("@id", (string)json["eventId"]!));
        Assert.Equal(3L, CloudEvent.Parse(body!).ReadData<Contracts.BookingCancelled>().BookingVersion);
    }

    [Fact]
    public async Task Cancellation_without_an_idempotency_key_is_rejected()
    {
        var response = await PostAsync(_client, $"/v1/bookings/{NewPnr()}/cancellation",
            new { bookingId = BookingId, bookingVersion = 3, reason = "Customer request" }, key: null);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal(0, await OutboxCountAsync());
    }

    [Fact]
    public async Task Payment_status_check_is_scheduled_for_after_the_configured_delay()
    {
        var key = NewKey();
        var response = await PostAsync(_client, "/v1/payments/PAY-1001/status-check", new { pnr = "ABC123" }, key);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var json = JsonNode.Parse(await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken))!;
        Assert.Equal("payment.status-check-due.v1", (string?)json["eventType"]);
        Assert.NotNull(json["dueAt"]);
        Assert.Equal(1L, await _db.ScalarAsync<long>(
            "SELECT COUNT(*) FROM outbox_events WHERE id = @id AND topic = 'payment-events' AND sent_at IS NULL " +
            "AND EXTRACT(EPOCH FROM due_at - created_at) BETWEEN 599 AND 601", ("@id", (string)json["eventId"]!)));

        // A retry with the same key schedules nothing new.
        var again = await JsonAsync(await PostAsync(_client, "/v1/payments/PAY-1001/status-check", new { pnr = "ABC123" }, key));
        Assert.False((bool)again["isNew"]!);
        Assert.Equal((string?)json["eventId"], (string?)again["eventId"]);
        Assert.Null(again["dueAt"]);
    }

    private sealed class BookingApi(string connectionString) : WebApplicationFactory<Program>
    {
        public IAmazonSimpleNotificationService Sns { get; } = Substitute.For<IAmazonSimpleNotificationService>();

        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.UseEnvironment("Testing");
            builder.UseSetting("ConnectionStrings:Booking", connectionString);
            builder.UseSetting("Payments:StatusCheckDelay", "00:10:00");
            builder.ConfigureTestServices(services =>
            {
                services.RemoveAll<IAmazonSimpleNotificationService>();
                services.AddSingleton(Sns);
                services.RemoveAll<IAmazonSQS>();
                services.AddSingleton(Substitute.For<IAmazonSQS>());
            });
        }
    }
}
