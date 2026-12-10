using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json.Nodes;
using Booking.Api.Data;
using Contracts;
using Messaging.CloudEvents;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Npgsql;
using Wolverine;
using Wolverine.Tracking;

namespace Booking.Api.Tests;

/// <summary>
/// The real API on its own PostgreSQL database, with Wolverine's outbox. SNS
/// and SQS are switched off (Wolverine's stand-in records what would be sent).
/// </summary>
public sealed class BookingConfirmationTests(PostgresFixture postgres) : IAsyncLifetime
{
    private NpgsqlDataSource _db = null!;
    private BookingApi _api = null!;
    private HttpClient _client = null!;

    public async ValueTask InitializeAsync()
    {
        _db = await postgres.CreateDatabaseAsync(BookingDbContext.CreateTablesSql);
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
        decimal totalAmount = 125.5m, string? currency = "USD", int passengerCount = 2) =>
        new { bookingId = BookingId, totalAmount, currency, passengerCount };

    private static string NewPnr() => Guid.NewGuid().ToString("N")[..6].ToUpperInvariant();

    private static string NewKey() => Guid.NewGuid().ToString();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>POSTs <paramref name="body"/> as JSON with an Idempotency-Key, a new one unless given.</summary>
    private static Task<HttpResponseMessage> PostAsync(HttpClient client, string url, object body, string? key = "")
    {
        var request = new HttpRequestMessage(HttpMethod.Post, url) { Content = JsonContent.Create(body) };
        if (key is not null)
        {
            request.Headers.Add("Idempotency-Key", key == "" ? NewKey() : key);
        }

        return client.SendAsync(request, Ct);
    }

    private Task<HttpResponseMessage> ConfirmAsync(string pnr, object? body = null, string? key = "") =>
        PostAsync(_client, $"/v1/bookings/{pnr}/confirmation", body ?? Body(), key);

    private static async Task<JsonNode> JsonAsync(HttpResponseMessage response) =>
        JsonNode.Parse(await response.Content.ReadAsStringAsync(Ct))!;

    private Task<long> KeyCountAsync() => _db.ScalarAsync<long>("SELECT COUNT(*) FROM idempotency_keys");

    /// <summary>Runs <paramref name="action"/> and returns the events Wolverine sent meanwhile.</summary>
    /// <remarks>
    /// With external transports included, tracking waits for each sent event
    /// to be received, which never happens with SNS switched off; so it
    /// records for a fixed time instead (sends take well under a second).
    /// </remarks>
    private async Task<Envelope[]> SentDuringAsync(Func<Task> action)
    {
        var session = await _api.Services.TrackActivity()
            .IncludeExternalTransports()
            .Timeout(TimeSpan.FromSeconds(3))
            .DoNotAssertOnTimeout()
            .ExecuteAndWaitAsync((IMessageContext _) => action());
        return session.Sent.Envelopes().ToArray();
    }

    private static CloudEvent CloudEventOf(Envelope envelope) => CloudEvent.Parse(Encoding.UTF8.GetString(envelope.Data!));

    [Fact]
    public async Task Confirming_a_booking_publishes_one_cloudevent_to_the_booking_events_topic()
    {
        var pnr = NewPnr();
        HttpResponseMessage response = null!;

        var sent = await SentDuringAsync(async () => response = await ConfirmAsync(pnr));

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var json = await JsonAsync(response);
        Assert.Equal("booking.confirmed.v1", (string?)json["eventType"]);
        Assert.True((bool)json["isNew"]!);

        var envelope = Assert.Single(sent);
        Assert.Equal("sns://booking-events", envelope.Destination!.ToString().TrimEnd('/'));
        var cloudEvent = CloudEventOf(envelope);
        Assert.Equal(("booking.confirmed.v1", "Booking.Api", envelope.Id.ToString()), (cloudEvent.Type, cloudEvent.Source, cloudEvent.Id));
        Assert.Equal(7, Guid.Parse(cloudEvent.Id).Version);
        var data = cloudEvent.ReadData<BookingConfirmed>();
        Assert.Equal((pnr, 125.5m, 2), (data.Pnr, data.TotalAmount, data.PassengerCount));
    }

    [Fact]
    public async Task Retry_with_the_same_idempotency_key_raises_nothing_new()
    {
        var pnr = NewPnr();
        var key = NewKey();
        await SentDuringAsync(() => ConfirmAsync(pnr, key: key));
        HttpResponseMessage response = null!;

        var sent = await SentDuringAsync(async () => response = await ConfirmAsync(pnr, key: key));

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.False((bool)(await JsonAsync(response))["isNew"]!);
        Assert.Empty(sent);
        Assert.Equal(1, await KeyCountAsync());
    }

    [Fact]
    public async Task Each_new_request_for_the_same_booking_raises_its_own_event()
    {
        var pnr = NewPnr();

        var sent = await SentDuringAsync(async () =>
        {
            await ConfirmAsync(pnr);
            await ConfirmAsync(pnr);
        });

        Assert.Equal(2, sent.Select(e => e.Id).Distinct().Count());
    }

    [Fact]
    public async Task Same_idempotency_key_with_a_different_request_is_refused_with_422()
    {
        var pnr = NewPnr();
        var key = NewKey();
        await ConfirmAsync(pnr, Body(totalAmount: 125.5m), key);

        var response = await ConfirmAsync(pnr, Body(totalAmount: 99m), key);

        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
        Assert.Contains("Idempotency-Key", await response.Content.ReadAsStringAsync(Ct));
        Assert.Equal(1, await KeyCountAsync());
    }

    [Fact]
    public async Task Request_without_an_idempotency_key_is_rejected()
    {
        var response = await ConfirmAsync(NewPnr(), key: null);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Contains("Idempotency-Key", await response.Content.ReadAsStringAsync(Ct));
        Assert.Equal(0, await KeyCountAsync());
    }

    [Fact]
    public async Task Idempotency_key_longer_than_200_characters_is_rejected()
    {
        var response = await ConfirmAsync(NewPnr(), key: new string('k', 201));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal(0, await KeyCountAsync());
    }

    [Fact]
    public async Task Parallel_retries_with_one_idempotency_key_raise_one_event()
    {
        var pnr = NewPnr();
        var key = NewKey();
        HttpResponseMessage[] responses = [];

        var sent = await SentDuringAsync(async () =>
            responses = await Task.WhenAll(Enumerable.Range(0, 12).Select(_ => ConfirmAsync(pnr, key: key))));

        Assert.All(responses, r => Assert.Equal(HttpStatusCode.Accepted, r.StatusCode));
        var bodies = await Task.WhenAll(responses.Select(r => r.Content.ReadAsStringAsync(Ct)));
        Assert.Single(bodies, b => (bool)JsonNode.Parse(b)!["isNew"]!);
        Assert.Single(sent);
        Assert.Equal(0L, await _db.ScalarAsync<long>("SELECT COUNT(*) FROM wolverine.wolverine_outgoing_envelopes"));
    }

    [Fact]
    public async Task Currency_is_published_in_upper_case()
    {
        var sent = await SentDuringAsync(() => ConfirmAsync(NewPnr(), Body(currency: "omr")));

        Assert.Equal("OMR", CloudEventOf(Assert.Single(sent)).ReadData<BookingConfirmed>().Currency);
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
        Assert.Equal(0, await KeyCountAsync());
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
        { "too many passengers", Body(passengerCount: 10) }
    };

    [Theory]
    [MemberData(nameof(InvalidBodies))]
    public async Task Invalid_request_body_is_rejected(string reason, object body)
    {
        var response = await ConfirmAsync(NewPnr(), body);

        Assert.True(response.StatusCode == HttpStatusCode.BadRequest, reason);
        Assert.Equal(0, await KeyCountAsync());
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

        var response = await _client.SendAsync(request, Ct);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal(0, await KeyCountAsync());
    }

    [Fact]
    public async Task Booking_is_refused_with_503_when_the_database_is_unavailable()
    {
        // The API is up; then its database stops taking connections.
        var name = new NpgsqlConnectionStringBuilder(_db.ConnectionString).Database!;
        await using var admin = await postgres.CreateDatabaseAsync();
        await admin.ExecuteAsync($"ALTER DATABASE {name} ALLOW_CONNECTIONS false");
        await admin.ExecuteAsync("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = @name", ("@name", name));
        NpgsqlConnection.ClearAllPools();

        try
        {
            var response = await ConfirmAsync(NewPnr());

            Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
            Assert.Contains("retry", await response.Content.ReadAsStringAsync(Ct));
        }
        finally
        {
            await admin.ExecuteAsync($"ALTER DATABASE {name} ALLOW_CONNECTIONS true");
        }
    }

    // --- Other events from the same service ---

    [Fact]
    public async Task Cancelling_a_booking_publishes_booking_cancelled_to_the_booking_events_topic()
    {
        var pnr = NewPnr();
        HttpResponseMessage response = null!;

        var sent = await SentDuringAsync(async () => response = await PostAsync(_client,
            $"/v1/bookings/{pnr}/cancellation", new { bookingId = BookingId, reason = "Customer request" }));

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Equal("booking.cancelled.v1", (string?)(await JsonAsync(response))["eventType"]);
        var envelope = Assert.Single(sent);
        Assert.Equal("sns://booking-events", envelope.Destination!.ToString().TrimEnd('/'));
        Assert.Equal(pnr, CloudEventOf(envelope).ReadData<BookingCancelled>().Pnr);
    }

    [Fact]
    public async Task Cancellation_without_an_idempotency_key_is_rejected()
    {
        var response = await PostAsync(_client, $"/v1/bookings/{NewPnr()}/cancellation",
            new { bookingId = BookingId, reason = "Customer request" }, key: null);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal(0, await KeyCountAsync());
    }

    [Fact]
    public async Task Payment_status_check_is_scheduled_in_the_database_for_after_the_configured_delay()
    {
        var key = NewKey();
        var response = await PostAsync(_client, "/v1/payments/PAY-1001/status-check", new { pnr = "ABC123" }, key);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var json = await JsonAsync(response);
        Assert.Equal("payment.status-check-due.v1", (string?)json["eventType"]);
        Assert.NotNull(json["dueAt"]);
        // Wolverine keeps the scheduled event in its own table until it is due,
        // wrapped as a "scheduled-envelope" because it is sent to SNS when due.
        Assert.Equal(1L, await _db.ScalarAsync<long>(
            "SELECT COUNT(*) FROM wolverine.wolverine_incoming_envelopes WHERE status = 'Scheduled' " +
            "AND message_type = 'scheduled-envelope' " +
            "AND position(convert_to('payment.status-check-due.v1', 'UTF8') in body) > 0 " +
            "AND execution_time BETWEEN now() + interval '590 seconds' AND now() + interval '601 seconds'"));

        // A retry with the same key schedules nothing new.
        var again = await JsonAsync(await PostAsync(_client, "/v1/payments/PAY-1001/status-check", new { pnr = "ABC123" }, key));
        Assert.False((bool)again["isNew"]!);
        Assert.Null(again["dueAt"]);
        Assert.Equal(1L, await _db.ScalarAsync<long>("SELECT COUNT(*) FROM wolverine.wolverine_incoming_envelopes WHERE status = 'Scheduled'"));
    }

    private sealed class BookingApi(string connectionString) : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.UseEnvironment("Testing");
            builder.UseSetting("ConnectionStrings:Booking", connectionString);
            builder.UseSetting("Payments:StatusCheckDelay", "00:10:00");
            builder.ConfigureTestServices(services => services.DisableAllExternalWolverineTransports());
        }
    }
}
