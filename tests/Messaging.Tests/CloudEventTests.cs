using System.Text.Json;
using System.Text.Json.Nodes;
using Contracts;
using Messaging.CloudEvents;

namespace Messaging.Tests;

public sealed class CloudEventTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 9, 10, 30, 0, TimeSpan.Zero);

    internal static BookingConfirmed Booking(string pnr = "ABC123") =>
        new(Guid.Parse("0b1f6d2e-6a4f-4f8e-9a51-3d1c2b7e8f90"), pnr, 1, 125.5m, "USD", 2, Now);

    [Fact]
    public void Id_is_a_uuid_v7_carrying_the_event_time()
    {
        var id = Guid.Parse(CloudEvent.Create(Booking(), "test", Now).Id);

        Assert.Equal(7, id.Version);
        // A UUIDv7 starts with the Unix time in milliseconds (RFC 9562).
        var bytes = id.ToByteArray(bigEndian: true);
        var milliseconds = bytes[..6].Aggregate(0L, (value, b) => (value << 8) | b);
        Assert.Equal(Now.ToUnixTimeMilliseconds(), milliseconds);
    }

    [Fact]
    public void Every_event_gets_its_own_id_even_with_the_same_data()
    {
        var ids = Enumerable.Range(0, 100).Select(_ => CloudEvent.Create(Booking(), "test", Now).Id).ToHashSet();

        Assert.Equal(100, ids.Count);
    }

    [Fact]
    public void Type_comes_from_the_event_type_attribute()
    {
        Assert.Equal("booking.confirmed.v1", CloudEvent.TypeOf(typeof(BookingConfirmed)));
        Assert.Equal("booking.confirmed.v1", CloudEvent.Create(Booking(), "test", Now).Type);
    }

    [Fact]
    public void Event_without_type_attribute_is_rejected()
    {
        var error = Assert.Throws<InvalidOperationException>(() => CloudEvent.TypeOf(typeof(UntypedEvent)));
        Assert.Contains("[EventType]", error.Message);
    }

    [Fact]
    public void Json_has_every_cloudevents_attribute_and_camel_case_data()
    {
        var json = JsonNode.Parse(CloudEvent.Create(Booking(), "booking-api", Now).ToJson())!;

        Assert.Equal("1.0", (string?)json["specversion"]);
        Assert.True(Guid.TryParse((string?)json["id"], out _));
        Assert.Equal("booking.confirmed.v1", (string?)json["type"]);
        Assert.Equal("booking-api", (string?)json["source"]);
        Assert.Equal(Now, DateTimeOffset.Parse((string)json["time"]!));
        Assert.Equal("application/json", (string?)json["datacontenttype"]);
        Assert.Equal("ABC123", (string?)json["data"]!["pnr"]);
        Assert.Equal(1, (long)json["data"]!["bookingVersion"]!);
        Assert.Equal(125.5m, (decimal)json["data"]!["totalAmount"]!);
    }

    [Fact]
    public void Round_trip_keeps_every_field()
    {
        var original = CloudEvent.Create(Booking(), "booking-api", Now);

        var parsed = CloudEvent.Parse(original.ToJson());

        Assert.Equal((original.Id, original.Type, original.Source, original.Time), (parsed.Id, parsed.Type, parsed.Source, parsed.Time));
        Assert.Equal(Booking(), parsed.ReadData<BookingConfirmed>());
    }

    [Fact]
    public void Non_ascii_text_survives_the_round_trip()
    {
        var parsed = CloudEvent.Parse(CloudEvent.Create(Booking() with { Currency = "ر.ع" }, "test", Now).ToJson());

        Assert.Equal("ر.ع", parsed.ReadData<BookingConfirmed>().Currency);
    }

    [Fact]
    public void Missing_time_is_allowed()
    {
        var json = Valid();
        json.Remove("time");

        Assert.Equal(default, CloudEvent.Parse(json.ToJsonString()).Time);
    }

    [Theory]
    [InlineData("")]
    [InlineData("not json")]
    [InlineData("{\"specversion\": ")]
    [InlineData("[]")]
    [InlineData("\"text\"")]
    [InlineData("null")]
    public void Malformed_documents_are_rejected(string body)
    {
        Assert.ThrowsAny<JsonException>(() => CloudEvent.Parse(body));
    }

    [Theory]
    [InlineData("specversion")]
    [InlineData("id")]
    [InlineData("type")]
    [InlineData("source")]
    [InlineData("data")]
    public void Missing_required_attribute_is_rejected(string attribute)
    {
        var json = Valid();
        json.Remove(attribute);

        Assert.ThrowsAny<JsonException>(() => CloudEvent.Parse(json.ToJsonString()));
    }

    [Theory]
    [InlineData("specversion", "0.3")]
    [InlineData("id", "")]
    [InlineData("type", "")]
    [InlineData("time", "yesterday")]
    public void Invalid_attribute_value_is_rejected(string attribute, string value)
    {
        var json = Valid();
        json[attribute] = value;

        Assert.ThrowsAny<JsonException>(() => CloudEvent.Parse(json.ToJsonString()));
    }

    [Theory]
    [InlineData("id")]
    [InlineData("time")]
    public void Attribute_of_wrong_json_type_is_rejected(string attribute)
    {
        var json = Valid();
        json[attribute] = 42;

        Assert.ThrowsAny<JsonException>(() => CloudEvent.Parse(json.ToJsonString()));
    }

    [Fact]
    public void Null_data_is_rejected()
    {
        var json = Valid();
        json["data"] = null;

        Assert.ThrowsAny<JsonException>(() => CloudEvent.Parse(json.ToJsonString()));
    }

    [Theory]
    [InlineData("pnr")]
    [InlineData("bookingId")]
    [InlineData("totalAmount")]
    [InlineData("passengerCount")]
    public void Data_missing_a_required_field_is_rejected(string field)
    {
        var json = Valid();
        json["data"]!.AsObject().Remove(field);

        var parsed = CloudEvent.Parse(json.ToJsonString());

        Assert.ThrowsAny<JsonException>(() => parsed.ReadData<BookingConfirmed>());
    }

    [Fact]
    public void Data_with_null_in_a_non_nullable_field_is_rejected()
    {
        var json = Valid();
        json["data"]!["pnr"] = null;

        Assert.ThrowsAny<JsonException>(() => CloudEvent.Parse(json.ToJsonString()).ReadData<BookingConfirmed>());
    }

    [Fact]
    public void Data_with_a_field_of_the_wrong_type_is_rejected()
    {
        var json = Valid();
        json["data"]!["passengerCount"] = "two";

        Assert.ThrowsAny<JsonException>(() => CloudEvent.Parse(json.ToJsonString()).ReadData<BookingConfirmed>());
    }

    [Fact]
    public void Unknown_fields_are_ignored_so_producers_can_add_fields()
    {
        var json = Valid();
        json["data"]!["seatClass"] = "Economy";
        json["traceparent"] = "00-abc";

        Assert.Equal(Booking(), CloudEvent.Parse(json.ToJsonString()).ReadData<BookingConfirmed>());
    }

    private static JsonObject Valid() =>
        JsonNode.Parse(CloudEvent.Create(Booking(), "test", Now).ToJson())!.AsObject();

    private sealed record UntypedEvent(string Name);
}
