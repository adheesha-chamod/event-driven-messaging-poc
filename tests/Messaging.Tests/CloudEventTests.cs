using System.Text.Json;
using System.Text.Json.Nodes;
using Contracts;
using Messaging.CloudEvents;

namespace Messaging.Tests;

public sealed class CloudEventTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 9, 10, 30, 0, TimeSpan.Zero);

    internal static BookingConfirmed Booking(string pnr = "ABC123") =>
        new(Guid.Parse("0b1f6d2e-6a4f-4f8e-9a51-3d1c2b7e8f90"), pnr, 125.5m, "USD", 2, Now);

    [Fact]
    public void Id_is_the_rfc_uuid_v5_of_type_and_key()
    {
        // Expected values computed independently with Python's uuid.uuid5.
        Assert.Equal("1b0f2eaa-2260-5a75-96e6-b4716078843c", CloudEvent.Create(Booking("ABC123"), "ABC123", "test", Now).Id);
        Assert.Equal("927230da-fb2a-5f47-ba78-6d4564db4330", CloudEvent.Create(Booking("XYZ789"), "XYZ789", "test", Now).Id);
    }

    [Fact]
    public void Same_key_gives_same_id_whatever_the_data_or_time()
    {
        var first = CloudEvent.Create(Booking(), "ABC123", "test", Now);
        var second = CloudEvent.Create(Booking() with { TotalAmount = 1m }, "ABC123", "other", Now.AddHours(1));

        Assert.Equal(first.Id, second.Id);
    }

    [Fact]
    public void Different_keys_give_different_ids()
    {
        Assert.NotEqual(
            CloudEvent.Create(Booking(), "ABC123", "test", Now).Id,
            CloudEvent.Create(Booking(), "ABC124", "test", Now).Id);
    }

    [Fact]
    public void Type_comes_from_the_event_type_attribute()
    {
        Assert.Equal("booking.confirmed.v1", CloudEvent.TypeOf(typeof(BookingConfirmed)));
        Assert.Equal("booking.confirmed.v1", CloudEvent.Create(Booking(), "ABC123", "test", Now).Type);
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
        var json = JsonNode.Parse(CloudEvent.Create(Booking(), "ABC123", "booking-api", Now).ToJson())!;

        Assert.Equal("1.0", (string?)json["specversion"]);
        Assert.Equal("1b0f2eaa-2260-5a75-96e6-b4716078843c", (string?)json["id"]);
        Assert.Equal("booking.confirmed.v1", (string?)json["type"]);
        Assert.Equal("booking-api", (string?)json["source"]);
        Assert.Equal(Now, DateTimeOffset.Parse((string)json["time"]!));
        Assert.Equal("application/json", (string?)json["datacontenttype"]);
        Assert.Equal("ABC123", (string?)json["data"]!["pnr"]);
        Assert.Equal(125.5m, (decimal)json["data"]!["totalAmount"]!);
    }

    [Fact]
    public void Round_trip_keeps_every_field()
    {
        var original = CloudEvent.Create(Booking(), "ABC123", "booking-api", Now);

        var parsed = CloudEvent.Parse(original.ToJson());

        Assert.Equal((original.Id, original.Type, original.Source, original.Time), (parsed.Id, parsed.Type, parsed.Source, parsed.Time));
        Assert.Equal(Booking(), parsed.ReadData<BookingConfirmed>());
    }

    [Fact]
    public void Non_ascii_text_survives_the_round_trip()
    {
        var parsed = CloudEvent.Parse(CloudEvent.Create(Booking() with { Currency = "ر.ع" }, "ABC123", "test", Now).ToJson());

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
        JsonNode.Parse(CloudEvent.Create(Booking(), "ABC123", "test", Now).ToJson())!.AsObject();

    private sealed record UntypedEvent(string Name);
}
