using System.Text.Json;
using System.Text.Json.Nodes;
using Contracts;

namespace Messaging.Tests;

/// <summary>The JSON rules Wolverine uses for event data (<see cref="EventJson"/>).</summary>
public sealed class EventJsonTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 10, 9, 30, 0, TimeSpan.Zero);

    private static BookingConfirmed Booking() =>
        new(Guid.Parse("3f2a1c9e-0000-4000-8000-000000000001"), "ABC123", 125.5m, "USD", 2, Now);

    private static JsonObject Valid() => JsonSerializer.SerializeToNode(Booking(), EventJson.Options)!.AsObject();

    private static BookingConfirmed Read(JsonNode json) =>
        json.Deserialize<BookingConfirmed>(EventJson.Options)!;

    [Fact]
    public void Fields_are_camel_case_and_text_is_not_escaped()
    {
        var json = JsonSerializer.Serialize(Booking() with { Currency = "ر.ع" }, EventJson.Options);

        Assert.Contains("\"bookingId\":", json);
        Assert.Contains("\"totalAmount\":125.5", json);
        Assert.Contains("ر.ع", json);
    }

    [Fact]
    public void Data_round_trips()
    {
        Assert.Equal(Booking(), Read(Valid()));
    }

    [Theory]
    [InlineData("pnr")]
    [InlineData("bookingId")]
    [InlineData("totalAmount")]
    [InlineData("passengerCount")]
    public void Data_missing_a_required_field_is_rejected(string field)
    {
        var json = Valid();
        json.Remove(field);

        Assert.ThrowsAny<JsonException>(() => Read(json));
    }

    [Fact]
    public void Data_with_null_in_a_non_nullable_field_is_rejected()
    {
        var json = Valid();
        json["pnr"] = null;

        Assert.ThrowsAny<JsonException>(() => Read(json));
    }

    [Fact]
    public void Data_with_a_field_of_the_wrong_type_is_rejected()
    {
        var json = Valid();
        json["passengerCount"] = "two";

        Assert.ThrowsAny<JsonException>(() => Read(json));
    }

    [Fact]
    public void Unknown_fields_are_ignored_so_producers_can_add_fields()
    {
        var json = Valid();
        json["seatClass"] = "Economy";

        Assert.Equal(Booking(), Read(json));
    }
}
