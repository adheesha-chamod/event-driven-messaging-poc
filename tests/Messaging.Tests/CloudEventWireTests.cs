using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Contracts;
using Messaging.CloudEvents;
using Wolverine;
using Wolverine.AmazonSns;
using Wolverine.AmazonSqs;
using SqsAttribute = Amazon.SQS.Model.MessageAttributeValue;

namespace Messaging.Tests;

/// <summary>How Wolverine envelopes become CloudEvents on SNS/SQS and back.</summary>
public sealed class CloudEventWireTests
{
    private static readonly EventTypes Types = new([typeof(BookingConfirmed), typeof(BookingCancelled)]);
    private readonly CloudEventSerializer _serializer = new(Types, "Booking.Api");
    private readonly CloudEventEnvelopeMapper _mapper = new();

    private Envelope Outgoing(object message)
    {
        var envelope = new Envelope(message) { Id = Guid.CreateVersion7(), Serializer = _serializer };
        envelope.Data = _serializer.Write(envelope);
        return envelope;
    }

    private Envelope Incoming(string body, string? failedAt = null)
    {
        var envelope = new Envelope();
        var attributes = new Dictionary<string, SqsAttribute>();
        if (failedAt is not null)
        {
            attributes["failed-at"] = new SqsAttribute { DataType = "String", StringValue = failedAt };
        }

        ((ISqsEnvelopeMapper)_mapper).ReadEnvelopeData(envelope, body, attributes);
        return envelope;
    }

    [Fact]
    public void Body_is_a_cloudevent_with_the_envelope_id_the_event_type_and_this_service_as_source()
    {
        var envelope = Outgoing(CloudEventTests.Booking("ABC123"));

        var json = JsonNode.Parse(((ISqsEnvelopeMapper)_mapper).BuildMessageBody(envelope))!;

        Assert.Equal("1.0", (string?)json["specversion"]);
        Assert.Equal(envelope.Id.ToString(), (string?)json["id"]);
        Assert.Equal("booking.confirmed.v1", (string?)json["type"]);
        Assert.Equal("Booking.Api", (string?)json["source"]);
        Assert.Equal("ABC123", (string?)json["data"]!["pnr"]);
    }

    [Fact]
    public void No_wolverine_headers_go_on_the_wire()
    {
        var envelope = Outgoing(CloudEventTests.Booking());
        envelope.Headers["x-custom"] = "value";

        Assert.Empty(((ISnsEnvelopeMapper)_mapper).ToAttributes(envelope));
        Assert.Empty(((ISqsEnvelopeMapper)_mapper).ToAttributes(envelope));
    }

    [Fact]
    public void Dead_letter_says_why_in_attributes_without_the_stack_trace()
    {
        var envelope = Outgoing(CloudEventTests.Booking());
        envelope.Headers["exception-type"] = "System.InvalidOperationException";
        envelope.Headers["exception-message"] = "Simulated failure";
        envelope.Headers["exception-stack"] = "at Somewhere()";

        envelope.Headers["failed-at"] = "1796883211701";

        var attributes = ((ISqsEnvelopeMapper)_mapper).ToAttributes(envelope).ToDictionary(a => a.Key, a => a.Value.StringValue);

        Assert.Equal(new Dictionary<string, string>
        {
            ["exception-type"] = "System.InvalidOperationException",
            ["exception-message"] = "Simulated failure",
            ["failed-at"] = "1796883211701"
        }, attributes);
    }

    [Fact]
    public void Envelope_reloaded_from_the_outbox_is_sent_as_saved()
    {
        // After a restart Wolverine reloads the saved body only, without the
        // event object; its own CloudEvents mapper fails on that.
        var saved = Outgoing(CloudEventTests.Booking("RELOAD"));
        var reloaded = new Envelope { Id = saved.Id, MessageType = "booking.confirmed.v1", Data = saved.Data };

        var body = ((ISqsEnvelopeMapper)_mapper).BuildMessageBody(reloaded);

        Assert.Equal(Encoding.UTF8.GetString(saved.Data!), body);
    }

    [Fact]
    public void Received_cloudevent_keeps_its_id_type_and_whole_body()
    {
        var sent = Outgoing(CloudEventTests.Booking("ABC123"));
        var body = Encoding.UTF8.GetString(sent.Data!);

        var received = Incoming(body);

        Assert.Equal(sent.Id, received.Id);
        Assert.Equal("booking.confirmed.v1", received.MessageType);
        Assert.Equal(CloudEventSerializer.MediaType, received.ContentType);
        Assert.Equal(body, Encoding.UTF8.GetString(received.Data!));
        var data = (BookingConfirmed)_serializer.ReadFromData(typeof(BookingConfirmed), received);
        Assert.Equal(CloudEventTests.Booking("ABC123"), data);
    }

    [Fact]
    public void Replayed_dead_letter_gets_its_own_inbox_id_shared_by_copies_of_that_replay()
    {
        // Wolverine records a dead-lettered event as handled, so a replay with
        // the event's own ID would be dropped as a duplicate.
        var sent = Outgoing(CloudEventTests.Booking());
        var body = Encoding.UTF8.GetString(sent.Data!);

        var replay = Incoming(body, failedAt: "1796883211701");

        Assert.NotEqual(sent.Id, replay.Id);
        Assert.Equal(replay.Id, Incoming(body, failedAt: "1796883211701").Id);
        Assert.NotEqual(replay.Id, Incoming(body, failedAt: "1796883299999").Id);
        Assert.Equal(sent.Id.ToString(), CloudEvent.Parse(Encoding.UTF8.GetString(replay.Data!)).Id);
    }

    [Theory]
    [InlineData("not json")]
    [InlineData("{\"hello\":\"world\"}")]
    [InlineData("{\"specversion\":\"1.0\",\"id\":\"1\",\"type\":\"booking.confirmed.v1\",\"source\":\"x\"}")]
    public void Unreadable_body_is_kept_unchanged_and_marked_for_the_dead_letter_queue(string body)
    {
        var received = Incoming(body);

        Assert.Equal(CloudEventEnvelopeMapper.UnreadableType, received.MessageType);
        Assert.NotEqual(Guid.Empty, received.Id);
        // Dead-lettered as it came in, so it can be inspected and replayed.
        Assert.Equal(body, ((ISqsEnvelopeMapper)_mapper).BuildMessageBody(received));
    }

    [Fact]
    public void Data_missing_a_required_field_fails_to_read()
    {
        var body = """
            {"specversion":"1.0","id":"0b1f6d2e-6a4f-4f8e-9a51-3d1c2b7e8f91","type":"booking.cancelled.v1",
             "source":"x","data":{"bookingId":"0b1f6d2e-6a4f-4f8e-9a51-3d1c2b7e8f90","pnr":"ABC123"}}
            """;

        Assert.Throws<JsonException>(() => _serializer.ReadFromData(typeof(BookingCancelled), Incoming(body)));
    }

    [Fact]
    public void Id_that_is_not_a_uuid_becomes_a_stable_guid_per_source()
    {
        CloudEvent Event(string source) => new("order-42", "booking.cancelled.v1", source, default, default);

        Assert.Equal(CloudEventEnvelopeMapper.IdOf(Event("a")), CloudEventEnvelopeMapper.IdOf(Event("a")));
        Assert.NotEqual(CloudEventEnvelopeMapper.IdOf(Event("a")), CloudEventEnvelopeMapper.IdOf(Event("b")));
    }

    [Fact]
    public void Reading_without_a_type_uses_the_cloudevents_type()
    {
        var sent = Outgoing(new BookingCancelled(Guid.NewGuid(), "ABC123", "Customer request", DateTimeOffset.UtcNow));

        Assert.IsType<BookingCancelled>(_serializer.ReadFromData(sent.Data!));
    }

    [Fact]
    public void Two_event_classes_with_one_type_name_are_rejected()
    {
        Assert.Throws<InvalidOperationException>(() => new EventTypes([typeof(BookingConfirmed), typeof(DuplicateName)]));
    }

    [EventType("booking.confirmed.v1")]
    private sealed record DuplicateName(string Pnr);
}
