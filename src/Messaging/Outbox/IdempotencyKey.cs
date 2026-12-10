using System.Security.Cryptography;
using System.Text.Json;
using Messaging.CloudEvents;

namespace Messaging.Outbox;

/// <summary>
/// A client's Idempotency-Key and a hash of the request it came with. The
/// outbox saves one event per key and event type: the same key again returns
/// that event, and the same key with a different request is refused
/// (<see cref="IdempotencyKeyReusedException"/>).
/// </summary>
public sealed record IdempotencyKey
{
    public const int MaxLength = 200;

    public string Key { get; }

    /// <summary>SHA-256 of the request, in lower-case hex.</summary>
    public string RequestHash { get; }

    private IdempotencyKey(string key, string requestHash)
    {
        Key = key;
        RequestHash = requestHash;
    }

    /// <param name="key">The client's key, 1 to <see cref="MaxLength"/> characters.</param>
    /// <param name="request">
    /// Everything the client sent that decides the event, such as the route's
    /// PNR and the body. Serialized to JSON and hashed.
    /// </param>
    public static IdempotencyKey For(string key, object request)
    {
        if (string.IsNullOrWhiteSpace(key) || key.Length > MaxLength)
        {
            throw new ArgumentException($"The idempotency key must be 1 to {MaxLength} characters.", nameof(key));
        }

        var json = JsonSerializer.SerializeToUtf8Bytes(request, request.GetType(), CloudEvent.Json);
        return new IdempotencyKey(key, Convert.ToHexStringLower(SHA256.HashData(json)));
    }
}

/// <summary>An idempotency key was sent again with a different request.</summary>
public sealed class IdempotencyKeyReusedException(string key, string eventType)
    : Exception($"Idempotency key '{key}' was already used for a different {eventType} request.")
{
    public string Key { get; } = key;
}
