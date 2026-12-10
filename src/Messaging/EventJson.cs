using System.Text.Encodings.Web;
using System.Text.Json;

namespace Messaging;

/// <summary>
/// JSON rules for event data: camelCase; reading fails if a required field (a
/// constructor parameter without a default) is missing or a non-nullable one is
/// null, so a malformed event is rejected instead of handled with empty values.
/// Unknown fields are ignored, so producers can add optional fields.
/// </summary>
public static class EventJson
{
    public static JsonSerializerOptions Options { get; } = Apply(new JsonSerializerOptions());

    /// <summary>Applies the rules to <paramref name="options"/>, such as Wolverine's serializer options.</summary>
    public static JsonSerializerOptions Apply(JsonSerializerOptions options)
    {
        options.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
        options.PropertyNameCaseInsensitive = true;
        options.RespectRequiredConstructorParameters = true;
        options.RespectNullableAnnotations = true;
        options.Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping;
        return options;
    }
}
