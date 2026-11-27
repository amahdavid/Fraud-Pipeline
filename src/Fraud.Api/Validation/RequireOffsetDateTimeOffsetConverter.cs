// Reads request timestamps only when they say which time zone they're in ("Z" or "+hh:mm").
// Without one, System.Text.Json would use the server's local zone, so the same request
// would mean different instants on the Mac and in Docker.
using System.Text.Json.Serialization;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace Fraud.Api.Validation;

public sealed partial class RequireOffsetDateTimeOffsetConverter : JsonConverter<DateTimeOffset>
{
    [GeneratedRegex(@"(Z|[+-]\d{2}:\d{2})$", RegexOptions.IgnoreCase)]
    private static partial Regex EndsWithOffset();

    public override DateTimeOffset Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        var text = reader.TokenType == JsonTokenType.String ? reader.GetString() : null;
        if (text is null || !EndsWithOffset().IsMatch(text))
            throw new JsonException("Timestamps must include a time zone offset, e.g. 2026-11-27T12:00:00Z.");

        // GetDateTimeOffset enforces ISO 8601.
        return reader.GetDateTimeOffset();
    }

    public override void Write(Utf8JsonWriter writer, DateTimeOffset value, JsonSerializerOptions options) =>
        writer.WriteStringValue(value);
}
