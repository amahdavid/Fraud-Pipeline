// The one place that decides how a Transaction looks on Kafka, used by the API
// (writing) and the worker (reading) so the two can't drift apart.
using System.Text.Json;
using Fraud.Contracts.Models;

namespace Fraud.Contracts.Serialization;

public static class TransactionJson
{
    /// <summary>camelCase names, case-insensitive reads (System.Text.Json's "web" defaults).</summary>
    public static JsonSerializerOptions Options { get; } = JsonSerializerOptions.Web;

    public static string Serialize(Transaction transaction) =>
        JsonSerializer.Serialize(transaction, Options);

    /// <summary>Throws <see cref="JsonException"/> if the value isn't a readable Transaction.</summary>
    public static Transaction Deserialize(string json) =>
        JsonSerializer.Deserialize<Transaction>(json, Options)
        ?? throw new JsonException("Expected a transaction, got null.");
}
