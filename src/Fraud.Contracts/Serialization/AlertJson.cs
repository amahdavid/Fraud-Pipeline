// The one place that decides how an Alert looks on Kafka (written by the detector, read by the sink).
using System.Text.Json;
using Fraud.Contracts.Models;

namespace Fraud.Contracts.Serialization;

public static class AlertJson
{
    public static string Serialize(Alert alert) =>
        JsonSerializer.Serialize(alert, TransactionJson.Options);

    /// <summary>Throws <see cref="JsonException"/> if the value isn't a readable Alert.</summary>
    public static Alert Deserialize(string json) =>
        JsonSerializer.Deserialize<Alert>(json, TransactionJson.Options)
        ?? throw new JsonException("Expected an alert, got null.");
}
