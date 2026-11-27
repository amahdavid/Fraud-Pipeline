// Consumer group `alert-store`: reads alerts and saves them to Postgres.
using System.Text.Json;
using Confluent.Kafka;
using Fraud.Contracts.Models;
using Fraud.Contracts.Serialization;
using Fraud.Contracts;
using Fraud.Worker.Storage;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Kafka;

public sealed class AlertSinkService(
    IAlertStore store,
    IOptions<KafkaOptions> kafka,
    ILogger<AlertSinkService> logger) : ConsumerService(kafka, logger)
{
    protected override string Topic => Topics.Alerts;
    protected override string GroupId => "alert-store";

    protected override async Task HandleAsync(ConsumeResult<string, string> message, CancellationToken ct)
    {
        Alert alert;
        try
        {
            alert = AlertJson.Deserialize(message.Message.Value);
        }
        catch (JsonException ex)
        {
            Logger.LogWarning(ex, "Skipping unreadable alert at partition {Partition} offset {Offset}",
                message.Partition.Value, message.Offset.Value);
            return;
        }

        if (await store.SaveAsync(alert, ct))
            Logger.LogInformation("Stored alert {TransactionId}", alert.TransactionId);
        else
            Logger.LogInformation("Alert {TransactionId} already stored", alert.TransactionId);
    }
}
