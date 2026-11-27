// Consumer group `fraud-detector`: reads transactions, runs the rules, publishes alerts.
using System.Text.Json;
using Confluent.Kafka;
using Fraud.Contracts.Models;
using Fraud.Contracts.Serialization;
using Fraud.Contracts;
using Fraud.Worker.Rules;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Kafka;

public sealed class FraudDetectorService(
    FraudDetector detector,
    IAlertPublisher alerts,
    IOptions<KafkaOptions> kafka,
    ILogger<FraudDetectorService> logger) : ConsumerService(kafka, logger)
{
    protected override string Topic => Topics.Transactions;
    protected override string GroupId => "fraud-detector";

    protected override async Task HandleAsync(ConsumeResult<string, string> message, CancellationToken ct)
    {
        Transaction transaction;
        try
        {
            transaction = TransactionJson.Deserialize(message.Message.Value);
        }
        catch (JsonException ex)
        {
            // Milestone 4 sends these to transactions-dlq instead of skipping them.
            Logger.LogWarning(ex, "Skipping unreadable transaction at partition {Partition} offset {Offset}",
                message.Partition.Value, message.Offset.Value);
            return;
        }

        var alert = await detector.ProcessAsync(transaction, ct);
        if (alert is null)
            return;

        await alerts.PublishAsync(alert, ct);
        Logger.LogInformation("Flagged {TransactionId}: {Rules}", alert.TransactionId, string.Join(", ", alert.Rules));
    }
}
