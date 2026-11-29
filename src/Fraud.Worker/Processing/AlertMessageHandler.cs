// Everything the alert-store group does with one message from `alerts`: read it and save it.
// A transient failure (Postgres down) is never dead-lettered: the handler throws, the consumer
// comes back to the same alert later, and nothing is lost. A permanent failure goes to alerts-dlq.
using System.Text.Json;
using Confluent.Kafka;
using Fraud.Contracts.Models;
using Fraud.Contracts.Serialization;
using Fraud.Worker.Kafka;
using Fraud.Worker.Models;
using Fraud.Worker.Storage;
using Fraud.Worker.Validation;

namespace Fraud.Worker.Processing;

public sealed class AlertMessageHandler(
    IAlertStore store,
    IDeadLetterPublisher deadLetters,
    RetryPolicy retry,
    ILogger<AlertMessageHandler> logger)
{
    public async Task<HandleOutcome> HandleAsync(ConsumeResult<string, string> message, CancellationToken ct)
    {
        Alert alert;
        try
        {
            alert = message.Message.Value is null
                ? throw new JsonException("empty message")
                : AlertJson.Deserialize(message.Message.Value);
        }
        catch (JsonException ex)
        {
            await deadLetters.PublishAsync(message, DeadLetterReason.Unreadable, ex.Message, 0, ct);
            logger.LogWarning("Dead-lettered unreadable alert from partition {Partition} offset {Offset}: {Error}",
                message.Partition.Value, message.Offset.Value, ex.Message);
            return HandleOutcome.DeadLettered;
        }

        if (IncomingAlertValidator.Validate(alert) is { } problem)
        {
            await deadLetters.PublishAsync(message, DeadLetterReason.Invalid, problem, 0, ct);
            logger.LogWarning("Dead-lettered invalid alert from partition {Partition} offset {Offset}: {Error}",
                message.Partition.Value, message.Offset.Value, problem);
            return HandleOutcome.DeadLettered;
        }

        var isNew = false;
        var result = await retry.ExecuteAsync(async token => isNew = await store.SaveAsync(alert, token), ct);

        if (result.Succeeded)
        {
            logger.LogInformation(isNew ? "Stored alert {TransactionId}" : "Alert {TransactionId} already stored", alert.TransactionId);
            return HandleOutcome.Processed;
        }

        if (TransientErrors.IsTransient(result.LastError))
            throw new InvalidOperationException($"Could not store alert {alert.TransactionId} yet; will retry.", result.LastError);

        await deadLetters.PublishAsync(message, DeadLetterReason.ProcessingFailed, result.LastError?.Message ?? "unknown error", result.Attempts, ct);
        logger.LogWarning("Dead-lettered alert {TransactionId}: {Error}", alert.TransactionId, result.LastError?.Message);
        return HandleOutcome.DeadLettered;
    }
}
