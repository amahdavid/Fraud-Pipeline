// Everything the fraud-detector group does with one message from `transactions`:
// read it, check it, skip it if already done, run the rules with retries, publish any alert,
// mark it done — or send it to transactions-dlq if any of that can't succeed.
using System.Text.Json;
using Confluent.Kafka;
using Fraud.Contracts.Models;
using Fraud.Contracts.Serialization;
using Fraud.Worker.Kafka;
using Fraud.Worker.Models;
using Fraud.Worker.Rules;
using Fraud.Worker.Storage;
using Fraud.Worker.Validation;

namespace Fraud.Worker.Processing;

public sealed class TransactionMessageHandler(
    FraudDetector detector,
    IProcessedTransactionStore processed,
    IAlertPublisher alerts,
    IDeadLetterPublisher deadLetters,
    RetryPolicy retry,
    TimeProvider clock,
    ILogger<TransactionMessageHandler> logger)
{
    /// <summary>Returns once the message is finished with. Throws only if it couldn't even be dead-lettered.</summary>
    public async Task<HandleOutcome> HandleAsync(ConsumeResult<string, string> message, CancellationToken ct)
    {
        // 1. Unreadable: no point retrying.
        if (message.Message.Value is null)
            return await DeadLetter(message, null, DeadLetterReason.Unreadable, "empty message", 0, ct);

        Transaction transaction;
        try
        {
            transaction = TransactionJson.Deserialize(message.Message.Value);
        }
        catch (JsonException ex)
        {
            return await DeadLetter(message, null, DeadLetterReason.Unreadable, ex.Message, 0, ct);
        }

        // 2. Readable but not something the API would ever have produced: no point retrying either.
        if (IncomingTransactionValidator.Validate(transaction) is { } problem)
            return await DeadLetter(message, transaction.Id, DeadLetterReason.Invalid, problem, 0, ct);

        // 3. The real work, retried as a whole if anything in it fails (e.g. Postgres hiccup).
        var outcome = HandleOutcome.Processed;
        var result = await retry.ExecuteAsync(async token =>
        {
            if (await processed.IsProcessedAsync(transaction.Id, token))
            {
                outcome = HandleOutcome.Duplicate;
                return;
            }

            var alert = await detector.ProcessAsync(transaction, token);
            if (alert is not null)
                await alerts.PublishAsync(alert, token);

            // Marked last: a crash before this line means the message is reprocessed, which is
            // safe (history ignores repeats, the sink stores each alert once).
            await processed.MarkProcessedAsync(transaction.Id, clock.GetUtcNow(), token);
            outcome = alert is null ? HandleOutcome.Processed : HandleOutcome.Flagged;
        }, ct);

        if (result.Succeeded)
        {
            if (outcome == HandleOutcome.Duplicate)
                logger.LogInformation("Skipping duplicate {TransactionId}", transaction.Id);
            return outcome;
        }

        // 4. Every attempt failed.
        return await DeadLetter(message, transaction.Id, DeadLetterReason.ProcessingFailed,
            result.LastError?.Message ?? "unknown error", result.Attempts, ct);
    }

    private async Task<HandleOutcome> DeadLetter(
        ConsumeResult<string, string> message, string? transactionId, DeadLetterReason reason, string error, int attempts, CancellationToken ct)
    {
        await deadLetters.PublishAsync(message, reason, error, attempts, ct); // throws if Kafka refuses: caller won't commit
        logger.LogWarning("Dead-lettered {What} from partition {Partition} offset {Offset}: {Reason} {Error}",
            transactionId ?? "message", message.Partition.Value, message.Offset.Value, reason, error);
        return HandleOutcome.DeadLettered;
    }
}
