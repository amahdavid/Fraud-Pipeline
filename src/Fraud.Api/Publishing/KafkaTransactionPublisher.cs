// Publishes transactions to the `transactions` topic as JSON, keyed by account id.
using Confluent.Kafka;
using Fraud.Api.Models;
using Fraud.Contracts.Models;
using Fraud.Contracts.Serialization;
using Fraud.Contracts;

namespace Fraud.Api.Publishing;

public sealed class KafkaTransactionPublisher(
    IProducer<string, string> producer,
    ILogger<KafkaTransactionPublisher> logger) : ITransactionPublisher
{
    public static IProducer<string, string> BuildProducer(KafkaOptions options) =>
        new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers,
            // Wait until every in-sync replica has the message before calling it stored.
            Acks = Acks.All,
            // Retries can't write duplicates or reorder messages within a partition.
            EnableIdempotence = true,
            // Give up after 10s instead of librdkafka's default 5 minutes, so a dead
            // broker turns into a quick 503 rather than a hung request.
            MessageTimeoutMs = 10_000,
        }).Build();

    public async Task<PublishResult> PublishAsync(Transaction transaction, CancellationToken cancellationToken)
    {
        var message = new Message<string, string>
        {
            // Same key -> same partition, so one account's transactions stay in order.
            Key = transaction.AccountId,
            Value = TransactionJson.Serialize(transaction),
        };

        try
        {
            var delivery = await producer.ProduceAsync(Topics.Transactions, message, cancellationToken);
            logger.LogInformation(
                "Published {TransactionId} to {Topic} partition {Partition} offset {Offset}",
                transaction.Id, delivery.Topic, delivery.Partition.Value, delivery.Offset.Value);
            return new PublishResult(delivery.Partition.Value, delivery.Offset.Value);
        }
        catch (KafkaException ex)
        {
            // ProduceException<,> derives from KafkaException, so this covers both.
            logger.LogError(ex, "Could not publish {TransactionId}: {Reason}", transaction.Id, ex.Error.Reason);
            throw new PublishFailedException($"Kafka did not accept transaction {transaction.Id}: {ex.Error.Reason}", ex);
        }
    }
}
