// Publishes alerts to the `alerts` topic as JSON, keyed by account id.
using Confluent.Kafka;
using Fraud.Contracts.Models;
using Fraud.Contracts.Serialization;
using Fraud.Contracts;

namespace Fraud.Worker.Kafka;

public interface IAlertPublisher
{
    Task PublishAsync(Alert alert, CancellationToken ct);
}

public sealed class AlertPublisher(IProducer<string, string> producer) : IAlertPublisher
{
    public static IProducer<string, string> BuildProducer(KafkaOptions options) =>
        new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = 10_000,
        }).Build();

    public Task PublishAsync(Alert alert, CancellationToken ct) =>
        producer.ProduceAsync(
            Topics.Alerts,
            new Message<string, string> { Key = alert.AccountId, Value = AlertJson.Serialize(alert) },
            ct);
}
