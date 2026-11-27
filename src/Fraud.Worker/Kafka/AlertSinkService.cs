// Consumer group `alert-store`: reads alerts and hands each one to AlertMessageHandler.
using Confluent.Kafka;
using Fraud.Contracts;
using Fraud.Worker.Processing;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Kafka;

public sealed class AlertSinkService(
    AlertMessageHandler handler,
    IOptions<KafkaOptions> kafka,
    ILogger<AlertSinkService> logger) : ConsumerService(kafka, logger)
{
    protected override string Topic => Topics.Alerts;
    protected override string GroupId => "alert-store";

    protected override Task HandleAsync(ConsumeResult<string, string> message, CancellationToken ct) =>
        handler.HandleAsync(message, ct);
}
