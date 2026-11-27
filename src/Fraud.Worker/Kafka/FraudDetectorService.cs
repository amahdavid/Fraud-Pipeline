// Consumer group `fraud-detector`: reads transactions and hands each one to TransactionMessageHandler.
using Confluent.Kafka;
using Fraud.Contracts;
using Fraud.Worker.Processing;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Kafka;

public sealed class FraudDetectorService(
    TransactionMessageHandler handler,
    IOptions<KafkaOptions> kafka,
    ILogger<FraudDetectorService> logger) : ConsumerService(kafka, logger)
{
    protected override string Topic => Topics.Transactions;
    protected override string GroupId => "fraud-detector";

    protected override async Task HandleAsync(ConsumeResult<string, string> message, CancellationToken ct)
    {
        var outcome = await handler.HandleAsync(message, ct);
        Logger.LogInformation("{Outcome} partition {Partition} offset {Offset}", outcome, message.Partition.Value, message.Offset.Value);
    }
}
