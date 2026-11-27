// Builds ConsumeResults as if read from Kafka, for handler tests.
using Confluent.Kafka;
using Fraud.Contracts.Models;
using Fraud.Contracts.Serialization;

namespace Fraud.Worker.Tests.Fakes;

public static class Messages
{
    public static ConsumeResult<string, string> On(string topic, string? value, string key = "acc-1") => new()
    {
        Topic = topic,
        Partition = new Partition(1),
        Offset = new Offset(42),
        Message = new Message<string, string> { Key = key, Value = value!, Headers = [] },
    };

    public static ConsumeResult<string, string> Of(Transaction transaction) =>
        On("transactions", TransactionJson.Serialize(transaction), transaction.AccountId);

    public static ConsumeResult<string, string> Of(Alert alert) =>
        On("alerts", AlertJson.Serialize(alert), alert.AccountId);
}
