// Where Kafka stored a published transaction.
namespace Fraud.Api.Models;

public sealed record PublishResult(int Partition, long Offset);
