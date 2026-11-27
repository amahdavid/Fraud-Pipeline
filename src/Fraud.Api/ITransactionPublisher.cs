// The API's view of "send this transaction to Kafka", so the endpoint can be tested without a broker.
using Fraud.Contracts;

namespace Fraud.Api;

public interface ITransactionPublisher
{
    Task<PublishResult> PublishAsync(Transaction transaction, CancellationToken cancellationToken);
}

/// <summary>Where Kafka stored the message.</summary>
public sealed record PublishResult(int Partition, long Offset);

/// <summary>Kafka could not take the message (broker down, timed out, ...).</summary>
public sealed class PublishFailedException(string message, Exception? inner = null) : Exception(message, inner);
