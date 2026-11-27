// The API's view of "send this transaction to Kafka", so the endpoint can be tested without a broker.
using Fraud.Api.Models;
using Fraud.Contracts.Models;

namespace Fraud.Api.Publishing;

public interface ITransactionPublisher
{
    Task<PublishResult> PublishAsync(Transaction transaction, CancellationToken cancellationToken);
}
