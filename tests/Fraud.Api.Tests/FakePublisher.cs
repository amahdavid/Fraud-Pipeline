// Stand-in for the Kafka publisher in endpoint tests: records what it was given, or fails on request.
using Fraud.Contracts;

namespace Fraud.Api.Tests;

public sealed class FakePublisher : ITransactionPublisher
{
    private readonly List<Transaction> _published = [];

    public bool Fail { get; set; }

    public IReadOnlyList<Transaction> Published
    {
        get { lock (_published) return _published.ToList(); }
    }

    public Task<PublishResult> PublishAsync(Transaction transaction, CancellationToken cancellationToken)
    {
        if (Fail)
            throw new PublishFailedException("Kafka is unavailable (fake).");

        lock (_published)
        {
            _published.Add(transaction);
            return Task.FromResult(new PublishResult(Partition: 1, Offset: _published.Count - 1));
        }
    }
}
