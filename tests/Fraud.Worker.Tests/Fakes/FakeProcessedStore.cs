// In-memory processed_transactions table; logs "mark:<id>" so tests can check call order.
using Fraud.Worker.Storage;

namespace Fraud.Worker.Tests.Fakes;

public sealed class FakeProcessedStore(CallLog? log = null) : IProcessedTransactionStore
{
    private readonly HashSet<string> _ids = [];
    public IReadOnlyCollection<string> Ids => _ids;

    public Task<bool> IsProcessedAsync(string transactionId, CancellationToken ct) => Task.FromResult(_ids.Contains(transactionId));

    public Task MarkProcessedAsync(string transactionId, DateTimeOffset at, CancellationToken ct)
    {
        log?.Add($"mark:{transactionId}");
        _ids.Add(transactionId);
        return Task.CompletedTask;
    }
}
