// A history store that fails its first N calls ("db down"), then behaves like FakeHistoryStore.
using Fraud.Contracts.Models;
using Fraud.Worker.Models;
using Fraud.Worker.Storage;

namespace Fraud.Worker.Tests.Fakes;

public sealed class FlakyHistoryStore(int failures) : IAccountHistoryStore
{
    private readonly FakeHistoryStore _inner = new();
    private int _failuresLeft = failures;
    public IReadOnlyCollection<Transaction> Recorded => _inner.Recorded;

    private void MaybeFail()
    {
        if (_failuresLeft > 0) { _failuresLeft--; throw new InvalidOperationException("db down"); }
    }

    public Task<AccountHistory> GetHistoryAsync(Transaction transaction, TimeSpan window, CancellationToken ct)
    {
        MaybeFail();
        return _inner.GetHistoryAsync(transaction, window, ct);
    }

    public Task RecordAsync(Transaction transaction, CancellationToken ct) => _inner.RecordAsync(transaction, ct);
}
