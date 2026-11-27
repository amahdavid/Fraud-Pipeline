// In-memory stand-ins for the detector tests: a history store and a clock that never moves.
using Fraud.Contracts;
using Fraud.Worker.Storage;

namespace Fraud.Worker.Tests;

/// <summary>Same semantics as AccountHistoryStore (window, exclude self, last country), in memory.</summary>
public sealed class FakeHistoryStore : IAccountHistoryStore
{
    private readonly Dictionary<string, Transaction> _byId = [];

    public IReadOnlyCollection<Transaction> Recorded => _byId.Values;

    public Task<AccountHistory> GetHistoryAsync(Transaction transaction, TimeSpan window, CancellationToken ct)
    {
        var others = _byId.Values
            .Where(t => t.AccountId == transaction.AccountId && t.Id != transaction.Id)
            .ToList();
        var inWindow = others.Count(t =>
            t.Timestamp >= transaction.Timestamp - window && t.Timestamp <= transaction.Timestamp);
        var lastCountry = others
            .Where(t => t.Timestamp <= transaction.Timestamp)
            .OrderByDescending(t => t.Timestamp)
            .ThenByDescending(t => t.Id, StringComparer.Ordinal)
            .Select(t => t.Country)
            .FirstOrDefault();
        return Task.FromResult(new AccountHistory(inWindow, lastCountry));
    }

    public Task RecordAsync(Transaction transaction, CancellationToken ct)
    {
        _byId.TryAdd(transaction.Id, transaction);
        return Task.CompletedTask;
    }
}

public sealed class FixedClock(DateTimeOffset now) : TimeProvider
{
    public override DateTimeOffset GetUtcNow() => now;
}
