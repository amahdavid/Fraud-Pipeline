// In-memory alerts table for the sink tests; can be told to throw a given exception on every save.
using Fraud.Contracts.Models;
using Fraud.Worker.Storage;

namespace Fraud.Worker.Tests.Fakes;

public sealed class FakeAlertStore : IAlertStore
{
    private readonly Dictionary<string, Alert> _alerts = [];
    public IReadOnlyDictionary<string, Alert> Alerts => _alerts;
    public Exception? Throw { get; set; }
    public int Calls { get; private set; }

    public Task<bool> SaveAsync(Alert alert, CancellationToken ct)
    {
        Calls++;
        if (Throw is not null) throw Throw;
        return Task.FromResult(_alerts.TryAdd(alert.TransactionId, alert));
    }
}
