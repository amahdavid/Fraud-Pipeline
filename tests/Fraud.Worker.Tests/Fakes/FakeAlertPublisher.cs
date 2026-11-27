// Records published alerts (logging "publish:<id>"), and can pass each one on, e.g. to the sink.
using Fraud.Contracts.Models;
using Fraud.Worker.Kafka;

namespace Fraud.Worker.Tests.Fakes;

public sealed class FakeAlertPublisher(CallLog? log = null, Func<Alert, Task>? onPublish = null) : IAlertPublisher
{
    private readonly List<Alert> _published = [];
    public IReadOnlyList<Alert> Published => _published;

    public async Task PublishAsync(Alert alert, CancellationToken ct)
    {
        log?.Add($"publish:{alert.TransactionId}");
        _published.Add(alert);
        if (onPublish is not null) await onPublish(alert);
    }
}
