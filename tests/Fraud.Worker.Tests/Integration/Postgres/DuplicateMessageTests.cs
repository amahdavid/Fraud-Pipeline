// The spec's integration test: a duplicate message stores only one alert. Real Postgres stores,
// with each published alert passed straight to the alert sink's handler (no Kafka needed).
using Fraud.Contracts.Models;
using Fraud.Worker.Models;
using Fraud.Worker.Processing;
using Fraud.Worker.Rules;
using Fraud.Worker.Storage;
using Fraud.Worker.Tests.Fakes;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Tests.Integration.Postgres;

[Trait("Category", "Integration")]
public class DuplicateMessageTests(PostgresFixture postgres) : IClassFixture<PostgresFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly string _id = $"tx-{Guid.NewGuid():N}";

    private (TransactionMessageHandler Handler, FakeAlertPublisher Alerts) Build()
    {
        var retry = new RetryPolicy(Options.Create(new RetryOptions()), (_, _) => Task.CompletedTask);
        var sink = new AlertMessageHandler(new AlertStore(postgres.Db), new FakeDeadLetterPublisher(), retry,
            NullLogger<AlertMessageHandler>.Instance);
        var alerts = new FakeAlertPublisher(onPublish: alert => sink.HandleAsync(Messages.Of(alert), Ct));
        var detector = new FraudDetector(new AccountHistoryStore(postgres.Db), Options.Create(new FraudRuleOptions()), TimeProvider.System);
        var handler = new TransactionMessageHandler(detector, new ProcessedTransactionStore(postgres.Db), alerts,
            new FakeDeadLetterPublisher(), retry, TimeProvider.System, NullLogger<TransactionMessageHandler>.Instance);
        return (handler, alerts);
    }

    private Transaction Suspicious() => new(_id, $"acc-{_id}", 15_000m, "CAD", "CA", DateTimeOffset.UtcNow);

    private async Task<long> AlertRows()
    {
        await using var cmd = postgres.Db.CreateCommand("SELECT count(*) FROM alerts WHERE transaction_id = $1");
        cmd.Parameters.AddWithValue(_id);
        return (long)(await cmd.ExecuteScalarAsync(Ct))!;
    }

    [Fact]
    public async Task Duplicate_message_stores_one_alert()
    {
        var (handler, _) = Build();
        var message = Messages.Of(Suspicious());

        var outcomes = new[] { await handler.HandleAsync(message, Ct), await handler.HandleAsync(message, Ct) };

        Assert.Equal([HandleOutcome.Flagged, HandleOutcome.Duplicate], outcomes);
        Assert.Equal(1, await AlertRows());
    }

    [Fact]
    public async Task Replay_after_crash_before_mark_stores_one_alert()
    {
        var (handler, alerts) = Build();
        var message = Messages.Of(Suspicious());

        Assert.Equal(HandleOutcome.Flagged, await handler.HandleAsync(message, Ct));
        // Simulate a crash after the alert was published but before the id was marked processed.
        await using (var unmark = postgres.Db.CreateCommand("DELETE FROM processed_transactions WHERE transaction_id = $1"))
        {
            unmark.Parameters.AddWithValue(_id);
            await unmark.ExecuteNonQueryAsync(Ct);
        }
        Assert.Equal(HandleOutcome.Flagged, await handler.HandleAsync(message, Ct));

        Assert.Equal(2, alerts.Published.Count);
        Assert.Equal(1, await AlertRows());
    }
}
