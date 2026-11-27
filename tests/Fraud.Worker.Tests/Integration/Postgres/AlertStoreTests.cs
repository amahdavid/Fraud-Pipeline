// Integration tests for AlertStore: alerts are saved once per transaction id.
using Fraud.Contracts.Models;
using Fraud.Worker.Rules;
using Fraud.Worker.Storage;

namespace Fraud.Worker.Tests.Integration.Postgres;

[Trait("Category", "Integration")]
public class AlertStoreTests(PostgresFixture postgres) : IClassFixture<PostgresFixture>
{
    private readonly AlertStore _store = new(postgres.Db);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static Alert NewAlert() => new(
        $"tx-{Guid.NewGuid():N}", "acc-1", 15000.00m, "CAD", "CA",
        DateTimeOffset.Parse("2026-11-27T12:00:00Z"), [RuleNames.HighAmount], DateTimeOffset.Parse("2026-11-27T12:00:01Z"));

    private async Task<(long Count, string[] Rules, decimal Amount)> ReadBack(string transactionId)
    {
        await using var cmd = postgres.Db.CreateCommand(
            "select count(*) over (), rules, amount from alerts where transaction_id = $1");
        cmd.Parameters.AddWithValue(transactionId);
        await using var reader = await cmd.ExecuteReaderAsync(Ct);
        Assert.True(await reader.ReadAsync(Ct), "alert row not found");
        return (reader.GetInt64(0), reader.GetFieldValue<string[]>(1), reader.GetDecimal(2));
    }

    [Fact]
    public async Task Save_new_alert_returns_true_and_stores_it()
    {
        var alert = NewAlert();

        Assert.True(await _store.SaveAsync(alert, Ct));

        var row = await ReadBack(alert.TransactionId);
        Assert.Equal([RuleNames.HighAmount], row.Rules);
        Assert.Equal(15000.00m, row.Amount);
    }

    [Fact]
    public async Task Save_accepts_non_UTC_offsets()
    {
        var alert = NewAlert() with
        {
            Timestamp = DateTimeOffset.Parse("2026-11-27T07:00:00-05:00"),
            DetectedAt = DateTimeOffset.Parse("2026-11-27T07:00:01-05:00"),
        };

        Assert.True(await _store.SaveAsync(alert, Ct));
    }

    [Fact]
    public async Task Save_same_alert_twice_stores_one_row()
    {
        var alert = NewAlert();

        Assert.True(await _store.SaveAsync(alert, Ct));
        Assert.False(await _store.SaveAsync(alert, Ct));

        Assert.Equal(1, (await ReadBack(alert.TransactionId)).Count);
    }
}
