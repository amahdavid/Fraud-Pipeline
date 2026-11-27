// Unit tests for FraudDetector: history lookup → rules → record, and the alert it returns.
using Fraud.Contracts.Models;
using Fraud.Worker.Rules;
using Fraud.Worker.Tests.Fakes;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Tests.Unit;

public class FraudDetectorTests
{
    private static readonly DateTimeOffset Start = DateTimeOffset.Parse("2026-11-27T12:00:00Z");
    private static readonly DateTimeOffset Now = DateTimeOffset.Parse("2026-11-27T12:05:00Z");

    private readonly FakeHistoryStore _history = new();
    private readonly FraudDetector _detector;
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public FraudDetectorTests() =>
        _detector = new FraudDetector(_history, Options.Create(new FraudRuleOptions()), new FixedClock(Now));

    private static Transaction Tx(string id, DateTimeOffset at, decimal amount = 25m, string country = "CA") =>
        new(id, "acc-1", amount, "CAD", country, at);

    [Fact]
    public async Task ProcessAsync_normal_transaction_returns_null_and_records_it()
    {
        Assert.Null(await _detector.ProcessAsync(Tx("tx-1", Start), Ct));
        Assert.Single(_history.Recorded);
    }

    [Fact]
    public async Task ProcessAsync_high_amount_returns_alert_with_rule_and_time()
    {
        var tx = Tx("tx-1", Start, amount: 15_000m);

        var alert = await _detector.ProcessAsync(tx, Ct);

        Assert.NotNull(alert);
        Assert.Equal([RuleNames.HighAmount], alert.Rules);
        Assert.Equal(Now, alert.DetectedAt);
        Assert.Equal(
            (tx.Id, tx.AccountId, tx.Amount, tx.Currency, tx.Country, tx.Timestamp),
            (alert.TransactionId, alert.AccountId, alert.Amount, alert.Currency, alert.Country, alert.Timestamp));
    }

    [Fact]
    public async Task ProcessAsync_sixth_transaction_in_two_minutes_returns_Velocity()
    {
        var alerts = new List<Alert?>();
        for (var i = 0; i < 6; i++)
            alerts.Add(await _detector.ProcessAsync(Tx($"tx-{i}", Start + TimeSpan.FromSeconds(10 * i)), Ct));

        Assert.All(alerts.Take(5), Assert.Null);
        Assert.Equal([RuleNames.Velocity], alerts[5]!.Rules);
    }

    [Fact]
    public async Task ProcessAsync_country_change_uses_recorded_history()
    {
        Assert.Null(await _detector.ProcessAsync(Tx("tx-1", Start, country: "CA"), Ct));

        var alert = await _detector.ProcessAsync(Tx("tx-2", Start + TimeSpan.FromMinutes(10), country: "GB"), Ct);

        Assert.Equal([RuleNames.CountryChange], alert!.Rules);
    }

    [Fact]
    public async Task ProcessAsync_replayed_transaction_does_not_count_itself()
    {
        var tx = Tx("tx-1", Start, country: "GB");

        Assert.Null(await _detector.ProcessAsync(tx, Ct));
        Assert.Null(await _detector.ProcessAsync(tx, Ct));
    }
}
