// Unit tests for the three fraud rules: high amount (in CAD), velocity and country change.
using Fraud.Contracts.Models;
using Fraud.Worker.Models;
using Fraud.Worker.Rules;

namespace Fraud.Worker.Tests.Unit;

public class FraudRulesTests
{
    private static readonly FraudRuleOptions Defaults = new();

    private static Transaction Tx(decimal amount, string country = "CA", string currency = "CAD") =>
        new("tx-1", "acc-1", amount, currency, country, DateTimeOffset.Parse("2026-11-27T12:00:00Z"));

    private static IReadOnlyList<string> Evaluate(Transaction tx, AccountHistory history, FraudRuleOptions? options = null) =>
        FraudRules.Evaluate(tx, history, options ?? Defaults);

    [Fact]
    public void Evaluate_normal_transaction_flags_nothing() =>
        Assert.Empty(Evaluate(Tx(125.50m), new AccountHistory(0, "CA")));

    [Fact]
    public void Evaluate_amount_over_threshold_flags_HighAmount() =>
        Assert.Equal([RuleNames.HighAmount], Evaluate(Tx(10_000.01m), new AccountHistory(0, "CA")));

    [Fact]
    public void Evaluate_amount_exactly_at_threshold_is_not_flagged() =>
        Assert.Empty(Evaluate(Tx(10_000.00m), new AccountHistory(0, "CA")));

    [Fact]
    public void Evaluate_sixth_transaction_in_window_flags_Velocity() =>
        Assert.Equal([RuleNames.Velocity], Evaluate(Tx(25m), new AccountHistory(5, "CA")));

    [Fact]
    public void Evaluate_fifth_transaction_in_window_is_not_flagged() =>
        Assert.Empty(Evaluate(Tx(25m), new AccountHistory(4, "CA")));

    [Fact]
    public void Evaluate_country_differs_from_last_seen_flags_CountryChange() =>
        Assert.Equal([RuleNames.CountryChange], Evaluate(Tx(25m, country: "GB"), new AccountHistory(0, "CA")));

    [Fact]
    public void Evaluate_first_transaction_never_flags_country_change() =>
        Assert.Empty(Evaluate(Tx(25m, country: "GB"), new AccountHistory(0, null)));

    [Fact]
    public void Evaluate_reports_every_matching_rule_in_order() =>
        Assert.Equal(
            [RuleNames.HighAmount, RuleNames.Velocity, RuleNames.CountryChange],
            Evaluate(Tx(20_000m, country: "GB"), new AccountHistory(5, "CA")));

    [Fact]
    public void Evaluate_uses_configured_thresholds()
    {
        var options = new FraudRuleOptions { HighAmountThreshold = 100m, VelocityLimit = 2 };

        Assert.Equal(
            [RuleNames.HighAmount, RuleNames.Velocity],
            Evaluate(Tx(150m), new AccountHistory(2, "CA"), options));
    }

    [Theory]
    [InlineData(15_000, "JPY", false)] // ~143 CAD
    [InlineData(8_000, "USD", true)]   // 11,200 CAD
    [InlineData(7_000, "USD", false)]  // 9,800 CAD
    public void Evaluate_converts_to_CAD_before_comparing(decimal amount, string currency, bool flagged)
    {
        var rules = Evaluate(Tx(amount, currency: currency), new AccountHistory(0, "CA"));

        Assert.Equal(flagged, rules.Contains(RuleNames.HighAmount));
    }

    [Fact]
    public void Evaluate_unsupported_currency_skips_only_HighAmount() =>
        Assert.Equal(
            [RuleNames.Velocity, RuleNames.CountryChange],
            Evaluate(Tx(1_000_000m, currency: "XYZ"), new AccountHistory(5, "FR")));
}
