// Unit tests for IncomingTransactionValidator: what the worker accepts from Kafka (canonical form only).
using Fraud.Contracts.Models;
using Fraud.Worker.Validation;

namespace Fraud.Worker.Tests.Unit;

public class IncomingTransactionValidatorTests
{
    private static readonly Transaction Valid =
        new("tx-1", "acc-1", 25m, "CAD", "CA", DateTimeOffset.Parse("2026-11-27T12:00:00Z"));

    [Fact]
    public void Validate_accepts_a_canonical_transaction() =>
        Assert.Null(IncomingTransactionValidator.Validate(Valid));

    public static TheoryData<string, Transaction> Bad => new()
    {
        { "Id", Valid with { Id = "" } },
        { "Id", Valid with { Id = new string('x', 129) } },
        { "AccountId", Valid with { AccountId = " " } },
        { "Amount", Valid with { Amount = 0m } },
        { "Amount", Valid with { Amount = -1m } },
        { "Currency", Valid with { Currency = "cad" } },
        { "Currency", Valid with { Currency = "AUD" } },
        { "Currency", Valid with { Currency = null! } },
        { "Country", Valid with { Country = "ca" } },
        { "Country", Valid with { Country = "CAN" } },
        { "Country", Valid with { Country = null! } },
        { "Timestamp", Valid with { Timestamp = default } },
    };

    [Theory]
    [MemberData(nameof(Bad))]
    public void Validate_rejects(string reasonContains, Transaction transaction)
    {
        var reason = IncomingTransactionValidator.Validate(transaction);

        Assert.NotNull(reason);
        Assert.Contains(reasonContains, reason);
    }
}
