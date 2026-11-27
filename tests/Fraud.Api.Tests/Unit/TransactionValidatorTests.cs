// Unit tests for TransactionValidator: which requests are accepted and how they are normalised.
using Fraud.Api.Models;
using Fraud.Api.Validation;
using Fraud.Contracts.Models;

namespace Fraud.Api.Tests.Unit;

public class TransactionValidatorTests
{
    private static readonly DateTimeOffset At = DateTimeOffset.Parse("2026-11-27T12:00:00Z");

    private static CreateTransactionRequest Valid() => new("tx-1", "acc-1", 125.50m, "CAD", "CA", At);

    [Fact]
    public void Validate_accepts_a_valid_request()
    {
        var outcome = TransactionValidator.Validate(Valid());

        Assert.True(outcome.IsValid);
        Assert.Equal(new Transaction("tx-1", "acc-1", 125.50m, "CAD", "CA", At), outcome.Transaction);
    }

    [Fact]
    public void Validate_normalises_currency_and_country_to_upper_case()
    {
        var outcome = TransactionValidator.Validate(Valid() with { Currency = " cad ", Country = "ca" });

        Assert.True(outcome.IsValid);
        Assert.Equal("CAD", outcome.Transaction!.Currency);
        Assert.Equal("CA", outcome.Transaction.Country);
    }

    [Fact]
    public void Validate_converts_timestamp_to_UTC()
    {
        var outcome = TransactionValidator.Validate(Valid() with { Timestamp = DateTimeOffset.Parse("2026-11-27T07:00:00-05:00") });

        Assert.Equal(TimeSpan.Zero, outcome.Transaction!.Timestamp.Offset);
        Assert.Equal(At, outcome.Transaction.Timestamp);
    }

    [Fact]
    public void Validate_accepts_supported_currency_in_lower_case()
    {
        var outcome = TransactionValidator.Validate(Valid() with { Currency = "jpy" });

        Assert.True(outcome.IsValid);
        Assert.Equal("JPY", outcome.Transaction!.Currency);
    }

    [Fact]
    public void Validate_unsupported_currency_lists_the_supported_ones()
    {
        var outcome = TransactionValidator.Validate(Valid() with { Currency = "AUD" });

        Assert.Equal(["Currency must be one of CAD, EUR, GBP, JPY, USD."], outcome.Errors["currency"]);
    }

    public static TheoryData<string, CreateTransactionRequest> BadRequests => new()
    {
        { "id", Valid() with { Id = null } },
        { "id", Valid() with { Id = "   " } },
        { "accountId", Valid() with { AccountId = null } },
        { "amount", Valid() with { Amount = null } },
        { "amount", Valid() with { Amount = 0m } },
        { "amount", Valid() with { Amount = -5m } },
        { "currency", Valid() with { Currency = null } },
        { "currency", Valid() with { Currency = "CA" } },
        { "currency", Valid() with { Currency = "CADX" } },
        { "currency", Valid() with { Currency = "C4D" } },
        { "currency", Valid() with { Currency = "AUD" } },
        { "country", Valid() with { Country = null } },
        { "country", Valid() with { Country = "CAN" } },
        { "country", Valid() with { Country = "C1" } },
        { "timestamp", Valid() with { Timestamp = null } },
        { "id", Valid() with { Id = new string('x', 129) } },
        { "accountId", Valid() with { AccountId = new string('a', 129) } },
    };

    [Fact]
    public void Validate_accepts_ids_up_to_128_characters()
    {
        var outcome = TransactionValidator.Validate(Valid() with { Id = new string('x', 128), AccountId = new string('a', 128) });

        Assert.True(outcome.IsValid);
    }

    [Theory]
    [MemberData(nameof(BadRequests))]
    public void Validate_rejects_bad_field(string field, CreateTransactionRequest request)
    {
        var outcome = TransactionValidator.Validate(request);

        Assert.False(outcome.IsValid);
        Assert.True(outcome.Errors.ContainsKey(field), $"expected an error for '{field}'");
        Assert.Null(outcome.Transaction);
    }

    [Fact]
    public void Validate_reports_every_bad_field_at_once()
    {
        var outcome = TransactionValidator.Validate(new CreateTransactionRequest(null, null, null, null, null, null));

        Assert.Equal(
            new[] { "accountId", "amount", "country", "currency", "id", "timestamp" },
            outcome.Errors.Keys.Order().ToArray());
    }
}
