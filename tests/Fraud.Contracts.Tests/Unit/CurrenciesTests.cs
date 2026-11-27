// Unit tests for the fixed currency table used to compare amounts in CAD.
using Fraud.Contracts;

namespace Fraud.Contracts.Tests.Unit;

public class CurrenciesTests
{
    [Theory]
    [InlineData(100, "CAD", 100)]
    [InlineData(100, "USD", 140)]
    [InlineData(15_000, "JPY", 142.5)]
    public void TryConvertToBase_converts_known_currencies(decimal amount, string currency, decimal expected)
    {
        Assert.True(Currencies.TryConvertToBase(amount, currency, out var cad));
        Assert.Equal(expected, cad);
    }

    [Fact]
    public void TryConvertToBase_rejects_unknown_currency() =>
        Assert.False(Currencies.TryConvertToBase(100m, "XYZ", out _));

    [Fact]
    public void Supported_lists_the_five_currencies() =>
        Assert.Equal(["CAD", "EUR", "GBP", "JPY", "USD"], Currencies.Supported.Order().ToArray());
}
