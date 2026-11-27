// Pins the wire format of an Alert on the `alerts` topic (written by the detector, read by the sink).
using System.Text.Json;
using Fraud.Contracts.Models;
using Fraud.Contracts.Serialization;

namespace Fraud.Contracts.Tests.Unit;

public class AlertJsonTests
{
    private const string Json =
        """{"transactionId":"tx-1","accountId":"acc-1","amount":15000.00,"currency":"CAD","country":"CA","timestamp":"2026-11-27T12:00:00+00:00","rules":["HighAmount"],"detectedAt":"2026-11-27T12:00:01+00:00"}""";

    private static readonly Alert Sample = new(
        "tx-1", "acc-1", 15000.00m, "CAD", "CA",
        DateTimeOffset.Parse("2026-11-27T12:00:00Z"), ["HighAmount"], DateTimeOffset.Parse("2026-11-27T12:00:01Z"));

    [Fact]
    public void Serialize_writes_camelCase_fields_in_a_fixed_shape() =>
        Assert.Equal(Json, AlertJson.Serialize(Sample));

    [Fact]
    public void Deserialize_reads_what_Serialize_writes()
    {
        var alert = AlertJson.Deserialize(AlertJson.Serialize(Sample));

        Assert.Equal(Sample.TransactionId, alert.TransactionId);
        Assert.Equal(Sample.AccountId, alert.AccountId);
        Assert.Equal(Sample.Amount, alert.Amount);
        Assert.Equal(Sample.Currency, alert.Currency);
        Assert.Equal(Sample.Country, alert.Country);
        Assert.Equal(Sample.Timestamp, alert.Timestamp);
        Assert.Equal(Sample.Rules, alert.Rules);
        Assert.Equal(Sample.DetectedAt, alert.DetectedAt);
    }

    [Theory]
    [InlineData("{not json")]
    [InlineData("null")]
    public void Deserialize_throws_on_unreadable_input(string value) =>
        Assert.Throws<JsonException>(() => AlertJson.Deserialize(value));
}
