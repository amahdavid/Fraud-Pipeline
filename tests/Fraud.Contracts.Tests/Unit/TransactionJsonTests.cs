// Pins the wire format of a Transaction on Kafka, shared by the API (writer) and the worker (reader).
using Fraud.Contracts.Models;
using Fraud.Contracts.Serialization;

namespace Fraud.Contracts.Tests.Unit;

public class TransactionJsonTests
{
    private const string Json =
        """{"id":"tx-1","accountId":"acc-1","amount":125.50,"currency":"CAD","country":"CA","timestamp":"2026-11-27T12:00:00+00:00"}""";

    private static readonly Transaction Sample =
        new("tx-1", "acc-1", 125.50m, "CAD", "CA", DateTimeOffset.Parse("2026-11-27T12:00:00Z"));

    [Fact]
    public void Serialize_writes_camelCase_fields_in_a_fixed_shape()
    {
        Assert.Equal(Json, TransactionJson.Serialize(Sample));
    }

    [Fact]
    public void Deserialize_reads_what_Serialize_writes()
    {
        Assert.Equal(Sample, TransactionJson.Deserialize(TransactionJson.Serialize(Sample)));
    }

    [Fact]
    public void Deserialize_keeps_the_timestamp_offset()
    {
        var withOffset = Json.Replace("12:00:00+00:00", "07:00:00-05:00");

        var transaction = TransactionJson.Deserialize(withOffset);

        Assert.Equal(TimeSpan.FromHours(-5), transaction.Timestamp.Offset);
        Assert.Equal(Sample.Timestamp, transaction.Timestamp);
    }

    [Theory]
    [InlineData("{not json")]
    [InlineData("null")]
    public void Deserialize_throws_on_unreadable_input(string value)
    {
        Assert.Throws<System.Text.Json.JsonException>(() => TransactionJson.Deserialize(value));
    }
}
