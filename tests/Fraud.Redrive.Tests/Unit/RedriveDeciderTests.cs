// Unit tests for RedriveDecider: which dead letters go back, and the headers they go back with.
using System.Text;
using Confluent.Kafka;

namespace Fraud.Redrive.Tests.Unit;

public class RedriveDeciderTests
{
    private static Headers H(params (string Name, string Value)[] headers)
    {
        var result = new Headers();
        foreach (var (name, value) in headers) result.Add(name, Encoding.UTF8.GetBytes(value));
        return result;
    }

    private static Dictionary<string, string> AsDictionary(Headers headers) =>
        headers.ToDictionary(h => h.Key, h => Encoding.UTF8.GetString(h.GetValueBytes()));

    [Fact]
    public void Decide_redrives_processing_failures_to_the_original_topic()
    {
        var decision = RedriveDecider.Decide(H(("dlq-reason", "ProcessingFailed"), ("dlq-original-topic", "transactions")));

        Assert.True(decision.Redrive);
        Assert.Equal("transactions", decision.TargetTopic);
    }

    [Theory]
    [InlineData("Unreadable")]
    [InlineData("Invalid")]
    public void Decide_skips_messages_that_would_fail_again(string reason)
    {
        var decision = RedriveDecider.Decide(H(("dlq-reason", reason), ("dlq-original-topic", "transactions")));

        Assert.False(decision.Redrive);
        Assert.Contains(reason, decision.Reason);
    }

    [Fact]
    public void Decide_skips_without_original_topic() =>
        Assert.False(RedriveDecider.Decide(H(("dlq-reason", "ProcessingFailed"))).Redrive);

    [Fact]
    public void Decide_stops_after_three_redrives()
    {
        var decision = RedriveDecider.Decide(H(
            ("dlq-reason", "ProcessingFailed"), ("dlq-original-topic", "transactions"), ("redrive-count", "3")));

        Assert.False(decision.Redrive);
        Assert.Equal("redriven 3 times already", decision.Reason);
    }

    [Fact]
    public void HeadersForRedrive_drops_dlq_headers_and_counts_the_trip()
    {
        var first = RedriveDecider.HeadersForRedrive(H(("trace-id", "abc"), ("dlq-reason", "ProcessingFailed"), ("dlq-error", "db down")));
        Assert.Equal(new Dictionary<string, string> { ["trace-id"] = "abc", ["redrive-count"] = "1" }, AsDictionary(first));

        var second = RedriveDecider.HeadersForRedrive(H(("trace-id", "abc"), ("redrive-count", "1"), ("dlq-reason", "ProcessingFailed")));
        Assert.Equal(new Dictionary<string, string> { ["trace-id"] = "abc", ["redrive-count"] = "2" }, AsDictionary(second));
    }
}
