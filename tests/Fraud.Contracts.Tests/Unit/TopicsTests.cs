// Unit tests for Topics.DeadLetterFor: each topic's dead letters go to "<topic>-dlq".
namespace Fraud.Contracts.Tests.Unit;

public class TopicsTests
{
    [Theory]
    [InlineData("transactions", "transactions-dlq")]
    [InlineData("alerts", "alerts-dlq")]
    public void DeadLetterFor_maps_each_topic_to_its_dlq(string topic, string dlq) =>
        Assert.Equal(dlq, Topics.DeadLetterFor(topic));

    [Fact]
    public void DeadLetterFor_rejects_unknown_topics() =>
        Assert.Throws<ArgumentException>(() => Topics.DeadLetterFor("payments"));
}
