// Integration tests for DeadLetterPublisher against the real broker: what lands on <topic>-dlq.
using System.Text;
using Confluent.Kafka;
using Fraud.Contracts;
using Fraud.Worker.Kafka;
using Fraud.Worker.Models;

namespace Fraud.Worker.Tests.Integration.Kafka;

[Trait("Category", "Integration")]
public class DeadLetterPublisherTests
{
    private const string Broker = "127.0.0.1:9092";
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static ConsumeResult<string, string> Original(string topic, string? value, Headers? headers = null) => new()
    {
        Topic = topic,
        Partition = new Partition(2),
        Offset = new Offset(1234),
        Message = new Message<string, string> { Key = $"key-{Guid.NewGuid():N}", Value = value!, Headers = headers ?? [] },
    };

    private static string? Header(Message<string, string> m, string name) =>
        m.Headers.TryGetLastBytes(name, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;

    /// <summary>Publishes through a real DeadLetterPublisher and reads the message back from the DLQ.</summary>
    private static async Task<Message<string, string>> PublishAndRead(
        ConsumeResult<string, string> original, DeadLetterReason reason, string error, int attempts)
    {
        var dlq = Topics.DeadLetterFor(original.Topic);
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = Broker, GroupId = $"test-dlq-{Guid.NewGuid():N}", EnableAutoCommit = false,
        }).Build();
        var tp = new TopicPartition(dlq, 0);
        var end = consumer.QueryWatermarkOffsets(tp, TimeSpan.FromSeconds(10)).High;

        using var producer = AlertPublisher.BuildProducer(new KafkaOptions { BootstrapServers = Broker });
        await new DeadLetterPublisher(producer, TimeProvider.System).PublishAsync(original, reason, error, attempts, Ct);

        consumer.Assign(new TopicPartitionOffset(tp, end));
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (DateTime.UtcNow < deadline)
        {
            var result = consumer.Consume(TimeSpan.FromSeconds(1));
            if (result?.Message.Key == original.Message.Key)
                return result.Message;
        }
        throw new Xunit.Sdk.XunitException($"message {original.Message.Key} not found on {dlq}");
    }

    [Fact]
    public async Task Publish_copies_key_value_and_original_headers()
    {
        var original = Original(Topics.Transactions, "{\"id\":\"x\"}", [new Header("trace-id", "abc"u8.ToArray())]);

        var dead = await PublishAndRead(original, DeadLetterReason.ProcessingFailed, "db down", 3);

        Assert.Equal(original.Message.Value, dead.Value);
        Assert.Equal("abc", Header(dead, "trace-id"));
    }

    [Fact]
    public async Task Publish_adds_reason_error_and_origin_headers()
    {
        var original = Original(Topics.Transactions, "{\"id\":\"x\"}");

        var dead = await PublishAndRead(original, DeadLetterReason.ProcessingFailed, "db down", 3);

        Assert.Equal("ProcessingFailed", Header(dead, "dlq-reason"));
        Assert.Equal("db down", Header(dead, "dlq-error"));
        Assert.Equal("3", Header(dead, "dlq-attempts"));
        Assert.Equal("transactions", Header(dead, "dlq-original-topic"));
        Assert.Equal("2", Header(dead, "dlq-original-partition"));
        Assert.Equal("1234", Header(dead, "dlq-original-offset"));
        Assert.True(DateTimeOffset.TryParse(Header(dead, "dlq-failed-at"), out _));
    }

    [Fact]
    public async Task Publish_keeps_a_null_value()
    {
        var dead = await PublishAndRead(Original(Topics.Transactions, null), DeadLetterReason.Unreadable, "empty message", 0);

        Assert.Null(dead.Value);
        Assert.Equal("Unreadable", Header(dead, "dlq-reason"));
    }

    [Fact]
    public async Task Publish_routes_an_alert_to_alerts_dlq()
    {
        var dead = await PublishAndRead(Original(Topics.Alerts, "{x"), DeadLetterReason.Unreadable, "bad json", 0);

        Assert.Equal("alerts", Header(dead, "dlq-original-topic"));
    }
}
