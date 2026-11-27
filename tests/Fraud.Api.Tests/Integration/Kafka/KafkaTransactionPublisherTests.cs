// Integration tests for KafkaTransactionPublisher against the real broker on 127.0.0.1:9092.
// They need the Compose stack running (`docker compose up -d`).
using System.Diagnostics;
using Confluent.Kafka;
using Fraud.Api.Models;
using Fraud.Api.Publishing;
using Fraud.Contracts.Models;
using Fraud.Contracts.Serialization;
using Fraud.Contracts;
using Microsoft.Extensions.Logging.Abstractions;

namespace Fraud.Api.Tests.Integration.Kafka;

[Trait("Category", "Integration")]
public class KafkaTransactionPublisherTests
{
    // 127.0.0.1, not "localhost": localhost also resolves to IPv6 ::1, where nothing listens,
    // and a client that picks ::1 can stall past the 10s send timeout.
    private const string Broker = "127.0.0.1:9092";

    [Fact]
    public void Broker_advertises_an_IPv4_address_to_the_Mac()
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Broker }).Build();

        var metadata = admin.GetMetadata(TimeSpan.FromSeconds(10));

        Assert.Equal("127.0.0.1", Assert.Single(metadata.Brokers).Host);
    }

    private static Transaction NewTransaction(string accountId) => new(
        Id: $"tx-{Guid.NewGuid():N}",
        AccountId: accountId,
        Amount: 42.10m,
        Currency: "CAD",
        Country: "CA",
        Timestamp: DateTimeOffset.Parse("2026-11-27T12:00:00Z"));

    private static KafkaTransactionPublisher NewPublisher(string bootstrapServers, out IProducer<string, string> producer)
    {
        producer = KafkaTransactionPublisher.BuildProducer(new KafkaOptions { BootstrapServers = bootstrapServers });
        return new KafkaTransactionPublisher(producer, NullLogger<KafkaTransactionPublisher>.Instance);
    }

    [Fact]
    public async Task Publish_writes_json_keyed_by_account_id()
    {
        var publisher = NewPublisher(Broker, out var producer);
        using var _ = producer;
        var transaction = NewTransaction($"acc-{Guid.NewGuid():N}");

        var result = await publisher.PublishAsync(transaction, TestContext.Current.CancellationToken);

        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = Broker,
            GroupId = $"test-{Guid.NewGuid():N}",
            EnableAutoCommit = false,
        }).Build();
        consumer.Assign(new TopicPartitionOffset(Topics.Transactions, result.Partition, result.Offset));
        var message = consumer.Consume(TimeSpan.FromSeconds(10));

        Assert.NotNull(message);
        Assert.Equal(transaction.AccountId, message.Message.Key);
        Assert.Equal(transaction, TransactionJson.Deserialize(message.Message.Value));
    }

    [Fact]
    public async Task Same_account_always_lands_on_the_same_partition()
    {
        var publisher = NewPublisher(Broker, out var producer);
        using var _ = producer;
        var accountId = $"acc-{Guid.NewGuid():N}";

        var results = new List<PublishResult>();
        for (var i = 0; i < 5; i++)
            results.Add(await publisher.PublishAsync(NewTransaction(accountId), TestContext.Current.CancellationToken));

        Assert.Single(results.Select(r => r.Partition).Distinct());
        Assert.Equal(results.Select(r => r.Offset).Order(), results.Select(r => r.Offset));
        Assert.Equal(5, results.Select(r => r.Offset).Distinct().Count());
    }

    [Fact]
    public async Task Publish_to_unreachable_broker_throws_PublishFailedException_within_15s()
    {
        var publisher = NewPublisher("localhost:1", out var producer);
        using var _ = producer;
        var stopwatch = Stopwatch.StartNew();

        await Assert.ThrowsAsync<PublishFailedException>(() =>
            publisher.PublishAsync(NewTransaction("acc-unreachable"), TestContext.Current.CancellationToken));

        Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(15), $"took {stopwatch.Elapsed}");
    }
}
