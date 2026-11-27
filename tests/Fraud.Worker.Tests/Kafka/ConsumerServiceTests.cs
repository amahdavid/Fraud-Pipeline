// Integration test for ConsumerService against the real broker: a message whose handling is
// interrupted by shutdown must not be marked as done, so it's processed again on restart.
using Confluent.Kafka;
using Fraud.Contracts;
using Fraud.Worker.Kafka;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Tests.Kafka;

[Trait("Category", "Integration")]
public class ConsumerServiceTests
{
    private const string Broker = "127.0.0.1:9092";

    /// <summary>Signals when it starts handling a message, then waits until shutdown cancels it.</summary>
    private sealed class StuckConsumer(string groupId)
        : ConsumerService(Options.Create(new KafkaOptions { BootstrapServers = Broker }), NullLogger.Instance)
    {
        public TaskCompletionSource<TopicPartitionOffset> Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        protected override string Topic => Topics.Transactions;
        protected override string GroupId => groupId;

        protected override async Task HandleAsync(ConsumeResult<string, string> message, CancellationToken ct)
        {
            Started.TrySetResult(message.TopicPartitionOffset);
            await Task.Delay(Timeout.Infinite, ct);
        }
    }

    [Fact]
    public async Task Shutdown_during_handling_does_not_commit_that_message()
    {
        var ct = TestContext.Current.CancellationToken;
        var groupId = $"test-stuck-{Guid.NewGuid():N}";

        // Make sure there is at least one message on the topic to pick up.
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = Broker }).Build())
            await producer.ProduceAsync(Topics.Transactions, new Message<string, string> { Key = "acc-test", Value = "{}" }, ct);

        var service = new StuckConsumer(groupId);
        await service.StartAsync(ct);
        var inFlight = await service.Started.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
        await service.StopAsync(ct);

        using var probe = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = Broker, GroupId = groupId }).Build();
        var committed = probe.Committed([inFlight.TopicPartition], TimeSpan.FromSeconds(10)).Single().Offset;

        // Either nothing committed yet, or the in-flight message itself (so it's re-read) — never past it.
        Assert.True(committed == Offset.Unset || committed.Value <= inFlight.Offset.Value,
            $"committed {committed} but the interrupted message was at {inFlight.Offset}");
    }
}
