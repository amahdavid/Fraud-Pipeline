// Integration test for ConsumerService against the real broker: a message whose handling is
// interrupted by shutdown must not be marked as done, so it's processed again on restart.
using Confluent.Kafka;
using Fraud.Contracts;
using Fraud.Worker.Kafka;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Tests.Integration.Kafka;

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

    /// <summary>Subscribes to a topic that doesn't exist, so every Consume() fails.</summary>
    private sealed class MissingTopicConsumer(ILogger logger)
        : ConsumerService(Options.Create(new KafkaOptions { BootstrapServers = Broker }), logger)
    {
        protected override string Topic => $"does-not-exist-{Guid.NewGuid():N}";
        protected override string GroupId => $"test-missing-{Guid.NewGuid():N}";
        protected override Task HandleAsync(ConsumeResult<string, string> message, CancellationToken ct) => Task.CompletedTask;
    }

    private sealed class CountingLogger : ILogger
    {
        private int _warnings;
        public int Warnings => _warnings;
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning) Interlocked.Increment(ref _warnings);
        }
    }

    [Fact]
    public async Task Persistent_consume_errors_are_retried_with_a_pause()
    {
        var ct = TestContext.Current.CancellationToken;
        var logger = new CountingLogger();
        var service = new MissingTopicConsumer(logger);

        await service.StartAsync(ct);
        await Task.Delay(TimeSpan.FromSeconds(4), ct);
        await service.StopAsync(ct);

        // With a 1 s pause there can be at most ~4 warnings in 4 s; a hot loop logs far more.
        Assert.True(logger.Warnings is >= 1 and <= 5, $"{logger.Warnings} warnings in 4 s");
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
