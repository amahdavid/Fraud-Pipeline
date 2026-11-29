// Integration tests for ConsumerService against the real broker: when offsets are committed,
// and what happens to a message that couldn't be finished.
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

    /// <summary>
    /// Handles only the test's marker message (by key) and ignores everything else on the topic.
    /// Throws for the marker the first <paramref name="failures"/> times it sees it.
    /// </summary>
    private sealed class MarkerConsumer(string groupId, string markerKey, int failures)
        : ConsumerService(Options.Create(new KafkaOptions { BootstrapServers = Broker }), NullLogger.Instance)
    {
        private int _seen;
        public int Seen => _seen;
        public TaskCompletionSource Done { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        protected override string Topic => Topics.Transactions;
        protected override string GroupId => groupId;
        protected override TimeSpan RetryDelay => TimeSpan.FromMilliseconds(50);

        protected override Task HandleAsync(ConsumeResult<string, string> message, CancellationToken ct)
        {
            if (message.Message.Key != markerKey) return Task.CompletedTask;
            if (Interlocked.Increment(ref _seen) <= failures) throw new InvalidOperationException("not yet");
            Done.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private static async Task<TopicPartitionOffset> ProduceMarker(string key, CancellationToken ct)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = Broker }).Build();
        var delivery = await producer.ProduceAsync(Topics.Transactions, new Message<string, string> { Key = key, Value = "{}" }, ct);
        return delivery.TopicPartitionOffset;
    }

    private static Offset CommittedOffset(string groupId, TopicPartition partition)
    {
        using var probe = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = Broker, GroupId = groupId }).Build();
        return probe.Committed([partition], TimeSpan.FromSeconds(10)).Single().Offset;
    }

    [Fact]
    public async Task Successful_handling_commits_the_next_offset()
    {
        var ct = TestContext.Current.CancellationToken;
        var groupId = $"test-commit-{Guid.NewGuid():N}";
        var key = $"marker-{Guid.NewGuid():N}";
        var marker = await ProduceMarker(key, ct);
        var service = new MarkerConsumer(groupId, key, failures: 0);

        await service.StartAsync(ct);
        await service.Done.Task.WaitAsync(TimeSpan.FromSeconds(60), ct);
        await Task.Delay(500, ct); // the commit happens right after HandleAsync returns
        var committed = CommittedOffset(groupId, marker.TopicPartition);
        await service.StopAsync(ct);

        // At least past the marker: other tests may add messages after it on the same partition,
        // which this consumer also finishes and commits.
        Assert.True(committed.Value >= marker.Offset.Value + 1, $"committed {committed}, marker at {marker.Offset}");
    }

    [Fact]
    public async Task Failed_handling_seeks_back_and_retries_the_same_message()
    {
        var ct = TestContext.Current.CancellationToken;
        var groupId = $"test-seek-{Guid.NewGuid():N}";
        var key = $"marker-{Guid.NewGuid():N}";
        var marker = await ProduceMarker(key, ct);
        var service = new MarkerConsumer(groupId, key, failures: 2);

        await service.StartAsync(ct);
        await service.Done.Task.WaitAsync(TimeSpan.FromSeconds(60), ct);
        await Task.Delay(500, ct);
        var committed = CommittedOffset(groupId, marker.TopicPartition);
        await service.StopAsync(ct);

        Assert.Equal(3, service.Seen);
        // At least past the marker: other tests may add messages after it on the same partition,
        // which this consumer also finishes and commits.
        Assert.True(committed.Value >= marker.Offset.Value + 1, $"committed {committed}, marker at {marker.Offset}");
    }

    /// <summary>Takes its time over the marker, so another member can join mid-message.</summary>
    private sealed class SlowConsumer(string groupId, string markerKey, TimeSpan handleTime)
        : ConsumerService(Options.Create(new KafkaOptions { BootstrapServers = Broker }), NullLogger.Instance)
    {
        public TaskCompletionSource InHandler { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Handled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task? Loop => ExecuteTask;
        protected override string Topic => Topics.Transactions;
        protected override string GroupId => groupId;

        // Short group timeouts, so a slow message gets this member dropped from the group.
        protected override void Configure(ConsumerConfig config)
        {
            config.SessionTimeoutMs = 6000;
            config.MaxPollIntervalMs = 7000;
        }

        protected override async Task HandleAsync(ConsumeResult<string, string> message, CancellationToken ct)
        {
            if (message.Message.Key != markerKey) return;
            InHandler.TrySetResult();
            await Task.Delay(handleTime, ct);
            Handled.TrySetResult();
        }
    }

    [Fact]
    public async Task Losing_the_partition_mid_message_does_not_stop_the_consumer()
    {
        var ct = TestContext.Current.CancellationToken;
        var groupId = $"test-rebalance-{Guid.NewGuid():N}";
        var key = $"marker-{Guid.NewGuid():N}";
        await ProduceMarker(key, ct);
        // Longer than MaxPollIntervalMs: by the time it commits, it has been dropped from the group.
        var first = new SlowConsumer(groupId, key, TimeSpan.FromSeconds(12));

        await first.StartAsync(ct);
        await first.InHandler.Task.WaitAsync(TimeSpan.FromSeconds(60), ct);
        // A second member joins while the first is mid-message and takes over its partitions.
        var second = new MarkerConsumer(groupId, $"other-{Guid.NewGuid():N}", failures: 0);
        await second.StartAsync(ct);
        await first.Handled.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
        await Task.Delay(TimeSpan.FromSeconds(5), ct); // give a failed commit time to surface

        var loop = first.Loop!;
        await first.StopAsync(ct);
        await second.StopAsync(ct);

        Assert.False(loop.IsFaulted, $"consume loop crashed: {loop.Exception?.GetBaseException().Message}");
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
