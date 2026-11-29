// Shared consume loop for the worker's two consumer groups: subscribe, log each message's
// partition and offset, hand it to HandleAsync, commit it once finished, and come back to it
// if it couldn't be finished.
using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Kafka;

public abstract class ConsumerService(IOptions<KafkaOptions> kafka, ILogger logger) : BackgroundService
{
    protected abstract string Topic { get; }
    protected abstract string GroupId { get; }
    protected ILogger Logger { get; } = logger;

    /// <summary>How long to wait before trying a message again that couldn't be finished.</summary>
    protected virtual TimeSpan RetryDelay => TimeSpan.FromSeconds(1);

    /// <summary>Last chance to adjust the consumer settings (tests shorten the group timeouts).</summary>
    protected virtual void Configure(ConsumerConfig config) { }

    protected abstract Task HandleAsync(ConsumeResult<string, string> message, CancellationToken ct);

    // Consume() blocks, so the loop gets its own thread instead of tying up host startup.
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Factory.StartNew(() => RunAsync(stoppingToken), stoppingToken,
            TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

    private async Task RunAsync(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = kafka.Value.BootstrapServers,
            GroupId = GroupId,
            // A brand-new group starts from the oldest message, so nothing already on the topic is missed.
            AutoOffsetReset = AutoOffsetReset.Earliest,
            // Offsets are committed explicitly, one message at a time, only once a message is
            // finished (processed, or dead-lettered). Nothing is marked done just because it was read.
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
        };
        Configure(config);

        using var consumer = new ConsumerBuilder<string, string>(config)
            .SetPartitionsAssignedHandler((_, partitions) => Logger.LogInformation(
                "{Group} assigned {Partitions}", GroupId, string.Join(", ", partitions.Select(p => $"{p.Topic}[{p.Partition.Value}]"))))
            .SetPartitionsRevokedHandler((_, partitions) => Logger.LogInformation(
                "{Group} revoked {Partitions}", GroupId, string.Join(", ", partitions.Select(p => $"{p.Topic}[{p.Partition.Value}]"))))
            .Build();

        consumer.Subscribe(Topic);
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ConsumeResult<string, string> message;
                try
                {
                    message = consumer.Consume(stoppingToken);
                }
                catch (ConsumeException ex)
                {
                    Logger.LogWarning(ex, "{Group} could not consume: {Reason}", GroupId, ex.Error.Reason);
                    continue;
                }

                Logger.LogInformation("Consumed {Topic} partition {Partition} offset {Offset}",
                    message.Topic, message.Partition.Value, message.Offset.Value);

                try
                {
                    await HandleAsync(message, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    // Interrupted by shutdown: don't commit, so it's processed again on restart.
                    break;
                }
                catch (Exception ex)
                {
                    // Couldn't finish it and couldn't dead-letter it (e.g. Kafka refused the DLQ write,
                    // or the sink is waiting for Postgres). Don't commit and don't skip: go back to
                    // this exact message and try again shortly.
                    Logger.LogError(ex, "Could not finish {Topic} partition {Partition} offset {Offset}; retrying in {Delay}",
                        message.Topic, message.Partition.Value, message.Offset.Value, RetryDelay);
                    try
                    {
                        consumer.Seek(message.TopicPartitionOffset);
                    }
                    catch (KafkaException seekError) when (!seekError.Error.IsFatal)
                    {
                        // The partition was taken away meanwhile; its new owner will read this message.
                        Logger.LogWarning("Could not seek back to {Topic} partition {Partition} offset {Offset}: {Reason}",
                            message.Topic, message.Partition.Value, message.Offset.Value, seekError.Error.Reason);
                    }
                    await Task.Delay(RetryDelay, stoppingToken);
                    continue;
                }

                // Finished with this message: commit it (offset + 1) so it's never read again by this group.
                try
                {
                    // Synchronous, one broker round trip per message: simple and fine at this scale.
                    consumer.Commit(message);
                    Logger.LogDebug("Committed {Topic} partition {Partition} offset {Offset}",
                        message.Topic, message.Partition.Value, message.Offset.Value);
                }
                catch (KafkaException commitError) when (!commitError.Error.IsFatal)
                {
                    // This member lost the partition while handling the message (e.g. it took longer than
                    // max.poll.interval and was dropped from the group). Don't crash: the partition's new
                    // owner reads the message again, and dedupe skips it if it was already finished.
                    Logger.LogWarning("Could not commit {Topic} partition {Partition} offset {Offset}: {Reason}",
                        message.Topic, message.Partition.Value, message.Offset.Value, commitError.Error.Reason);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            // Leave the group cleanly so its partitions are handed to another member straight away.
            consumer.Close();
        }
    }
}
