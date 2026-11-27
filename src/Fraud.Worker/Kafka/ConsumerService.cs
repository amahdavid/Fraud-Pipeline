// Shared consume loop for the worker's two consumer groups: subscribe, log each message's
// partition and offset, hand it to HandleAsync, and keep going if one message fails.
using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Kafka;

public abstract class ConsumerService(IOptions<KafkaOptions> kafka, ILogger logger) : BackgroundService
{
    protected abstract string Topic { get; }
    protected abstract string GroupId { get; }
    protected ILogger Logger { get; } = logger;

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
            // Commits still happen automatically every few seconds, but only for offsets we
            // store ourselves after a message is finished (see StoreOffset below). Otherwise
            // Kafka would mark a message done the moment Consume returned it, and a shutdown
            // mid-message would skip it. Milestone 4 moves to explicit commits.
            EnableAutoOffsetStore = false,
        };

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
                    // Interrupted by shutdown: don't store the offset, so it's processed again on restart.
                    break;
                }
                catch (Exception ex)
                {
                    // One bad message must not stop the loop. Milestone 4 adds retries and the DLQ.
                    Logger.LogError(ex, "Failed to process {Topic} partition {Partition} offset {Offset}",
                        message.Topic, message.Partition.Value, message.Offset.Value);
                }

                // Finished with this message (handled, or logged as failed): it may now be committed.
                consumer.StoreOffset(message);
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
