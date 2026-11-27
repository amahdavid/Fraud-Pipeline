// Reads a dead-letter topic from where the last run stopped to its current end, sends
// processing failures back to their original topic, and commits as it goes so a second
// run doesn't send the same message again. A dry run only prints what it would do.
using Confluent.Kafka;
using Fraud.Redrive.Models;

namespace Fraud.Redrive;

public sealed class RedriveRunner(string bootstrapServers, TextWriter output, string? groupId = null)
{
    public async Task<RedriveSummary> RunAsync(string dlqTopic, bool dryRun, CancellationToken ct)
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            // One group per DLQ remembers how far redrive has got.
            GroupId = groupId ?? $"redrive-{dlqTopic}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            // Tells us when we've reached the end of each partition, so the run can stop.
            EnablePartitionEof = true,
        }).Build();

        using var producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = 10_000,
        }).Build();

        consumer.Subscribe(dlqTopic);
        var atEnd = new HashSet<TopicPartition>();
        int redriven = 0, skipped = 0;
        var deadline = DateTime.UtcNow.AddSeconds(30); // give up waiting for an assignment eventually

        while (!ct.IsCancellationRequested && DateTime.UtcNow < deadline)
        {
            var result = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (result is null)
            {
                if (consumer.Assignment.Count > 0 && consumer.Assignment.All(atEnd.Contains)) break;
                continue;
            }

            if (result.IsPartitionEOF)
            {
                atEnd.Add(result.TopicPartition);
                if (consumer.Assignment.All(atEnd.Contains)) break;
                continue;
            }
            atEnd.Remove(result.TopicPartition);

            var where = $"{result.Topic}[{result.Partition.Value}]@{result.Offset.Value}";
            var decision = RedriveDecider.Decide(result.Message.Headers);
            if (decision.Redrive)
            {
                output.WriteLine($"redrive {where} {result.Message.Key} → {decision.TargetTopic} ({decision.Reason})");
                if (!dryRun)
                {
                    await producer.ProduceAsync(decision.TargetTopic!, new Message<string, string>
                    {
                        Key = result.Message.Key,
                        Value = result.Message.Value,
                        Headers = RedriveDecider.HeadersForRedrive(result.Message.Headers),
                    }, ct);
                }
                redriven++;
            }
            else
            {
                output.WriteLine($"skip    {where} {result.Message.Key} ({decision.Reason})");
                skipped++;
            }

            if (!dryRun)
                consumer.Commit(result); // done with this dead letter, whichever way it went
        }

        consumer.Close();
        return new RedriveSummary(redriven, skipped);
    }
}
