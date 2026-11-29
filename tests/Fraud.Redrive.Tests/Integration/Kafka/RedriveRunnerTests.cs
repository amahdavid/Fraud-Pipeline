// Integration tests for RedriveRunner against the real broker. Each test puts its own marker
// dead letters on transactions-dlq and uses its own consumer group, and only asserts on those.
// (A fresh group reads the whole DLQ, so older processing failures are redriven too; that's
// harmless: the worker's dedupe skips anything already processed.)
using System.Text;
using Confluent.Kafka;
using Fraud.Contracts;

namespace Fraud.Redrive.Tests.Integration.Kafka;

[Trait("Category", "Integration")]
public class RedriveRunnerTests
{
    private const string Broker = "127.0.0.1:9092";
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly string _group = $"test-redrive-{Guid.NewGuid():N}";
    private readonly string _run = Guid.NewGuid().ToString("N");

    private static Headers H(params (string Name, string Value)[] headers)
    {
        var result = new Headers();
        foreach (var (name, value) in headers) result.Add(name, Encoding.UTF8.GetBytes(value));
        return result;
    }

    /// <summary>Puts a dead letter on transactions-dlq whose value is a valid, harmless transaction.</summary>
    private async Task<string> DeadLetter(string name, string reason)
    {
        var id = $"redrive-{_run}-{name}";
        var value = $"{{\"id\":\"{id}\",\"accountId\":\"{id}\",\"amount\":1.00,\"currency\":\"CAD\",\"country\":\"CA\",\"timestamp\":\"2026-11-27T12:00:00+00:00\"}}";
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = Broker }).Build();
        await producer.ProduceAsync(Topics.TransactionsDlq, new Message<string, string>
        {
            Key = id, Value = value,
            Headers = H(("trace-id", id), ("dlq-reason", reason), ("dlq-error", "db down"), ("dlq-original-topic", "transactions")),
        }, Ct);
        return id;
    }

    private async Task<string> Run(bool dryRun = false)
    {
        var output = new StringWriter();
        await new RedriveRunner(Broker, output, _group).RunAsync(Topics.TransactionsDlq, dryRun, Ct);
        return output.ToString();
    }

    /// <summary>High watermarks of `transactions`, so we can look only at what arrives after.</summary>
    private static List<TopicPartitionOffset> TransactionsEnd()
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = Broker, GroupId = "probe" }).Build();
        return Enumerable.Range(0, 3)
            .Select(p => new TopicPartition(Topics.Transactions, p))
            .Select(tp => new TopicPartitionOffset(tp, consumer.QueryWatermarkOffsets(tp, TimeSpan.FromSeconds(10)).High))
            .ToList();
    }

    private static Message<string, string>? FindOnTransactions(List<TopicPartitionOffset> from, string key, TimeSpan wait)
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = Broker, GroupId = $"probe-{Guid.NewGuid():N}", EnableAutoCommit = false,
        }).Build();
        consumer.Assign(from);
        var deadline = DateTime.UtcNow + wait;
        while (DateTime.UtcNow < deadline)
        {
            var result = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (result?.Message?.Key == key) return result.Message;
        }
        return null;
    }

    private static string? Header(Message<string, string> m, string name) =>
        m.Headers.TryGetLastBytes(name, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;

    [Fact]
    public async Task Run_redrives_processing_failures_and_skips_the_rest()
    {
        var failed = await DeadLetter("failed", "ProcessingFailed");
        var invalid = await DeadLetter("invalid", "Invalid");
        var before = TransactionsEnd();

        var output = await Run();

        Assert.Contains(output.Split('\n'), l => l.StartsWith("redrive") && l.Contains(failed));
        Assert.Contains(output.Split('\n'), l => l.StartsWith("skip") && l.Contains(invalid));
        var redriven = FindOnTransactions(before, failed, TimeSpan.FromSeconds(10));
        Assert.NotNull(redriven);
        Assert.Equal("1", Header(redriven, "redrive-count"));
        Assert.Equal(failed, Header(redriven, "trace-id"));
        Assert.DoesNotContain(redriven.Headers, h => h.Key.StartsWith("dlq-"));
        Assert.Null(FindOnTransactions(before, invalid, TimeSpan.FromSeconds(2)));
    }

    [Fact]
    public async Task Run_reports_completed_when_it_reaches_the_end()
    {
        await DeadLetter("complete", "ProcessingFailed");

        var summary = await new RedriveRunner(Broker, TextWriter.Null, _group).RunAsync(Topics.TransactionsDlq, false, Ct);

        Assert.True(summary.Completed);
    }

    [Fact]
    public async Task Run_reports_not_completed_when_it_never_gets_the_topic()
    {
        var output = new StringWriter();
        var runner = new RedriveRunner("127.0.0.1:1", output, _group, assignmentTimeout: TimeSpan.FromSeconds(3));

        var summary = await runner.RunAsync(Topics.TransactionsDlq, false, Ct);

        Assert.False(summary.Completed);
        Assert.Contains("stopped early", output.ToString());
    }

    [Fact]
    public async Task Run_twice_does_not_redrive_the_same_message_again()
    {
        var failed = await DeadLetter("twice", "ProcessingFailed");

        Assert.Contains(failed, await Run());
        Assert.DoesNotContain(failed, await Run());
    }

    [Fact]
    public async Task Dry_run_changes_nothing()
    {
        var failed = await DeadLetter("dry", "ProcessingFailed");
        var before = TransactionsEnd();

        Assert.Contains(failed, await Run(dryRun: true));
        Assert.Null(FindOnTransactions(before, failed, TimeSpan.FromSeconds(3)));

        Assert.Contains(failed, await Run());
        Assert.NotNull(FindOnTransactions(before, failed, TimeSpan.FromSeconds(10)));
    }
}
