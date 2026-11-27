// Copies a message that can't be processed to its dead-letter topic ("<topic>-dlq"), keeping
// the original key, value and headers and adding dlq-* headers that say what went wrong.
using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Fraud.Contracts;
using Fraud.Worker.Models;

namespace Fraud.Worker.Kafka;

public interface IDeadLetterPublisher
{
    /// <summary>Throws if Kafka doesn't accept it; the caller must not commit the original then.</summary>
    Task PublishAsync(ConsumeResult<string, string> original, DeadLetterReason reason, string error, int attempts, CancellationToken ct);
}

public sealed class DeadLetterPublisher(IProducer<string, string> producer, TimeProvider clock) : IDeadLetterPublisher
{
    public async Task PublishAsync(
        ConsumeResult<string, string> original, DeadLetterReason reason, string error, int attempts, CancellationToken ct)
    {
        var headers = new Headers();
        foreach (var header in original.Message.Headers ?? [])
            headers.Add(header.Key, header.GetValueBytes());

        void Add(string name, string value) => headers.Add(name, Encoding.UTF8.GetBytes(value));
        Add("dlq-reason", reason.ToString());
        Add("dlq-error", error);
        Add("dlq-attempts", attempts.ToString(CultureInfo.InvariantCulture));
        Add("dlq-original-topic", original.Topic);
        Add("dlq-original-partition", original.Partition.Value.ToString(CultureInfo.InvariantCulture));
        Add("dlq-original-offset", original.Offset.Value.ToString(CultureInfo.InvariantCulture));
        Add("dlq-failed-at", clock.GetUtcNow().ToString("O", CultureInfo.InvariantCulture));

        await producer.ProduceAsync(
            Topics.DeadLetterFor(original.Topic),
            new Message<string, string> { Key = original.Message.Key, Value = original.Message.Value, Headers = headers },
            ct);
    }
}
