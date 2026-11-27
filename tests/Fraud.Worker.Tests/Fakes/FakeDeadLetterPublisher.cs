// Records what would have gone to a dead-letter topic; can be told to fail like an unreachable Kafka.
using Confluent.Kafka;
using Fraud.Worker.Kafka;
using Fraud.Worker.Models;

namespace Fraud.Worker.Tests.Fakes;

public sealed record DeadLetter(ConsumeResult<string, string> Original, DeadLetterReason Reason, string Error, int Attempts);

public sealed class FakeDeadLetterPublisher : IDeadLetterPublisher
{
    private readonly List<DeadLetter> _letters = [];
    public IReadOnlyList<DeadLetter> Letters => _letters;
    public bool Fail { get; set; }

    public Task PublishAsync(ConsumeResult<string, string> original, DeadLetterReason reason, string error, int attempts, CancellationToken ct)
    {
        if (Fail) throw new KafkaException(ErrorCode.Local_MsgTimedOut);
        _letters.Add(new DeadLetter(original, reason, error, attempts));
        return Task.CompletedTask;
    }
}
