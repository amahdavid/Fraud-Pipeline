// Unit tests for AlertMessageHandler: transient save failures keep retrying, permanent ones are dead-lettered.
using Fraud.Contracts.Models;
using Fraud.Worker.Models;
using Fraud.Worker.Processing;
using Fraud.Worker.Tests.Fakes;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Fraud.Worker.Tests.Unit;

public class AlertMessageHandlerTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly FakeAlertStore _store = new();
    private readonly FakeDeadLetterPublisher _deadLetters = new();

    private AlertMessageHandler Handler() => new(
        _store, _deadLetters,
        new RetryPolicy(Options.Create(new RetryOptions()), (_, _) => Task.CompletedTask),
        NullLogger<AlertMessageHandler>.Instance);

    private static readonly Alert Sample = new(
        "tx-1", "acc-1", 15_000m, "CAD", "CA", DateTimeOffset.Parse("2026-11-27T12:00:00Z"),
        ["HighAmount"], DateTimeOffset.Parse("2026-11-27T12:00:01Z"));

    [Fact]
    public async Task Handle_saves_the_alert()
    {
        Assert.Equal(HandleOutcome.Processed, await Handler().HandleAsync(Messages.Of(Sample), Ct));
        Assert.True(_store.Alerts.ContainsKey("tx-1"));
        Assert.Empty(_deadLetters.Letters);
    }

    [Fact]
    public async Task Handle_unreadable_alert_is_dead_lettered()
    {
        Assert.Equal(HandleOutcome.DeadLettered, await Handler().HandleAsync(Messages.On("alerts", "{x"), Ct));
        var letter = Assert.Single(_deadLetters.Letters);
        Assert.Equal((DeadLetterReason.Unreadable, 0), (letter.Reason, letter.Attempts));
    }

    [Theory]
    [InlineData("{}")]
    [InlineData("""{"transactionId":"tx-9","accountId":"acc-9","amount":1,"currency":"CAD","country":"CA","timestamp":"2026-11-27T12:00:00Z","rules":[],"detectedAt":"2026-11-27T12:00:01Z"}""")]
    public async Task Handle_malformed_alert_is_dead_lettered_as_invalid_without_retry(string json)
    {
        Assert.Equal(HandleOutcome.DeadLettered, await Handler().HandleAsync(Messages.On("alerts", json), Ct));
        var letter = Assert.Single(_deadLetters.Letters);
        Assert.Equal((DeadLetterReason.Invalid, 0), (letter.Reason, letter.Attempts));
        Assert.Equal(0, _store.Calls);
    }

    [Fact]
    public async Task Handle_transient_failure_keeps_retrying()
    {
        _store.Throw = new NpgsqlException("connection lost", new TimeoutException());

        await Assert.ThrowsAnyAsync<Exception>(() => Handler().HandleAsync(Messages.Of(Sample), Ct));
        Assert.Equal(3, _store.Calls);
        Assert.Empty(_deadLetters.Letters);
    }

    [Fact]
    public async Task Handle_permanent_failure_is_dead_lettered()
    {
        _store.Throw = new PostgresException("value too long", "ERROR", "ERROR", "22001");

        Assert.Equal(HandleOutcome.DeadLettered, await Handler().HandleAsync(Messages.Of(Sample), Ct));
        var letter = Assert.Single(_deadLetters.Letters);
        Assert.Equal((DeadLetterReason.ProcessingFailed, 3), (letter.Reason, letter.Attempts));
        Assert.Contains("value too long", letter.Error);
    }
}
