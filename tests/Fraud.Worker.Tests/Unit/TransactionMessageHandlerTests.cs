// Unit tests for TransactionMessageHandler: dedupe, validation, retries and dead-lettering, with fakes.
using Fraud.Contracts.Models;
using Fraud.Worker.Models;
using Fraud.Worker.Processing;
using Fraud.Worker.Rules;
using Fraud.Worker.Storage;
using Fraud.Worker.Tests.Fakes;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Tests.Unit;

public class TransactionMessageHandlerTests
{
    private static readonly DateTimeOffset At = DateTimeOffset.Parse("2026-11-27T12:00:00Z");
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly CallLog _log = new();
    private readonly FakeProcessedStore _processed;
    private readonly FakeAlertPublisher _alerts;
    private readonly FakeDeadLetterPublisher _deadLetters = new();

    public TransactionMessageHandlerTests()
    {
        _processed = new FakeProcessedStore(_log);
        _alerts = new FakeAlertPublisher(_log);
    }

    private TransactionMessageHandler Handler(IAccountHistoryStore? history = null) => new(
        new FraudDetector(history ?? new FakeHistoryStore(), Options.Create(new FraudRuleOptions()), new FixedClock(At)),
        _processed, _alerts, _deadLetters,
        new RetryPolicy(Options.Create(new RetryOptions()), (_, _) => Task.CompletedTask),
        new FixedClock(At), NullLogger<TransactionMessageHandler>.Instance);

    private static Transaction Tx(decimal amount = 25m, string country = "CA") =>
        new("tx-1", "acc-1", amount, "CAD", country, At);

    [Fact]
    public async Task Handle_normal_transaction_is_processed_and_marked()
    {
        Assert.Equal(HandleOutcome.Processed, await Handler().HandleAsync(Messages.Of(Tx()), Ct));
        Assert.Contains("tx-1", _processed.Ids);
        Assert.Empty(_alerts.Published);
        Assert.Empty(_deadLetters.Letters);
    }

    [Fact]
    public async Task Handle_suspicious_transaction_publishes_alert_then_marks()
    {
        Assert.Equal(HandleOutcome.Flagged, await Handler().HandleAsync(Messages.Of(Tx(15_000m)), Ct));
        Assert.Equal(["publish:tx-1", "mark:tx-1"], _log.Calls);
    }

    [Fact]
    public async Task Handle_already_processed_transaction_is_a_duplicate()
    {
        await _processed.MarkProcessedAsync("tx-1", At, Ct);
        var history = new FakeHistoryStore();

        Assert.Equal(HandleOutcome.Duplicate, await Handler(history).HandleAsync(Messages.Of(Tx(15_000m)), Ct));
        Assert.Empty(history.Recorded);
        Assert.Empty(_alerts.Published);
    }

    [Fact]
    public async Task Handle_bad_json_is_dead_lettered_as_unreadable_without_retry()
    {
        var history = new FakeHistoryStore();

        Assert.Equal(HandleOutcome.DeadLettered, await Handler(history).HandleAsync(Messages.On("transactions", "{not json"), Ct));
        var letter = Assert.Single(_deadLetters.Letters);
        Assert.Equal((DeadLetterReason.Unreadable, 0), (letter.Reason, letter.Attempts));
        Assert.Empty(history.Recorded);
    }

    [Fact]
    public async Task Handle_null_value_is_dead_lettered_as_unreadable()
    {
        Assert.Equal(HandleOutcome.DeadLettered, await Handler().HandleAsync(Messages.On("transactions", null), Ct));
        Assert.Equal(DeadLetterReason.Unreadable, Assert.Single(_deadLetters.Letters).Reason);
    }

    [Fact]
    public async Task Handle_invalid_transaction_is_dead_lettered_as_invalid()
    {
        Assert.Equal(HandleOutcome.DeadLettered, await Handler().HandleAsync(Messages.Of(Tx(country: "ca")), Ct));
        var letter = Assert.Single(_deadLetters.Letters);
        Assert.Equal(DeadLetterReason.Invalid, letter.Reason);
        Assert.Contains("Country", letter.Error);
    }

    [Fact]
    public async Task Handle_retries_a_transient_failure_then_succeeds()
    {
        Assert.Equal(HandleOutcome.Processed, await Handler(new FlakyHistoryStore(2)).HandleAsync(Messages.Of(Tx()), Ct));
        Assert.Empty(_deadLetters.Letters);
    }

    [Fact]
    public async Task Handle_exhausts_retries_then_dead_letters()
    {
        Assert.Equal(HandleOutcome.DeadLettered, await Handler(new FlakyHistoryStore(3)).HandleAsync(Messages.Of(Tx()), Ct));
        var letter = Assert.Single(_deadLetters.Letters);
        Assert.Equal((DeadLetterReason.ProcessingFailed, 3, "db down"), (letter.Reason, letter.Attempts, letter.Error));
        Assert.Empty(_processed.Ids);
    }

    [Fact]
    public async Task Handle_propagates_when_the_dead_letter_publish_fails()
    {
        _deadLetters.Fail = true;

        await Assert.ThrowsAnyAsync<Exception>(() => Handler().HandleAsync(Messages.On("transactions", "{not json"), Ct));
    }
}
