// Integration tests for ProcessedTransactionStore: the "already done" list used to skip replays.
using Fraud.Worker.Storage;

namespace Fraud.Worker.Tests.Integration.Postgres;

[Trait("Category", "Integration")]
public class ProcessedTransactionStoreTests(PostgresFixture postgres) : IClassFixture<PostgresFixture>
{
    private readonly ProcessedTransactionStore _store = new(postgres.Db);
    private readonly string _id = $"tx-{Guid.NewGuid():N}";
    private static readonly DateTimeOffset At = DateTimeOffset.Parse("2026-11-27T07:00:00-05:00");
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task IsProcessed_is_false_for_unknown_id() =>
        Assert.False(await _store.IsProcessedAsync(_id, Ct));

    [Fact]
    public async Task Mark_then_IsProcessed_is_true()
    {
        await _store.MarkProcessedAsync(_id, At, Ct);

        Assert.True(await _store.IsProcessedAsync(_id, Ct));
    }

    [Fact]
    public async Task Mark_twice_is_a_no_op()
    {
        await _store.MarkProcessedAsync(_id, At, Ct);
        await _store.MarkProcessedAsync(_id, At, Ct);

        Assert.True(await _store.IsProcessedAsync(_id, Ct));
    }
}
