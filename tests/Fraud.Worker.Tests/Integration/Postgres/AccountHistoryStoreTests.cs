// Integration tests for AccountHistoryStore: the velocity window and "last country" queries.
using Fraud.Contracts.Models;
using Fraud.Worker.Models;
using Fraud.Worker.Storage;

namespace Fraud.Worker.Tests.Integration.Postgres;

[Trait("Category", "Integration")]
public class AccountHistoryStoreTests(PostgresFixture postgres) : IClassFixture<PostgresFixture>
{
    private static readonly DateTimeOffset T = DateTimeOffset.Parse("2026-11-27T12:00:00Z");
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(2);

    private readonly AccountHistoryStore _store = new(postgres.Db);
    private readonly string _account = $"acc-{Guid.NewGuid():N}";
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private Transaction Tx(DateTimeOffset at, string country = "CA", string? id = null) =>
        new(id ?? $"tx-{Guid.NewGuid():N}", _account, 25m, "CAD", country, at);

    [Fact]
    public async Task GetHistory_for_unknown_account_is_empty()
    {
        Assert.Equal(new AccountHistory(0, null), await _store.GetHistoryAsync(Tx(T), Window, Ct));
    }

    [Fact]
    public async Task GetHistory_counts_only_the_two_minutes_up_to_the_transaction()
    {
        await _store.RecordAsync(Tx(T - Window), Ct);                         // exactly 2 min: counts
        await _store.RecordAsync(Tx(T - Window - TimeSpan.FromSeconds(1)), Ct); // too old
        await _store.RecordAsync(Tx(T - TimeSpan.FromSeconds(30)), Ct);       // counts
        await _store.RecordAsync(Tx(T + TimeSpan.FromSeconds(10)), Ct);       // later: doesn't count

        var history = await _store.GetHistoryAsync(Tx(T), Window, Ct);

        Assert.Equal(2, history.TransactionsInWindow);
    }

    [Fact]
    public async Task GetHistory_last_country_is_the_most_recent_before_the_transaction()
    {
        await _store.RecordAsync(Tx(T - TimeSpan.FromMinutes(10), "CA"), Ct);
        await _store.RecordAsync(Tx(T - TimeSpan.FromMinutes(5), "GB"), Ct);
        await _store.RecordAsync(Tx(T + TimeSpan.FromMinutes(1), "FR"), Ct);

        var history = await _store.GetHistoryAsync(Tx(T), Window, Ct);

        Assert.Equal("GB", history.LastCountry);
    }

    [Fact]
    public async Task GetHistory_last_country_breaks_timestamp_ties_by_transaction_id()
    {
        // Same timestamp, different countries: the answer must not depend on insertion order,
        // so a replay sees the same "last country" as the first run. Highest id wins.
        var at = T - TimeSpan.FromMinutes(1);
        // Insert in both orders (two accounts) so the test can't pass by luck of storage order.
        await _store.RecordAsync(Tx(at, "FR", id: $"{_account}-a"), Ct);
        await _store.RecordAsync(Tx(at, "GB", id: $"{_account}-b"), Ct);
        var other = new AccountHistoryStore(postgres.Db);
        var account2 = $"{_account}-2";
        await other.RecordAsync(new Transaction($"{account2}-b", account2, 25m, "CAD", "GB", at), Ct);
        await other.RecordAsync(new Transaction($"{account2}-a", account2, 25m, "CAD", "FR", at), Ct);
        var history2 = await other.GetHistoryAsync(new Transaction($"{account2}-x", account2, 25m, "CAD", "CA", T), Window, Ct);
        Assert.Equal("GB", history2.LastCountry);

        var history = await _store.GetHistoryAsync(Tx(T), Window, Ct);

        Assert.Equal("GB", history.LastCountry);
    }

    [Fact]
    public async Task GetHistory_excludes_the_transaction_itself()
    {
        var tx = Tx(T, "GB");
        await _store.RecordAsync(tx, Ct);

        Assert.Equal(new AccountHistory(0, null), await _store.GetHistoryAsync(tx, Window, Ct));
    }

    [Fact]
    public async Task Record_same_transaction_twice_keeps_one_row()
    {
        var tx = Tx(T - TimeSpan.FromSeconds(5));
        await _store.RecordAsync(tx, Ct);
        await _store.RecordAsync(tx, Ct);

        var history = await _store.GetHistoryAsync(Tx(T), Window, Ct);

        Assert.Equal(1, history.TransactionsInWindow);
    }

    [Fact]
    public async Task Record_and_GetHistory_accept_non_UTC_offsets()
    {
        // 07:00-05:00 is 12:00Z. Npgsql refuses non-UTC DateTimeOffsets for timestamptz,
        // which used to make the whole message fail and skip every rule.
        var local = T.ToOffset(TimeSpan.FromHours(-5));
        await _store.RecordAsync(Tx(local - TimeSpan.FromSeconds(30), "CA"), Ct);

        var history = await _store.GetHistoryAsync(Tx(local, "GB"), Window, Ct);

        Assert.Equal(new AccountHistory(1, "CA"), history);
    }

    [Fact]
    public async Task EnsureCreated_survives_concurrent_first_runs()
    {
        // A fresh, empty schema, so the tables really are created here (as when two
        // workers start against a new database at the same moment).
        var schema = $"race_{Guid.NewGuid():N}";
        await using (var create = postgres.Db.CreateCommand($"CREATE SCHEMA {schema}"))
            await create.ExecuteNonQueryAsync(Ct);
        try
        {
            await using var db = Npgsql.NpgsqlDataSource.Create($"{PostgresFixture.ConnectionString};Search Path={schema}");
            await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Schema.EnsureCreatedAsync(db, Ct)));
        }
        finally
        {
            await using var drop = postgres.Db.CreateCommand($"DROP SCHEMA {schema} CASCADE");
            await drop.ExecuteNonQueryAsync(Ct);
        }
    }

    [Fact]
    public async Task EnsureCreated_can_run_twice()
    {
        await Schema.EnsureCreatedAsync(postgres.Db, Ct);
        await Schema.EnsureCreatedAsync(postgres.Db, Ct);
    }
}
