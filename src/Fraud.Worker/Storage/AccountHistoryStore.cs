// Remembers each account's past transactions in Postgres so the rules survive restarts
// and partition moves between workers.
using Fraud.Contracts.Models;
using Fraud.Worker.Models;
using Npgsql;

namespace Fraud.Worker.Storage;

public interface IAccountHistoryStore
{
    /// <summary>History for the rules, not counting <paramref name="transaction"/> itself.</summary>
    Task<AccountHistory> GetHistoryAsync(Transaction transaction, TimeSpan window, CancellationToken ct);

    /// <summary>Adds the transaction to the history. Recording the same id twice is a no-op.</summary>
    Task RecordAsync(Transaction transaction, CancellationToken ct);
}

// Npgsql only writes UTC DateTimeOffsets to timestamptz, so every timestamp is converted
// with ToUniversalTime() (same instant) in case a message arrives with another offset.
public sealed class AccountHistoryStore(NpgsqlDataSource db) : IAccountHistoryStore
{
    // Both lookups exclude the transaction's own id, so a replayed message doesn't count itself.
    private const string HistorySql = """
        SELECT
          (SELECT count(*) FROM transaction_history
            WHERE account_id = $1 AND transaction_id <> $2
              AND occurred_at BETWEEN $3 - $4 AND $3),
          (SELECT country FROM transaction_history
            WHERE account_id = $1 AND transaction_id <> $2 AND occurred_at <= $3
            ORDER BY occurred_at DESC, transaction_id DESC LIMIT 1)  -- id breaks timestamp ties, so replays agree
        """;

    private const string RecordSql = """
        INSERT INTO transaction_history (transaction_id, account_id, country, occurred_at)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (transaction_id) DO NOTHING
        """;

    public async Task<AccountHistory> GetHistoryAsync(Transaction transaction, TimeSpan window, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(HistorySql);
        cmd.Parameters.AddWithValue(transaction.AccountId);
        cmd.Parameters.AddWithValue(transaction.Id);
        cmd.Parameters.AddWithValue(transaction.Timestamp.ToUniversalTime());
        cmd.Parameters.AddWithValue(window);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        var count = reader.GetInt64(0);
        var lastCountry = reader.IsDBNull(1) ? null : reader.GetString(1);
        return new AccountHistory((int)count, lastCountry);
    }

    public async Task RecordAsync(Transaction transaction, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(RecordSql);
        cmd.Parameters.AddWithValue(transaction.Id);
        cmd.Parameters.AddWithValue(transaction.AccountId);
        cmd.Parameters.AddWithValue(transaction.Country);
        cmd.Parameters.AddWithValue(transaction.Timestamp.ToUniversalTime());
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
