// The spec's idempotent-consumer table: ids of transactions that were fully processed
// (rules run and any alert published), so a replayed message can be skipped.
// Separate from transaction_history on purpose: history is written before the alert is
// published, so "in history" doesn't mean "done".
using Npgsql;

namespace Fraud.Worker.Storage;

public interface IProcessedTransactionStore
{
    Task<bool> IsProcessedAsync(string transactionId, CancellationToken ct);

    /// <summary>Marks the transaction done. Marking it twice is a no-op.</summary>
    Task MarkProcessedAsync(string transactionId, DateTimeOffset at, CancellationToken ct);
}

public sealed class ProcessedTransactionStore(NpgsqlDataSource db) : IProcessedTransactionStore
{
    public async Task<bool> IsProcessedAsync(string transactionId, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("SELECT EXISTS (SELECT 1 FROM processed_transactions WHERE transaction_id = $1)");
        cmd.Parameters.AddWithValue(transactionId);
        return (bool)(await cmd.ExecuteScalarAsync(ct))!;
    }

    public async Task MarkProcessedAsync(string transactionId, DateTimeOffset at, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(
            "INSERT INTO processed_transactions (transaction_id, processed_at) VALUES ($1, $2) ON CONFLICT (transaction_id) DO NOTHING");
        cmd.Parameters.AddWithValue(transactionId);
        cmd.Parameters.AddWithValue(at.ToUniversalTime()); // Npgsql writes only UTC to timestamptz
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
