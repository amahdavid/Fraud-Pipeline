// Saves alerts to Postgres, once per transaction id (a replayed alert doesn't add a second row).
using Fraud.Contracts.Models;
using Npgsql;

namespace Fraud.Worker.Storage;

public interface IAlertStore
{
    /// <summary>Returns true if the alert was new, false if it was already stored.</summary>
    Task<bool> SaveAsync(Alert alert, CancellationToken ct);
}

public sealed class AlertStore(NpgsqlDataSource db) : IAlertStore
{
    private const string InsertSql = """
        INSERT INTO alerts (transaction_id, account_id, amount, currency, country, occurred_at, rules, detected_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (transaction_id) DO NOTHING
        """;

    public async Task<bool> SaveAsync(Alert alert, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(InsertSql);
        cmd.Parameters.AddWithValue(alert.TransactionId);
        cmd.Parameters.AddWithValue(alert.AccountId);
        cmd.Parameters.AddWithValue(alert.Amount);
        cmd.Parameters.AddWithValue(alert.Currency);
        cmd.Parameters.AddWithValue(alert.Country);
        cmd.Parameters.AddWithValue(alert.Timestamp.ToUniversalTime()); // Npgsql writes only UTC to timestamptz
        cmd.Parameters.AddWithValue(alert.Rules.ToArray());
        cmd.Parameters.AddWithValue(alert.DetectedAt.ToUniversalTime());
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }
}
