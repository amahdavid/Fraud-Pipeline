// Creates the worker's tables if they don't exist yet. Safe to run on every startup,
// including when several workers start at the same moment.
using Npgsql;

namespace Fraud.Worker.Storage;

public static class Schema
{
    // Any fixed number works; every worker uses the same one so they queue up behind each other.
    private const long SchemaLockKey = 7_302_611;

    private const string Ddl = """
        CREATE TABLE IF NOT EXISTS transaction_history (
            transaction_id text        PRIMARY KEY,
            account_id     text        NOT NULL,
            country        text        NOT NULL,
            occurred_at    timestamptz NOT NULL
        );
        CREATE INDEX IF NOT EXISTS ix_transaction_history_account_time
            ON transaction_history (account_id, occurred_at);

        CREATE TABLE IF NOT EXISTS alerts (
            transaction_id text          PRIMARY KEY,
            account_id     text          NOT NULL,
            amount         numeric(18,2) NOT NULL,
            currency       char(3)       NOT NULL,
            country        char(2)       NOT NULL,
            occurred_at    timestamptz   NOT NULL,
            rules          text[]        NOT NULL,
            detected_at    timestamptz   NOT NULL
        );

        CREATE TABLE IF NOT EXISTS processed_transactions (
            transaction_id text        PRIMARY KEY,
            processed_at   timestamptz NOT NULL
        );
        """;

    public static async Task EnsureCreatedAsync(NpgsqlDataSource db, CancellationToken ct)
    {
        // CREATE ... IF NOT EXISTS is not safe when two sessions run it at once (both see
        // "missing" and the second fails), so take a transaction-scoped advisory lock first.
        await using var connection = await db.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);

        await using (var lockCmd = new NpgsqlCommand("SELECT pg_advisory_xact_lock($1)", connection, transaction))
        {
            lockCmd.Parameters.AddWithValue(SchemaLockKey);
            await lockCmd.ExecuteNonQueryAsync(ct);
        }

        await using (var ddl = new NpgsqlCommand(Ddl, connection, transaction))
            await ddl.ExecuteNonQueryAsync(ct);

        await transaction.CommitAsync(ct);
    }
}
