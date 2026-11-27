// Shared connection to the Compose Postgres (127.0.0.1:5433) for storage integration tests.
using Fraud.Worker.Storage;
using Npgsql;

namespace Fraud.Worker.Tests.Integration.Postgres;

public sealed class PostgresFixture : IAsyncLifetime
{
    public const string ConnectionString =
        "Host=127.0.0.1;Port=5433;Database=fraud;Username=fraud;Password=fraud";

    public NpgsqlDataSource Db { get; } = NpgsqlDataSource.Create(ConnectionString);

    public async ValueTask InitializeAsync() => await Schema.EnsureCreatedAsync(Db, CancellationToken.None);

    public async ValueTask DisposeAsync() => await Db.DisposeAsync();
}
