// Unit tests for TransientErrors: which failures are worth waiting out (Postgres down) and which aren't.
using Fraud.Worker.Processing;
using Npgsql;

namespace Fraud.Worker.Tests.Unit;

public class TransientErrorsTests
{
    public static TheoryData<Exception> Transient => new()
    {
        new TimeoutException(),
        new Exception("wrapped", new TimeoutException()),
        new NpgsqlException("connection lost", new TimeoutException()),
    };

    public static TheoryData<Exception> Permanent => new()
    {
        new PostgresException("value too long", "ERROR", "ERROR", "22001"),
        new PostgresException("duplicate key", "ERROR", "ERROR", "23505"),
        new InvalidOperationException("bug"),
    };

    [Theory]
    [MemberData(nameof(Transient))]
    public void IsTransient_true_for_timeout_and_transient_npgsql(Exception error) =>
        Assert.True(TransientErrors.IsTransient(error));

    [Theory]
    [MemberData(nameof(Permanent))]
    public void IsTransient_false_for_constraint_and_plain_errors(Exception error) =>
        Assert.False(TransientErrors.IsTransient(error));

    [Fact]
    public void IsTransient_false_for_no_error() => Assert.False(TransientErrors.IsTransient(null));
}
