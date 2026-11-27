// Tells failures worth waiting out (Postgres unreachable, timeouts) from ones that will
// never succeed (e.g. a value too long for its column).
using Npgsql;

namespace Fraud.Worker.Processing;

public static class TransientErrors
{
    public static bool IsTransient(Exception? error)
    {
        for (var e = error; e is not null; e = e.InnerException)
        {
            if (e is TimeoutException || e is NpgsqlException { IsTransient: true })
                return true;
        }
        return false;
    }
}
