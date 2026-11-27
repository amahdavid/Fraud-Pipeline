// The scripted burst the simulator sends: ordinary traffic plus four transactions that
// should each break one fraud rule.
using Fraud.Contracts;

namespace Fraud.Simulator;

/// <param name="ExpectedRules">Rule names the worker should flag this transaction with (empty = none).</param>
public sealed record ScriptedTransaction(Transaction Transaction, string[] ExpectedRules);

public static class Scenario
{
    public static IReadOnlyList<ScriptedTransaction> Build(string runId, DateTimeOffset start)
    {
        start = start.ToUniversalTime();
        var script = new List<ScriptedTransaction>();

        void Add(string name, int n, decimal amount, string currency, string country, TimeSpan after, params string[] expected) =>
            script.Add(new ScriptedTransaction(
                new Transaction($"{runId}-{name}-{n}", $"{runId}-{name}", amount, currency, country, start + after),
                expected));

        // Ordinary customers: two purchases each, five minutes apart, at home.
        Add("normal-a", 1, 20.00m, "CAD", "CA", TimeSpan.Zero);
        Add("normal-a", 2, 64.99m, "CAD", "CA", TimeSpan.FromMinutes(5));
        Add("normal-b", 1, 120.00m, "CAD", "CA", TimeSpan.Zero);
        Add("normal-b", 2, 35.50m, "CAD", "CA", TimeSpan.FromMinutes(5));
        Add("normal-c", 1, 200.00m, "CAD", "CA", TimeSpan.Zero);
        Add("normal-c", 2, 89.10m, "CAD", "CA", TimeSpan.FromMinutes(5));

        // Amounts: over 10,000 CAD (directly, and after converting from USD); a large-looking yen amount that isn't.
        Add("big", 1, 15_000.00m, "CAD", "CA", TimeSpan.Zero, "HighAmount");
        Add("usd", 1, 8_000.00m, "USD", "CA", TimeSpan.Zero, "HighAmount");   // ~11,200 CAD
        Add("yen", 1, 15_000m, "JPY", "CA", TimeSpan.Zero);                   // ~143 CAD

        // Velocity: six card taps 10 s apart; only the sixth is "more than 5 in 2 minutes".
        for (var i = 1; i <= 6; i++)
            Add("burst", i, 25.00m, "CAD", "CA", TimeSpan.FromSeconds(10 * (i - 1)), i == 6 ? ["Velocity"] : []);

        // Country change: at home, then abroad ten minutes later.
        Add("travel", 1, 45.00m, "CAD", "CA", TimeSpan.Zero);
        Add("travel", 2, 60.00m, "CAD", "GB", TimeSpan.FromMinutes(10), "CountryChange");

        return script;
    }
}
