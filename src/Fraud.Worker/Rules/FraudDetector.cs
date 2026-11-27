// Decides whether one transaction is suspicious: look up the account's history, run the
// rules, then remember the transaction for next time.
using Fraud.Contracts.Models;
using Fraud.Worker.Storage;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Rules;

public sealed class FraudDetector(IAccountHistoryStore history, IOptions<FraudRuleOptions> options, TimeProvider clock)
{
    /// <summary>Returns an alert if any rule matched, otherwise null.</summary>
    public async Task<Alert?> ProcessAsync(Transaction transaction, CancellationToken ct)
    {
        var rules = options.Value;

        var past = await history.GetHistoryAsync(transaction, rules.VelocityWindow, ct);
        var matched = FraudRules.Evaluate(transaction, past, rules);
        await history.RecordAsync(transaction, ct);

        if (matched.Count == 0)
            return null;

        return new Alert(
            transaction.Id, transaction.AccountId, transaction.Amount, transaction.Currency,
            transaction.Country, transaction.Timestamp, matched, clock.GetUtcNow());
    }
}
