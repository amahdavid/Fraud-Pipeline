// The three fraud rules as a pure function: same inputs, same answer, no I/O.
using Fraud.Contracts;

namespace Fraud.Worker;

public static class RuleNames
{
    public const string HighAmount = "HighAmount";
    public const string Velocity = "Velocity";
    public const string CountryChange = "CountryChange";
}

/// <summary>
/// What the rules need to know about an account's past, not counting the transaction being checked.
/// </summary>
/// <param name="TransactionsInWindow">Other transactions in the velocity window ending at this one.</param>
/// <param name="LastCountry">Country of the most recent other transaction at or before this one, if any.</param>
public sealed record AccountHistory(int TransactionsInWindow, string? LastCountry);

public static class FraudRules
{
    public static IReadOnlyList<string> Evaluate(Transaction transaction, AccountHistory history, FraudRuleOptions options)
    {
        var matched = new List<string>();

        // An unsupported currency (only possible if something bypasses the API) skips this
        // rule alone; the other two still run.
        if (Currencies.TryConvertToBase(transaction.Amount, transaction.Currency, out var amountInCad)
            && amountInCad > options.HighAmountThreshold)
            matched.Add(RuleNames.HighAmount);

        // +1 counts this transaction itself, so the 6th in the window is the first flagged.
        if (history.TransactionsInWindow + 1 > options.VelocityLimit)
            matched.Add(RuleNames.Velocity);

        if (history.LastCountry is not null && history.LastCountry != transaction.Country)
            matched.Add(RuleNames.CountryChange);

        return matched;
    }
}
