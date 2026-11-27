// Checks a transaction read from Kafka before the rules see it. The API already normalises
// everything, so only its canonical form is accepted here (e.g. "CA", never "ca"); anything
// else was produced by something that bypassed the API and goes to the dead-letter topic.
using Fraud.Contracts;
using Fraud.Contracts.Models;

namespace Fraud.Worker.Validation;

public static class IncomingTransactionValidator
{
    public const int MaxIdLength = 128;

    /// <summary>Returns null if the transaction is valid, otherwise a one-line reason.</summary>
    public static string? Validate(Transaction transaction)
    {
        if (string.IsNullOrWhiteSpace(transaction.Id) || transaction.Id.Length > MaxIdLength)
            return $"Id must be 1-{MaxIdLength} characters.";
        if (string.IsNullOrWhiteSpace(transaction.AccountId) || transaction.AccountId.Length > MaxIdLength)
            return $"AccountId must be 1-{MaxIdLength} characters.";
        if (transaction.Amount <= 0m)
            return "Amount must be greater than 0.";
        if (transaction.Currency is null || !Currencies.Supported.Contains(transaction.Currency))
            return $"Currency '{transaction.Currency}' is not one of {string.Join(", ", Currencies.Supported.Order())}.";
        if (transaction.Country is not { Length: 2 } country || !country.All(char.IsAsciiLetterUpper))
            return $"Country '{transaction.Country}' must be 2 upper-case letters.";
        if (transaction.Timestamp == default)
            return "Timestamp is required.";
        return null;
    }
}
