// Checks a CreateTransactionRequest and turns it into a clean Transaction, or lists what's wrong.
using Fraud.Contracts;

namespace Fraud.Api;

public sealed record ValidationOutcome(Transaction? Transaction, Dictionary<string, string[]> Errors)
{
    public bool IsValid => Errors.Count == 0;
}

public static class TransactionValidator
{
    // Ids become Kafka keys and database keys; cap them so a runaway value is a clear 400,
    // not a 503 when Kafka rejects an oversized message.
    public const int MaxIdLength = 128;

    public static ValidationOutcome Validate(CreateTransactionRequest request)
    {
        var errors = new Dictionary<string, string[]>();

        var id = request.Id?.Trim();
        if (string.IsNullOrEmpty(id))
            errors["id"] = ["Id is required."];
        else if (id.Length > MaxIdLength)
            errors["id"] = [$"Id must be at most {MaxIdLength} characters."];

        var accountId = request.AccountId?.Trim();
        if (string.IsNullOrEmpty(accountId))
            errors["accountId"] = ["Account id is required."];
        else if (accountId.Length > MaxIdLength)
            errors["accountId"] = [$"Account id must be at most {MaxIdLength} characters."];

        if (request.Amount is not > 0m)
            errors["amount"] = ["Amount is required and must be greater than 0."];

        // Upper-case so later rules (e.g. "country changed") compare like with like.
        var currency = request.Currency?.Trim().ToUpperInvariant();
        if (!IsLetters(currency, 3))
            errors["currency"] = ["Currency must be a 3-letter code, e.g. CAD."];
        else if (!Currencies.Supported.Contains(currency))
            errors["currency"] = [$"Currency must be one of {string.Join(", ", Currencies.Supported.Order())}."];

        var country = request.Country?.Trim().ToUpperInvariant();
        if (!IsLetters(country, 2))
            errors["country"] = ["Country must be a 2-letter code, e.g. CA."];

        if (request.Timestamp is null)
            errors["timestamp"] = ["Timestamp is required."];

        if (errors.Count > 0)
            return new ValidationOutcome(null, errors);

        // Store every timestamp in UTC; the instant is unchanged, only the offset is normalised.
        var transaction = new Transaction(id!, accountId!, request.Amount!.Value, currency!, country!, request.Timestamp!.Value.ToUniversalTime());
        return new ValidationOutcome(transaction, errors);
    }

    private static bool IsLetters(string? value, int length) =>
        value is not null && value.Length == length && value.All(char.IsAsciiLetter);
}
