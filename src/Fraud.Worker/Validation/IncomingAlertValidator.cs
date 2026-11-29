// Checks an alert read from Kafka before the sink tries to save it. Alerts come from our own
// detector, so a malformed one means a bug or a hand-made message: dead-letter it as Invalid
// straight away instead of retrying a save that can never work.
using Fraud.Contracts.Models;

namespace Fraud.Worker.Validation;

public static class IncomingAlertValidator
{
    /// <summary>Returns null if the alert can be stored, otherwise a one-line reason.</summary>
    public static string? Validate(Alert alert)
    {
        if (string.IsNullOrWhiteSpace(alert.TransactionId) || alert.TransactionId.Length > IncomingTransactionValidator.MaxIdLength)
            return $"TransactionId must be 1-{IncomingTransactionValidator.MaxIdLength} characters.";
        if (string.IsNullOrWhiteSpace(alert.AccountId) || alert.AccountId.Length > IncomingTransactionValidator.MaxIdLength)
            return $"AccountId must be 1-{IncomingTransactionValidator.MaxIdLength} characters.";
        if (alert.Currency is not { Length: 3 })
            return "Currency must be a 3-letter code.";
        if (alert.Country is not { Length: 2 })
            return "Country must be a 2-letter code.";
        if (alert.Rules is not { Count: > 0 })
            return "Rules must list at least one rule.";
        if (alert.Timestamp == default || alert.DetectedAt == default)
            return "Timestamp and DetectedAt are required.";
        return null;
    }
}
