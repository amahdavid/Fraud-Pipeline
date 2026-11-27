// A flagged transaction and the rules it broke: the event on the `alerts` topic.
namespace Fraud.Contracts.Models;

public sealed record Alert(
    string TransactionId,
    string AccountId,
    decimal Amount,
    string Currency,
    string Country,
    DateTimeOffset Timestamp,
    IReadOnlyList<string> Rules,
    DateTimeOffset DetectedAt);
