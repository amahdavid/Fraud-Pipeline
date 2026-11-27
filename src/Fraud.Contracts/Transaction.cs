// A validated card transaction: the event the API publishes to the `transactions` topic.
namespace Fraud.Contracts;

public sealed record Transaction(
    string Id,
    string AccountId,
    decimal Amount,
    string Currency,
    string Country,
    DateTimeOffset Timestamp);
