// The JSON body of POST /transactions. Every field is nullable so missing fields
// reach the validator (and get a clear error) instead of failing deserialisation.
namespace Fraud.Api.Models;

public sealed record CreateTransactionRequest(
    string? Id,
    string? AccountId,
    decimal? Amount,
    string? Currency,
    string? Country,
    DateTimeOffset? Timestamp);
