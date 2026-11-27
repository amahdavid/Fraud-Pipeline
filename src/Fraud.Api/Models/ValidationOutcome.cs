// The validator's answer: a clean Transaction, or the errors per field (camelCase keys).
using Fraud.Contracts.Models;

namespace Fraud.Api.Models;

public sealed record ValidationOutcome(Transaction? Transaction, Dictionary<string, string[]> Errors)
{
    public bool IsValid => Errors.Count == 0;
}
