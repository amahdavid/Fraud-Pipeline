// The 202 response body of POST /transactions: which partition and offset the transaction landed on.
namespace Fraud.Api.Models;

public sealed record TransactionAccepted(string Id, int Partition, long Offset);
