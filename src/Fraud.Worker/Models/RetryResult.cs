// What a RetryPolicy run ended with: whether it worked, how many tries it took, and the last error.
namespace Fraud.Worker.Models;

public sealed record RetryResult(bool Succeeded, int Attempts, Exception? LastError);
