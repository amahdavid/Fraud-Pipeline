// Retry settings (config section "Retry"): how many tries in total and the first wait between them.
namespace Fraud.Worker.Processing;

public sealed class RetryOptions
{
    public const string Section = "Retry";

    /// <summary>Tries in total, including the first. The spec's "3 attempts".</summary>
    public int MaxAttempts { get; set; } = 3;

    /// <summary>Wait before the 2nd try; doubles each time after that (200 ms, 400 ms, ...).</summary>
    public TimeSpan InitialBackoff { get; set; } = TimeSpan.FromMilliseconds(200);
}
