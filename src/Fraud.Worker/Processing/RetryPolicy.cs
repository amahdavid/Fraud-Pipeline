// Runs an action up to MaxAttempts times with exponential backoff between tries.
// It never throws for a failed action; it returns a RetryResult so the caller decides
// what happens next (dead-letter it, or keep trying later). Shutdown is not retried.
using Fraud.Worker.Models;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Processing;

public sealed class RetryPolicy(IOptions<RetryOptions> options, Func<TimeSpan, CancellationToken, Task>? delay = null)
{
    private readonly Func<TimeSpan, CancellationToken, Task> _delay = delay ?? Task.Delay;

    public async Task<RetryResult> ExecuteAsync(Func<CancellationToken, Task> action, CancellationToken ct)
    {
        var settings = options.Value;
        var backoff = settings.InitialBackoff;
        Exception? lastError = null;

        for (var attempt = 1; attempt <= settings.MaxAttempts; attempt++)
        {
            try
            {
                await action(ct);
                return new RetryResult(true, attempt, null);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw; // shutting down: let the caller stop, don't count it as a failure
            }
            catch (Exception ex)
            {
                lastError = ex;
            }

            if (attempt < settings.MaxAttempts)
            {
                await _delay(backoff, ct);
                backoff *= 2;
            }
        }

        return new RetryResult(false, settings.MaxAttempts, lastError);
    }
}
