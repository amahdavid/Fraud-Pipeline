// Unit tests for RetryPolicy: 3 attempts in total, 200 ms then 400 ms between them, no retry on shutdown.
using Fraud.Worker.Models;
using Fraud.Worker.Processing;
using Microsoft.Extensions.Options;

namespace Fraud.Worker.Tests.Unit;

public class RetryPolicyTests
{
    private readonly List<TimeSpan> _delays = [];
    private readonly RetryPolicy _policy;
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public RetryPolicyTests() =>
        _policy = new RetryPolicy(
            Options.Create(new RetryOptions { MaxAttempts = 3, InitialBackoff = TimeSpan.FromMilliseconds(200) }),
            (delay, _) => { _delays.Add(delay); return Task.CompletedTask; });

    private static Func<CancellationToken, Task> FailTimes(int failures, Func<int> calls, Action count) => _ =>
    {
        count();
        return calls() <= failures ? throw new InvalidOperationException("db down") : Task.CompletedTask;
    };

    [Fact]
    public async Task Execute_succeeds_first_time_without_waiting()
    {
        var result = await _policy.ExecuteAsync(_ => Task.CompletedTask, Ct);

        Assert.Equal(new RetryResult(true, 1, null), result);
        Assert.Empty(_delays);
    }

    [Fact]
    public async Task Execute_retries_until_success()
    {
        var calls = 0;
        var result = await _policy.ExecuteAsync(FailTimes(2, () => calls, () => calls++), Ct);

        Assert.True(result.Succeeded);
        Assert.Equal(3, result.Attempts);
        Assert.Equal([TimeSpan.FromMilliseconds(200), TimeSpan.FromMilliseconds(400)], _delays);
    }

    [Fact]
    public async Task Execute_gives_up_after_three_attempts()
    {
        var calls = 0;
        var result = await _policy.ExecuteAsync(FailTimes(int.MaxValue, () => calls, () => calls++), Ct);

        Assert.False(result.Succeeded);
        Assert.Equal(3, result.Attempts);
        Assert.Equal("db down", result.LastError!.Message);
        Assert.Equal([TimeSpan.FromMilliseconds(200), TimeSpan.FromMilliseconds(400)], _delays);
    }

    [Fact]
    public async Task Execute_does_not_retry_when_cancelled()
    {
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        var calls = 0;

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            _policy.ExecuteAsync(token => { calls++; token.ThrowIfCancellationRequested(); return Task.CompletedTask; }, cts.Token));

        Assert.Equal(1, calls);
    }
}
