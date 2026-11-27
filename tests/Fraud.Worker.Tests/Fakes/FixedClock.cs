// A clock that always returns the same instant, for predictable DetectedAt values in tests.
namespace Fraud.Worker.Tests.Fakes;

public sealed class FixedClock(DateTimeOffset now) : TimeProvider
{
    public override DateTimeOffset GetUtcNow() => now;
}
