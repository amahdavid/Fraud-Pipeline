// Unit tests for Scenario.Build: the scripted burst and which transactions should be flagged.
using Fraud.Simulator.Models;
namespace Fraud.Simulator.Tests.Unit;

public class ScenarioTests
{
    private const string RunId = "sim-test";
    private static readonly DateTimeOffset Start = DateTimeOffset.Parse("2026-11-27T12:00:00Z");
    private static readonly IReadOnlyList<ScriptedTransaction> Script = Scenario.Build(RunId, Start);

    [Fact]
    public void Build_produces_the_scripted_burst()
    {
        Assert.Equal(17, Script.Count);
        Assert.Equal(Script.Count, Script.Select(s => s.Transaction.Id).Distinct().Count());
        Assert.All(Script, s => Assert.StartsWith($"{RunId}-", s.Transaction.Id));
    }

    [Fact]
    public void Build_expects_exactly_four_alerts()
    {
        var expected = Script
            .Where(s => s.ExpectedRules.Length > 0)
            .ToDictionary(s => s.Transaction.Id, s => s.ExpectedRules);

        Assert.Equal(4, expected.Count);
        Assert.Equal(["HighAmount"], expected[$"{RunId}-big-1"]);
        Assert.Equal(["HighAmount"], expected[$"{RunId}-usd-1"]);
        Assert.Equal(["Velocity"], expected[$"{RunId}-burst-6"]);
        Assert.Equal(["CountryChange"], expected[$"{RunId}-travel-2"]);
        Assert.Empty(Script.Single(s => s.Transaction.Id == $"{RunId}-yen-1").ExpectedRules);
    }

    [Fact]
    public void Build_burst_fits_inside_two_minutes()
    {
        var burst = Script.Where(s => s.Transaction.AccountId == $"{RunId}-burst").Select(s => s.Transaction.Timestamp).ToList();

        Assert.Equal(6, burst.Count);
        Assert.Equal(TimeSpan.FromSeconds(50), burst.Max() - burst.Min());
    }

    [Fact]
    public void Build_timestamps_have_an_offset() =>
        Assert.All(Script, s => Assert.Equal(TimeSpan.Zero, s.Transaction.Timestamp.Offset));
}
