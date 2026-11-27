// Thresholds for the fraud rules (config section "FraudRules"); defaults are the spec's numbers.
using Fraud.Contracts;

namespace Fraud.Worker.Rules;

public sealed class FraudRuleOptions
{
    public const string Section = "FraudRules";

    /// <summary>In <see cref="Currencies.Base"/> (CAD). Strictly greater than this is flagged.</summary>
    public decimal HighAmountThreshold { get; set; } = 10_000m;

    /// <summary>More than this many transactions in <see cref="VelocityWindow"/> is flagged.</summary>
    public int VelocityLimit { get; set; } = 5;

    public TimeSpan VelocityWindow { get; set; } = TimeSpan.FromMinutes(2);
}
