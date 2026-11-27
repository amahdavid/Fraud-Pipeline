// The names the fraud rules report, as stored on alerts.
namespace Fraud.Worker.Rules;

public static class RuleNames
{
    public const string HighAmount = "HighAmount";
    public const string Velocity = "Velocity";
    public const string CountryChange = "CountryChange";
}
