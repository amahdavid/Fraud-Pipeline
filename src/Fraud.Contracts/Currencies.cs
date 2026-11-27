// Currencies the pipeline accepts, with fixed rates to CAD so amounts can be compared.
// The rates are rough approximations for the demo, not live data; change them here and rebuild.
namespace Fraud.Contracts;

public static class Currencies
{
    public const string Base = "CAD";

    private static readonly Dictionary<string, decimal> RatesToCad = new()
    {
        ["CAD"] = 1.00m,
        ["USD"] = 1.40m,
        ["EUR"] = 1.50m,
        ["GBP"] = 1.80m,
        ["JPY"] = 0.0095m,
    };

    public static IReadOnlyCollection<string> Supported => RatesToCad.Keys;

    /// <summary>Converts to CAD. Returns false for a currency not in the table.</summary>
    public static bool TryConvertToBase(decimal amount, string currency, out decimal amountInBase)
    {
        if (RatesToCad.TryGetValue(currency, out var rate))
        {
            amountInBase = amount * rate;
            return true;
        }

        amountInBase = 0m;
        return false;
    }
}
