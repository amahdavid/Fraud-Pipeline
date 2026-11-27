// Kafka topic names, in one place so a typo can't create a mismatch between services.
namespace Fraud.Contracts;

public static class Topics
{
    public const string Transactions = "transactions";
    public const string Alerts = "alerts";
    public const string TransactionsDlq = "transactions-dlq";
    public const string AlertsDlq = "alerts-dlq";

    /// <summary>Where a topic's dead letters go: "&lt;topic&gt;-dlq".</summary>
    public static string DeadLetterFor(string topic) => topic switch
    {
        Transactions => TransactionsDlq,
        Alerts => AlertsDlq,
        _ => throw new ArgumentException($"No dead-letter topic for '{topic}'.", nameof(topic)),
    };
}
