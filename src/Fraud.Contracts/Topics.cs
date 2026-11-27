// Kafka topic names, in one place so a typo can't create a mismatch between services.
namespace Fraud.Contracts;

public static class Topics
{
    public const string Transactions = "transactions";
    public const string Alerts = "alerts";
    public const string TransactionsDlq = "transactions-dlq";
}
