// Kafka settings read from the "Kafka" config section (env var Kafka__BootstrapServers in Docker).
namespace Fraud.Api;

public sealed class KafkaOptions
{
    public const string Section = "Kafka";

    public string BootstrapServers { get; set; } = "localhost:9092";
}
