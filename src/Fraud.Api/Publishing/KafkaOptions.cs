// Kafka settings read from the "Kafka" config section (env var Kafka__BootstrapServers in Docker).
namespace Fraud.Api.Publishing;

public sealed class KafkaOptions
{
    public const string Section = "Kafka";

    public string BootstrapServers { get; set; } = "127.0.0.1:9092";
}
