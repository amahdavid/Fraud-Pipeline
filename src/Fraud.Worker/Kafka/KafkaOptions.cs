// Kafka settings read from the "Kafka" config section (env var Kafka__BootstrapServers in Docker).
namespace Fraud.Worker.Kafka;

public sealed class KafkaOptions
{
    public const string Section = "Kafka";

    // 127.0.0.1, not localhost: see the note on the kafka service in docker-compose.yml.
    public string BootstrapServers { get; set; } = "127.0.0.1:9092";
}
