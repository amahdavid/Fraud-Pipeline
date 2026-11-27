// Thrown when Kafka could not take a message (broker down, timed out, ...); the endpoint turns it into a 503.
namespace Fraud.Api.Publishing;

public sealed class PublishFailedException(string message, Exception? inner = null) : Exception(message, inner);
