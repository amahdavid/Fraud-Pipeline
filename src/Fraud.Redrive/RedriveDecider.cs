// Decides which dead letters are worth sending back. Only processing failures are: the
// cause (e.g. Postgres down) may be fixed now. Unreadable or invalid messages would just
// fail again. A redrive-count header stops a message bouncing between topics forever.
using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Fraud.Redrive.Models;

namespace Fraud.Redrive;

public static class RedriveDecider
{
    public const int MaxRedrives = 3;

    public static RedriveDecision Decide(Headers headers)
    {
        var reason = Get(headers, "dlq-reason") ?? "unknown";
        if (reason != "ProcessingFailed")
            return new RedriveDecision(false, null, $"{reason}: would fail again");

        if (Get(headers, "dlq-original-topic") is not { Length: > 0 } target)
            return new RedriveDecision(false, null, "missing dlq-original-topic");

        if (RedriveCount(headers) >= MaxRedrives)
            return new RedriveDecision(false, null, $"redriven {MaxRedrives} times already");

        return new RedriveDecision(true, target, $"ProcessingFailed: {Get(headers, "dlq-error") ?? "no error recorded"}");
    }

    /// <summary>The message's own headers (no dlq-*), with redrive-count increased by one.</summary>
    public static Headers HeadersForRedrive(Headers dlqHeaders)
    {
        var count = RedriveCount(dlqHeaders) + 1;
        var result = new Headers();
        foreach (var header in dlqHeaders)
        {
            if (header.Key.StartsWith("dlq-", StringComparison.Ordinal) || header.Key == "redrive-count")
                continue;
            result.Add(header.Key, header.GetValueBytes());
        }
        result.Add("redrive-count", Encoding.UTF8.GetBytes(count.ToString(CultureInfo.InvariantCulture)));
        return result;
    }

    private static int RedriveCount(Headers headers) =>
        int.TryParse(Get(headers, "redrive-count"), NumberStyles.None, CultureInfo.InvariantCulture, out var n) ? n : 0;

    private static string? Get(Headers headers, string name) =>
        headers.TryGetLastBytes(name, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;
}
