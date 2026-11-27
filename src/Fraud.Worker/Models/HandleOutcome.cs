// What happened to one consumed message.
namespace Fraud.Worker.Models;

public enum HandleOutcome
{
    /// <summary>Processed; nothing suspicious (or, for an alert, stored).</summary>
    Processed,

    /// <summary>Processed and an alert was published.</summary>
    Flagged,

    /// <summary>Already processed before (a replay); skipped.</summary>
    Duplicate,

    /// <summary>Sent to the dead-letter topic.</summary>
    DeadLettered,
}
