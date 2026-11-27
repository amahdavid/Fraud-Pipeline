// Why a message went to a dead-letter topic (stored in its dlq-reason header).
namespace Fraud.Worker.Models;

public enum DeadLetterReason
{
    /// <summary>Not readable at all: empty, or not valid JSON for the expected type.</summary>
    Unreadable,

    /// <summary>Readable, but breaks the worker's checks (e.g. lower-case country).</summary>
    Invalid,

    /// <summary>Valid, but processing kept failing (e.g. Postgres down) after every retry.</summary>
    ProcessingFailed,
}
