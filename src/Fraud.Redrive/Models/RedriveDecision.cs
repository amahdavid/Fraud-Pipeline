// Whether one dead letter should go back to its original topic, and why (or why not).
namespace Fraud.Redrive.Models;

public sealed record RedriveDecision(bool Redrive, string? TargetTopic, string Reason);
