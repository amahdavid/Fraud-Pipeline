// Totals for one redrive run, and whether it read the dead-letter topic all the way to the end.
namespace Fraud.Redrive.Models;

public sealed record RedriveSummary(int Redriven, int Skipped, bool Completed);
