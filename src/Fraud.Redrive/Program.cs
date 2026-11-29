// Sends dead-lettered processing failures back to their original topic.
// Usage: dotnet run --project src/Fraud.Redrive -- [--topic transactions-dlq|alerts-dlq] [--dry-run] [--bootstrap 127.0.0.1:9092]
using Fraud.Contracts;
using Fraud.Redrive;

var topic = Topics.TransactionsDlq;
var bootstrap = "127.0.0.1:9092";
var dryRun = false;
for (var i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--topic" when i + 1 < args.Length: topic = args[++i]; break;
        case "--bootstrap" when i + 1 < args.Length: bootstrap = args[++i]; break;
        case "--dry-run": dryRun = true; break;
    }
}

if (topic is not (Topics.TransactionsDlq or Topics.AlertsDlq))
{
    Console.Error.WriteLine($"--topic must be {Topics.TransactionsDlq} or {Topics.AlertsDlq}");
    return 2;
}

var summary = await new RedriveRunner(bootstrap, Console.Out).RunAsync(topic, dryRun, CancellationToken.None);
Console.WriteLine($"{(dryRun ? "dry run: would redrive" : "redriven")} {summary.Redriven}, skipped {summary.Skipped}");
return summary.Completed ? 0 : 1; // non-zero if it didn't read the whole DLQ
