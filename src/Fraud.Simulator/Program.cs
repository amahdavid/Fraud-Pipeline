// Sends the scripted scenario to the transactions API, one POST at a time, in order.
// Usage: dotnet run --project src/Fraud.Simulator -- [--api http://localhost:5080] [--run <id>]
using System.Net;
using System.Text.Json;
using System.Text;
using Fraud.Contracts.Serialization;
using Fraud.Simulator;

var api = "http://localhost:5080";
var runId = $"sim-{DateTimeOffset.UtcNow.ToUnixTimeSeconds()}";
for (var i = 0; i < args.Length - 1; i++)
{
    if (args[i] == "--api") api = args[++i];
    else if (args[i] == "--run") runId = args[++i];
}

using var http = new HttpClient { BaseAddress = new Uri(api), Timeout = TimeSpan.FromSeconds(30) };
var failures = 0;

foreach (var (transaction, expected) in Scenario.Build(runId, DateTimeOffset.UtcNow))
{
    var name = transaction.Id[(runId.Length + 1)..];
    var flag = expected.Length > 0 ? $"  (expect {string.Join(", ", expected)})" : "";
    try
    {
        using var body = new StringContent(TransactionJson.Serialize(transaction), Encoding.UTF8, "application/json");
        using var response = await http.PostAsync("/transactions", body);
        var text = await response.Content.ReadAsStringAsync();

        if (response.StatusCode == HttpStatusCode.Accepted)
        {
            var partition = JsonDocument.Parse(text).RootElement.GetProperty("partition").GetInt32();
            Console.WriteLine($"202 {name} → partition {partition}{flag}");
        }
        else
        {
            failures++;
            Console.WriteLine($"{(int)response.StatusCode} {name}: {text}");
        }
    }
    catch (HttpRequestException ex)
    {
        failures++;
        Console.WriteLine($"ERR {name}: {ex.Message}");
    }
}

Console.WriteLine($"run {runId}");
return failures == 0 ? 0 : 1;
