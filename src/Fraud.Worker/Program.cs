// Entry point for the fraud worker: wires up storage, the detector and both consumer groups.
using Fraud.Worker.Kafka;
using Fraud.Worker.Processing;
using Fraud.Worker.Rules;
using Fraud.Worker.Storage;
using Microsoft.Extensions.Options;
using Npgsql;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection(KafkaOptions.Section));
builder.Services.Configure<FraudRuleOptions>(builder.Configuration.GetSection(FraudRuleOptions.Section));
builder.Services.Configure<RetryOptions>(builder.Configuration.GetSection(RetryOptions.Section));

var connectionString = builder.Configuration.GetConnectionString("Fraud")
    ?? throw new InvalidOperationException("ConnectionStrings:Fraud is not set.");
builder.Services.AddSingleton(NpgsqlDataSource.Create(connectionString));

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<IAccountHistoryStore, AccountHistoryStore>();
builder.Services.AddSingleton<IAlertStore, AlertStore>();
builder.Services.AddSingleton<IProcessedTransactionStore, ProcessedTransactionStore>();
builder.Services.AddSingleton<FraudDetector>();
builder.Services.AddSingleton(sp => new RetryPolicy(sp.GetRequiredService<IOptions<RetryOptions>>()));

builder.Services.AddSingleton(sp => AlertPublisher.BuildProducer(sp.GetRequiredService<IOptions<KafkaOptions>>().Value));
builder.Services.AddSingleton<IAlertPublisher, AlertPublisher>();
builder.Services.AddSingleton<IDeadLetterPublisher, DeadLetterPublisher>();

builder.Services.AddSingleton<TransactionMessageHandler>();
builder.Services.AddSingleton<AlertMessageHandler>();

builder.Services.AddHostedService<FraudDetectorService>();
builder.Services.AddHostedService<AlertSinkService>();

var host = builder.Build();

// Create the tables before any consumer starts.
await Schema.EnsureCreatedAsync(host.Services.GetRequiredService<NpgsqlDataSource>(), CancellationToken.None);

await host.RunAsync();
