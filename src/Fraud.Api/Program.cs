// Entry point for the transactions API: wires up services and maps the endpoints.
using Fraud.Api.Endpoints;
using Fraud.Api.Publishing;
using Fraud.Api.Validation;

var builder = WebApplication.CreateBuilder(args);

// Errors come back as RFC 7807 problem-details JSON.
builder.Services.AddProblemDetails();

// A malformed or empty JSON body should be a plain 400 in every environment
// (by default Development throws instead, which surfaces as a 500 page).
builder.Services.Configure<RouteHandlerOptions>(options => options.ThrowOnBadRequest = false);

// Request timestamps must carry an explicit offset (see the converter for why).
builder.Services.ConfigureHttpJsonOptions(options =>
    options.SerializerOptions.Converters.Add(new RequireOffsetDateTimeOffsetConverter()));

// Kafka: one producer for the whole app (it's thread-safe and holds the connections).
var kafkaOptions = builder.Configuration.GetSection(KafkaOptions.Section).Get<KafkaOptions>() ?? new KafkaOptions();
builder.Services.AddSingleton(_ => KafkaTransactionPublisher.BuildProducer(kafkaOptions));
builder.Services.AddSingleton<ITransactionPublisher, KafkaTransactionPublisher>();

var app = builder.Build();

app.UseStatusCodePages();
app.MapTransactionEndpoints();

app.Run();

// Lets the test project start the app with WebApplicationFactory<Program>.
public partial class Program;
