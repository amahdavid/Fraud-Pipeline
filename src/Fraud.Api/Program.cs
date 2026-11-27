// Entry point for the transactions API: wires up services and maps the endpoints.
using Fraud.Api;

var builder = WebApplication.CreateBuilder(args);

// Errors come back as RFC 7807 problem-details JSON.
builder.Services.AddProblemDetails();

// A malformed or empty JSON body should be a plain 400 in every environment
// (by default Development throws instead, which surfaces as a 500 page).
builder.Services.Configure<RouteHandlerOptions>(options => options.ThrowOnBadRequest = false);

var app = builder.Build();

app.UseStatusCodePages();
app.MapTransactionEndpoints();

app.Run();

// Lets the test project start the app with WebApplicationFactory<Program>.
public partial class Program;
