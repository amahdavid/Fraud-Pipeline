// Tests for POST /transactions over real HTTP (in-memory server), with Kafka replaced by FakePublisher.
using System.Net.Http.Json;
using System.Net;
using System.Text.Json;
using System.Text;
using Fraud.Api.Publishing;
using Fraud.Api.Tests.Fakes;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;

namespace Fraud.Api.Tests.Unit;

public class TransactionEndpointTests : IDisposable
{
    private const string ValidBody =
        """{"id":"tx-1","accountId":"acc-1","amount":125.50,"currency":"cad","country":"ca","timestamp":"2026-11-27T12:00:00Z"}""";

    private readonly FakePublisher _fake = new();
    private readonly WebApplicationFactory<Program> _factory;
    private readonly HttpClient _client;

    public TransactionEndpointTests()
    {
        _factory = new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
            builder.ConfigureTestServices(services => services.AddSingleton<ITransactionPublisher>(_fake)));
        _client = _factory.CreateClient();
    }

    public void Dispose()
    {
        _client.Dispose();
        _factory.Dispose();
    }

    private Task<HttpResponseMessage> Post(string body) =>
        _client.PostAsync("/transactions", new StringContent(body, Encoding.UTF8, "application/json"),
            TestContext.Current.CancellationToken);

    private static async Task<JsonElement> Json(HttpResponseMessage response) =>
        await response.Content.ReadFromJsonAsync<JsonElement>(TestContext.Current.CancellationToken);

    [Fact]
    public async Task Post_valid_transaction_returns_202_with_partition_and_offset()
    {
        var response = await Post(ValidBody);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var body = await Json(response);
        Assert.Equal("tx-1", body.GetProperty("id").GetString());
        Assert.Equal(1, body.GetProperty("partition").GetInt32());
        Assert.Equal(0, body.GetProperty("offset").GetInt64());

        var published = Assert.Single(_fake.Published);
        Assert.Equal("CAD", published.Currency);
        Assert.Equal("CA", published.Country);
    }

    [Fact]
    public async Task Post_invalid_transaction_returns_400_and_publishes_nothing()
    {
        var response = await Post(ValidBody.Replace("125.50", "-5"));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        var body = await Json(response);
        Assert.True(body.GetProperty("errors").TryGetProperty("amount", out _));
        Assert.Empty(_fake.Published);
    }

    [Fact]
    public async Task Post_malformed_json_returns_400()
    {
        var response = await Post("{not json");

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Empty(_fake.Published);
    }

    [Fact]
    public async Task Post_wrong_type_returns_400()
    {
        var response = await Post(ValidBody.Replace("125.50", "\"abc\""));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Empty(_fake.Published);
    }

    [Fact]
    public async Task Post_timestamp_without_offset_returns_400()
    {
        // "12:00:00" with no Z or +hh:mm would be read in the host's local time zone,
        // so the same request would mean different instants on the Mac and in Docker.
        var response = await Post(ValidBody.Replace("2026-11-27T12:00:00Z", "2026-11-27T12:00:00"));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Empty(_fake.Published);
    }

    [Fact]
    public async Task Post_timestamp_with_explicit_offset_is_accepted()
    {
        var response = await Post(ValidBody.Replace("2026-11-27T12:00:00Z", "2026-11-27T07:00:00-05:00"));

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Equal(DateTimeOffset.Parse("2026-11-27T12:00:00Z"), Assert.Single(_fake.Published).Timestamp);
    }

    [Fact]
    public async Task Post_empty_body_returns_400()
    {
        var response = await Post("");

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Empty(_fake.Published);
    }

    [Fact]
    public async Task Post_returns_503_when_publish_fails()
    {
        _fake.Fail = true;

        var response = await Post(ValidBody);

        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        var body = await Json(response);
        Assert.Equal("Could not publish transaction", body.GetProperty("title").GetString());
    }

    [Fact]
    public async Task Post_same_id_twice_publishes_twice()
    {
        var first = await Post(ValidBody);
        var second = await Post(ValidBody);

        Assert.Equal(HttpStatusCode.Accepted, first.StatusCode);
        Assert.Equal(HttpStatusCode.Accepted, second.StatusCode);
        Assert.Equal(2, _fake.Published.Count);
    }
}
