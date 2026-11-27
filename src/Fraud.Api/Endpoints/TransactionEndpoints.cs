// POST /transactions: validate the body, publish it to Kafka, and say where it landed.
using Fraud.Api.Models;
using Fraud.Api.Publishing;
using Fraud.Api.Validation;
namespace Fraud.Api.Endpoints;

public static class TransactionEndpoints
{
    public static IEndpointRouteBuilder MapTransactionEndpoints(this IEndpointRouteBuilder app)
    {
        app.MapPost("/transactions", CreateTransaction);
        return app;
    }

    private static async Task<IResult> CreateTransaction(
        CreateTransactionRequest request,
        ITransactionPublisher publisher,
        HttpContext httpContext)
    {
        var outcome = TransactionValidator.Validate(request);
        if (!outcome.IsValid)
            return Results.ValidationProblem(outcome.Errors);

        try
        {
            var result = await publisher.PublishAsync(outcome.Transaction!, httpContext.RequestAborted);
            return Results.Accepted(value: new TransactionAccepted(outcome.Transaction!.Id, result.Partition, result.Offset));
        }
        catch (PublishFailedException)
        {
            return Results.Problem(
                title: "Could not publish transaction",
                detail: "Kafka did not accept the message. Try again shortly.",
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }
    }
}
