using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Raddle;
using Raddle.Hosting;

internal static class GreetingEndpoint
{
    internal static readonly WireContract<string> Contract = new("example.greet", 1);

    internal static void Map(WebApplication app)
    {
        app.MapPost("/greet/{name}", async (string name, RaddleBus bus, CancellationToken aborted) =>
        {
            Task completion;
            try
            {
                completion = bus.Admit(Contract, name, aborted);
            }
            catch (InvalidOperationException)
            {
                return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
            }
            catch (RaddleException error) when (error.Status == -3) // RADDLE_FULL
            {
                return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
            }
            await completion;
            return Results.NoContent();
        });
    }
}
