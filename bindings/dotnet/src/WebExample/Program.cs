using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Raddle.Hosting;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddScoped<Greeting>();
builder.Services.AddRaddle(routes => routes.Handle<string, Greeting>(GreetingEndpoint.Contract));

var app = builder.Build();
GreetingEndpoint.Map(app);
await app.RunAsync();

internal sealed class Greeting : IDeliveryHandler<string>
{
    public async ValueTask HandleAsync(string name, CancellationToken cancellation)
    {
        await Console.Out.WriteLineAsync($"Hello, {name}!".AsMemory(), cancellation);
    }
}
