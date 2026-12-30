using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Raddle;
using Raddle.Hosting;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddScoped<Greeting>();
builder.Services.AddRaddle(routes => routes.Handle<string, Greeting>(Worker.Greet));
builder.Services.AddHostedService<Worker>();
await builder.Build().RunAsync();

internal sealed class Worker(RaddleBus bus, IHostApplicationLifetime lifetime) : BackgroundService
{
    internal static readonly WireContract<string> Greet = new("example.greet", 1);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // A host stop withdraws intake but should not cancel accepted work.
        Task completion = bus.Admit(Greet, "Ada");
        Console.WriteLine("Greeting admitted.");
        await completion;
        Console.WriteLine("Greeting completed.");
        lifetime.StopApplication();
    }
}

internal sealed class Greeting : IDeliveryHandler<string>
{
    public async ValueTask HandleAsync(string name, CancellationToken cancellation)
    {
        await Console.Out.WriteLineAsync($"Hello, {name}!".AsMemory(), cancellation);
    }
}
