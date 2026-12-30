using System.Net;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Raddle.Hosting;

// Keep Kestrel alive while the real hosted bus withdraws and joins.
using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
var token = deadline.Token;
var gate = new DeliveryGate();
var host = Host.CreateApplicationBuilder();
host.Services.AddSingleton(gate);
host.Services.AddScoped<GatedGreeting>();
host.Services.AddRaddle(
    routes => routes.Handle<string, GatedGreeting>(GreetingEndpoint.Contract),
    new Raddle.HostOptions { Concurrency = 1 }
);
using var delivery = host.Build();
await delivery.StartAsync(token);
var bus = delivery.Services.GetRequiredService<RaddleBus>();

var web = WebApplication.CreateBuilder();
web.WebHost.ConfigureKestrel(server => server.Listen(IPAddress.Loopback, 0));
web.Services.AddSingleton(bus);
await using var app = web.Build();
app.Use(async (context, next) =>
{
    if (context.Request.Path == "/greet/accepted")
        context.Response.OnStarting(() =>
        {
            Require(Volatile.Read(ref gate.Disposals) == 1);
            return Task.CompletedTask;
        });
    await next(context);
});
GreetingEndpoint.Map(app);
try
{
    await app.StartAsync(token);
    var address = new Uri(app.Urls.Single());
    Require(address.Scheme == "http" && address.Host == "127.0.0.1" && address.Port > 0);
    using var client = new HttpClient(new HttpClientHandler
    {
        UseProxy = false,
        AllowAutoRedirect = false,
    }) { BaseAddress = address };

    async Task Expect(string name, HttpStatusCode status)
    {
        using var response = await client.PostAsync("/greet/" + name, null, token);
        Require(response.StatusCode == status);
        Console.WriteLine($"{name}: {(int)response.StatusCode}");
    }

    var accepted = Expect("accepted", HttpStatusCode.NoContent);
    await gate.Entered.Task.WaitAsync(token);
    Require(!accepted.IsCompleted);
    await Expect("full", HttpStatusCode.ServiceUnavailable);
    Require(!accepted.IsCompleted && gate.Calls == 1 && gate.Disposals == 0);

    gate.Release.SetResult();
    await gate.Disposing.Task.WaitAsync(token);
    Require(!accepted.IsCompleted);
    gate.FinishDisposal.SetResult();
    await accepted;
    Require(gate.Disposals == 1);

    // No outstanding delivery: this rejection cannot be a full queue.
    delivery.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();
    await Expect("withdrawn", HttpStatusCode.ServiceUnavailable);
    await delivery.StopAsync(token);
    Require(gate.Calls == 1 && gate.Disposals == 1);
}
finally
{
    gate.Release.TrySetResult();
    gate.FinishDisposal.TrySetResult();
    await app.StopAsync(CancellationToken.None);
}
Console.WriteLine("Raddle web controls passed.");

static void Require(bool condition)
{
    if (!condition)
        throw new InvalidOperationException("Unexpected web delivery outcome.");
}

internal sealed class DeliveryGate
{
    public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource Disposing { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource FinishDisposal { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public int Calls;
    public int Disposals;
}

internal sealed class GatedGreeting(DeliveryGate gate) : IDeliveryHandler<string>, IAsyncDisposable
{
    public async ValueTask HandleAsync(string message, CancellationToken cancellation)
    {
        if (Interlocked.Increment(ref gate.Calls) != 1 || message != "accepted")
            throw new InvalidOperationException("Unexpected delivery.");
        gate.Entered.SetResult();
        await gate.Release.Task.WaitAsync(cancellation);
    }

    public async ValueTask DisposeAsync()
    {
        gate.Disposing.SetResult();
        await gate.FinishDisposal.Task;
        Interlocked.Increment(ref gate.Disposals);
    }
}
