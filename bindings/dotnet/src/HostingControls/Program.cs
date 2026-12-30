using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Raddle;
using Raddle.Hosting;

await ExerciseAsync().WaitAsync(TimeSpan.FromSeconds(30));
Console.WriteLine("Raddle hosting controls passed.");

static async Task ExerciseAsync()
{
    var route = new WireContract<int>("example.delivery", 1);
    var builder = Host.CreateApplicationBuilder();
    var cases = new Cases();
    builder.Services.AddSingleton(cases);
    builder.Services.AddScoped<Marker>();
    builder.Services.AddScoped<Probe>();
    builder.Services.AddRaddle(
        routes => routes.Handle<int, Probe>(route),
        new Raddle.HostOptions { Concurrency = 2 }
    );
    using var host = builder.Build();
    var bus = host.Services.GetRequiredService<RaddleBus>();
    RejectIntake(bus, route);
    await host.StartAsync();
    using var caller = new CancellationTokenSource();
    try
    {
        caller.Cancel();
        try
        {
            _ = bus.Admit(route, 0, caller.Token);
            throw new Exception("Pre-cancelled submission admitted.");
        }
        catch (OperationCanceledException) { }

        Task first = bus.Admit(route, 0);
        Task second = bus.Admit(route, 1);
        Marker a = await cases[0].Entered.Task;
        Marker b = await cases[1].Entered.Task;
        Require(a != b && !first.IsCompleted && !second.IsCompleted);
        try
        {
            _ = bus.Admit(route, 2);
            throw new Exception("Full intake returned a completion task.");
        }
        catch (RaddleException error) when (error.Status == -3) { }

        cases[1].Release.SetResult();
        await second;
        Require(b.Disposals == 1 && a.Disposals == 0 && !first.IsCompleted);

        Task failed = bus.Admit(route, 2);
        Marker failure = await cases[2].Entered.Task;
        cases[2].Release.SetResult();
        try
        {
            await failed;
            throw new Exception("Expected handler failure.");
        }
        catch (RaddleException error) when (error.InnerException is DeliveryFailure) { }
        Require(failure.Disposals == 1);

        using var cancel = new CancellationTokenSource();
        Task cancelled = bus.Admit(route, 3, cancel.Token);
        Marker aborted = await cases[3].Entered.Task;
        cancel.Cancel();
        try
        {
            await cancelled;
            throw new Exception("Expected cancellation.");
        }
        catch (OperationCanceledException error) when (error.CancellationToken == cancel.Token) { }
        await aborted.Disposed.Task;
        Require(aborted.Disposals == 1 && cases[3].SawCancellation);

        // Hold both the handler and its async disposal across host shutdown.
        host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();
        RejectIntake(bus, route);
        Task stopping = host.StopAsync();
        Require(!first.IsCompleted && !stopping.IsCompleted && a.Disposals == 0);
        cases[0].Release.SetResult();
        await a.Disposing.Task;
        Require(!first.IsCompleted && !stopping.IsCompleted);
        cases[0].AllowDisposal.SetResult();
        await stopping;
        Require(first.IsCompletedSuccessfully && a.Disposed.Task.IsCompletedSuccessfully);
        await first;
        RejectIntake(bus, route);
        Require(new[] { a, b, failure, aborted }.Distinct().Count() == 4);
        Require(a.Disposals == 1 && cases.Items.All(c => c.Invocations == 1));
    }
    finally
    {
        foreach (var item in cases.Items)
        {
            item.Release.TrySetResult();
            item.AllowDisposal.TrySetResult();
        }
    }
}

static void RejectIntake(RaddleBus bus, WireContract<int> route)
{
    try
    {
        _ = bus.Admit(route, 0);
        throw new Exception("Intake was open.");
    }
    catch (InvalidOperationException) { }
}

static void Require(bool condition)
{
    if (!condition)
        throw new Exception("Hosted delivery assertion failed.");
}

internal sealed class Cases
{
    public Case[] Items { get; } = [new(), new(), new(), new()];
    public Case this[int id] => Items[id];
}

internal sealed class Case
{
    public TaskCompletionSource<Marker> Entered { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource Release { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource AllowDisposal { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public bool SawCancellation;
    public int Invocations;
}

internal sealed class Marker : IAsyncDisposable
{
    public TaskCompletionSource Disposing { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource Disposed { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public Task Barrier { get; set; } = Task.CompletedTask;
    public int Disposals;

    public async ValueTask DisposeAsync()
    {
        Disposing.SetResult();
        await Barrier;
        await Task.Yield();
        Interlocked.Increment(ref Disposals);
        Disposed.SetResult();
    }
}

internal sealed class DeliveryFailure : Exception { }

internal sealed class Probe(Cases cases, Marker marker, IServiceProvider scope)
    : IDeliveryHandler<int>
{
    public async ValueTask HandleAsync(int id, CancellationToken cancellation)
    {
        var item = cases[id];
        Interlocked.Increment(ref item.Invocations);
        if (id == 0)
            marker.Barrier = item.AllowDisposal.Task;
        item.Entered.SetResult(marker);
        try
        {
            await item.Release.Task.WaitAsync(cancellation);
            if (id == 2)
                throw new DeliveryFailure();
        }
        finally
        {
            item.SawCancellation = cancellation.IsCancellationRequested;
            if (scope.GetRequiredService<Marker>() != marker || marker.Disposing.Task.IsCompleted)
                throw new Exception("Delivery scope changed before the handler returned.");
        }
    }
}
