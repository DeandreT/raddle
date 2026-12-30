using System.Diagnostics;
using Raddle;

try
{
    await RoundTripAsync().WaitAsync(TimeSpan.FromSeconds(30));
    Console.WriteLine("Raddle linux-x64 typed round trip passed.");
    return 0;
}
catch (Exception error) when (
    error.GetBaseException() is DllNotFoundException
        or BadImageFormatException
        or EntryPointNotFoundException
        or PlatformNotSupportedException
)
{
    Console.Error.WriteLine($"Native asset error: {error.GetBaseException().Message}");
    return 2;
}

static async Task RoundTripAsync()
{
    var request = new WireContract<Lookup>("example.lookup", 1);
    var reply = new WireContract<Found>("example.found", 2);
    int deliveries = 0;
    await using var host = new RaddleBuilder()
        .Respond(
            request,
            reply,
            async (value, cancellation) =>
            {
                await Task.Yield();
                cancellation.ThrowIfCancellationRequested();
                Interlocked.Increment(ref deliveries);
                return new Found(value.Id, $"Hello {value.Name}");
            },
            "directory"
        )
        .Start();
    Found result = await host.RequestAsync(request, new Lookup(42, "雪\0λ"), reply);
    if (result != new Found(42, "Hello 雪\0λ") || deliveries != 1)
        throw new InvalidOperationException("Unexpected typed response or delivery count.");
    using var process = Process.GetCurrentProcess();
    string loaded = process.Modules.Cast<ProcessModule>()
        .Single(module => module.ModuleName == "libraddle_native.so").FileName;
    if (loaded != Path.Combine(AppContext.BaseDirectory, "libraddle_native.so"))
        throw new InvalidOperationException($"Unexpected native image: {loaded}");
}

internal sealed record Lookup(int Id, string Name);
internal sealed record Found(int Id, string Greeting);
