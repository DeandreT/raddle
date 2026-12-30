namespace Raddle.Hosting;

/// <summary>One in-process send endpoint owned by the application host.</summary>
public sealed class RaddleBus
{
    private readonly Lock gate = new();
    private readonly RaddleBuilder builder;
    private readonly HostOptions? options;
    private readonly TaskCompletionSource drained = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private RaddleHost? runtime;
    private bool withdrawn;
    private int outstanding;
    private Task? shutdown;

    internal RaddleBus(RaddleBuilder builder, HostOptions? options)
    {
        this.builder = builder;
        this.options = options;
    }

    internal void Start()
    {
        lock (gate)
        {
            if (withdrawn || runtime is not null)
                throw new InvalidOperationException("Raddle cannot be restarted.");
            runtime = builder.Start(options);
        }
    }

    /// <summary>
    /// Returns only after native admission. Await the task for the dispatch outcome.
    /// Throws synchronously if intake is closed or admission fails.
    /// </summary>
    public Task Admit<T>(WireContract<T> contract, T message, CancellationToken token = default)
    {
        RaddleHost active;
        lock (gate)
        {
            if (withdrawn || runtime is null)
                throw new InvalidOperationException("Raddle is not accepting deliveries.");
            active = runtime;
            outstanding++;
        }

        // Serialization can call user code. Reserve a place in the drain first.
        Task completion;
        try
        {
            completion = active.Admit(contract, message, token);
        }
        catch
        {
            Finished();
            throw;
        }
        _ = ObserveAsync(completion);
        return completion;
    }

    private async Task ObserveAsync(Task completion)
    {
        // The caller keeps the original result, including its exception or token.
        await completion.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        Finished();
    }

    private void Finished()
    {
        lock (gate)
        {
            if (--outstanding == 0 && withdrawn)
                drained.TrySetResult();
        }
    }

    internal void Withdraw()
    {
        lock (gate)
        {
            withdrawn = true;
            if (outstanding == 0)
                drained.TrySetResult();
        }
    }

    internal Task StopAsync()
    {
        Withdraw();
        lock (gate)
            return shutdown ??= JoinAsync();
    }

    private async Task JoinAsync()
    {
        await drained.Task.ConfigureAwait(false);
        // Native stop cancels unfinished dispatch. Only call it after draining.
        // It also joins claimed handlers still unwinding after caller cancellation.
        if (runtime is not null)
            await runtime.DisposeAsync().ConfigureAwait(false);
    }
}
