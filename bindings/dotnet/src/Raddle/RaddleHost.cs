using System.Text.Json;
using Raddle.Interop;

namespace Raddle;

public sealed partial class RaddleHost : IAsyncDisposable
{
    private sealed class Operation
    {
        internal readonly TaskCompletionSource<byte[]> Completion = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal Exception? Failure;
        internal CancellationTokenRegistration Registration;
        internal CancellationToken Token;
    }

    private readonly Lock gate = new();
    private readonly SemaphoreSlim wake = new(0, 1);
    private readonly Dictionary<long, Operation> pending = [];
    private readonly Dictionary<Route, Handler> handlers;
    private readonly long host;
    private readonly int interval;
    private readonly Task pump;
    private bool stopping;

    internal RaddleHost(Dictionary<Route, Handler> handlers, HostOptions options)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.PollIntervalMilliseconds);
        if (options.Deadline.Ticks % TimeSpan.TicksPerMillisecond != 0)
            throw new ArgumentException("Use a whole number of milliseconds.", nameof(options));
        this.handlers = handlers;
        interval = options.PollIntervalMilliseconds;
        host = Check(
            NativeMethods.Create(
                Wire.Encode(
                    new
                    {
                        options.Tenant,
                        options.Source,
                        options.Concurrency,
                        deadline_ms = options.Deadline.Ticks / TimeSpan.TicksPerMillisecond,
                        contracts = handlers.Keys.ToArray(),
                    }
                )
            )
        );
        pump = Task.Run(PumpAsync);
    }

    /// <summary>Returns after native admission. Await the returned task for handler completion.</summary>
    public Task Admit<T>(WireContract<T> contract, T message, CancellationToken token = default) =>
        Submit(contract, message, null, false, token);

    public async Task SendAsync<T>(
        WireContract<T> contract,
        T message,
        CancellationToken token = default
    ) => await Admit(contract, message, token).ConfigureAwait(false);

    public async Task PublishAsync<T>(
        WireContract<T> contract,
        T message,
        CancellationToken token = default
    )
    {
        await Submit(contract, message, null, true, token).ConfigureAwait(false);
    }

    public async Task<TReply> RequestAsync<T, TReply>(
        WireContract<T> contract,
        T message,
        WireContract<TReply> reply,
        CancellationToken token = default
    )
    {
        ArgumentNullException.ThrowIfNull(reply);
        byte[] bytes = await Submit(contract, message, reply, false, token).ConfigureAwait(false);
        using var document = Parse(bytes);
        return document.RootElement.GetProperty("payload").Deserialize<TReply>(Wire.Json)!;
    }

    private Task<byte[]> Submit<T>(
        WireContract<T> contract,
        T message,
        object? reply,
        bool publish,
        CancellationToken token
    )
    {
        ArgumentNullException.ThrowIfNull(contract);
        token.ThrowIfCancellationRequested();
        var bytes = Wire.Encode(new { contract.Name, contract.Version, payload = message, reply, publish });
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(stopping, this);
            var operation = new Operation { Token = token };
            token.ThrowIfCancellationRequested();
            long id = Check(NativeMethods.Submit(host, bytes));
            operation.Registration = token.Register(() => NativeMethods.Cancel(host, id));
            pending.Add(id, operation);
            WakePump();
            return operation.Completion.Task;
        }
    }

    public Task StopAsync()
    {
        lock (gate)
        {
            if (!stopping)
            {
                Check(NativeMethods.Stop(host));
                stopping = true;
                WakePump();
            }
            return pump;
        }
    }

    public ValueTask DisposeAsync() => new(StopAsync());

    // All producers hold gate. The pump can only decrease the count.
    private void WakePump()
    {
        if (wake.CurrentCount == 0)
            wake.Release();
    }

    private static long Check(long status) =>
        status < 0 ? throw new RaddleException(status) : status;

    private static JsonDocument Parse(byte[] bytes) =>
        JsonDocument.Parse(bytes, new JsonDocumentOptions { MaxDepth = Wire.Json.MaxDepth });
}
