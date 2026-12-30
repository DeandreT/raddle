using Raddle.Interop;

namespace Raddle;

public sealed partial class RaddleHost
{
    private delegate long Read(long host, long id, Span<byte> buffer);

    private byte[] Copy(Read read, long id, long size)
    {
        if (size == 0)
            return [];
        var bytes = new byte[checked((int)Check(size))];
        if (Check(read(host, id, bytes)) != size)
            throw new InvalidDataException("Native frame changed during copy.");
        return bytes;
    }

    private sealed class Claim
    {
        internal readonly CancellationTokenSource Cancellation = new();
        internal Task Handler = Task.CompletedTask;
        internal Task? Callbacks;
    }

    private async Task PumpAsync()
    {
        Dictionary<long, Claim> active = [];
        while (true)
        {
            // Only the pump claims deliveries. User code and cancellation callbacks
            // run outside the pump so a synchronous handler cannot prevent shutdown.
            while (true)
            {
                long id = NativeMethods.Take(host);
                if (id == (long)NativeStatus.Closed || id == (long)NativeStatus.Pending)
                    break;
                Check(id);
                var claim = new Claim();
                active.Add(id, claim);
                claim.Handler = Task.Run(() => HandleAsync(id, claim.Cancellation.Token));
            }

            foreach (var (id, claim) in active)
            {
                if (!claim.Handler.IsCompleted)
                {
                    if (
                        claim.Callbacks is null
                        && NativeMethods.Delivery(host, id, []) == (long)NativeStatus.Cancelled
                    )
                        claim.Callbacks = claim.Cancellation.CancelAsync();
                    continue;
                }
                if (claim.Callbacks is { IsCompleted: false })
                    continue;
                await claim.Handler.ConfigureAwait(false);
                if (claim.Callbacks is { } callbacks)
                    await callbacks.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                claim.Cancellation.Dispose();
                active.Remove(id);
            }

            bool idle;
            lock (gate)
            {
                foreach (var (id, operation) in pending)
                {
                    long size = NativeMethods.Result(host, id, []);
                    if (size == (long)NativeStatus.Pending)
                        continue;
                    operation.Registration.Dispose();
                    byte[]? result = size >= 0 ? Copy(NativeMethods.Result, id, size) : null;
                    Check(NativeMethods.Release(host, id));
                    pending.Remove(id);
                    if (result is not null)
                        operation.Completion.SetResult(result);
                    else if (size == (long)NativeStatus.Cancelled)
                        operation.Completion.SetCanceled(operation.Token);
                    else if (size == (long)NativeStatus.Timeout)
                        operation.Completion.SetException(new TimeoutException("Raddle deadline elapsed."));
                    else
                        operation.Completion.SetException(new RaddleException(size, operation.Failure));
                }
                idle = pending.Count == 0 && active.Count == 0;
                if (stopping && idle)
                    break;
            }
            await wake.WaitAsync(idle ? Timeout.Infinite : interval).ConfigureAwait(false);
        }
        Check(NativeMethods.Close(host));
        wake.Dispose();
    }

    private async Task HandleAsync(long claim, CancellationToken token)
    {
        long operation = 0;
        byte[] reply = [];
        NativeStatus status = NativeStatus.Ok;
        try
        {
            var bytes = Copy(NativeMethods.Delivery, claim, NativeMethods.Delivery(host, claim, []));
            using var document = Parse(bytes);
            var frame = document.RootElement;
            operation = frame.GetProperty("operation").GetInt64();
            var envelope = frame.GetProperty("envelope");
            var route = new Route(
                envelope.GetProperty("contract").GetString()!,
                envelope.GetProperty("version").GetUInt32(),
                frame.GetProperty("endpoint").GetString()!
            );
            token.ThrowIfCancellationRequested();
            reply = await handlers[route](
                envelope.GetProperty("payload"),
                frame.GetProperty("reply"),
                token
            ).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            status = NativeStatus.Cancelled;
        }
        catch (Exception exception)
        {
            RememberFailure(operation, exception);
            status = NativeStatus.Handler;
        }

        long result = NativeMethods.Complete(host, claim, status, reply);
        if (result == (long)NativeStatus.Invalid)
        {
            RememberFailure(operation, new RaddleException(result));
            result = NativeMethods.Complete(host, claim, NativeStatus.Handler, []);
        }
        if (result != (long)NativeStatus.Cancelled)
            Check(result);
    }

    private void RememberFailure(long id, Exception exception)
    {
        lock (gate)
        {
            if (pending.TryGetValue(id, out var operation))
                operation.Failure ??= exception;
        }
    }
}
