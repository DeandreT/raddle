using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Raddle.Durable.Hosting;

public enum HandlerDecision { Handled = 1, Retry = 2, Reject = 3 }
public enum ClaimStatus
{
    Claimed = 1, Empty = 0, Invalid = -1, Capacity = -3, Unavailable = -4,
    Uncertain = -5, Stale = -6, InvalidEnvelopeDead = -7,
}
public enum SettlementStatus
{
    Forgotten = 0, Completed = 1, RetryScheduled = 2, RejectedDead = 3, ExhaustedDead = 4,
    Invalid = -1, Unavailable = -4, Uncertain = -5, Stale = -6,
}

public sealed record InboxResult(ClaimStatus Claim, Guid? JobId = null, Guid? MessageId = null,
    HandlerDecision? Decision = null, SettlementStatus? Settlement = null)
{
    // No payload, exception message or stack trace crosses the observer boundary.
    public string? ConversionErrorType { get; init; }
}

public sealed record LocalDelivery<T>(Guid JobId, Guid MessageId, ProducerRoute Route,
    JsonElement Envelope, T Message);

public interface ILocalHandler<T>
{
    ValueTask<HandlerDecision> HandleAsync(LocalDelivery<T> delivery, CancellationToken stopping);
}

internal static partial class NativeInbox
{
    [LibraryImport("raddle_durable", EntryPoint = "raddle_durable_v1_claim")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial int Claim(ReadOnlySpan<byte> url, uint urlLength,
        ReadOnlySpan<byte> route, uint routeLength, Span<byte> output, uint capacity);

    [LibraryImport("raddle_durable", EntryPoint = "raddle_durable_v1_settle")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial int Settle(ReadOnlySpan<byte> token, int action);
}

// Register one service per dedicated contract/route. The host owns its loop.
public sealed class LocalInbox<T, THandler> : BackgroundService where THandler : class, ILocalHandler<T>
{
    private readonly IServiceScopeFactory scopes;
    private readonly IHostApplicationLifetime lifetime;
    private readonly ProducerRoute route;
    private readonly WireContract<T> contract;
    private readonly Action<InboxResult> observe;
    private readonly byte[] url;
    private readonly byte[] request;
    private readonly byte[] output = new byte[1_048_576 + 4096];
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web) { MaxDepth = 128 };

    public LocalInbox(IServiceScopeFactory scopes, IHostApplicationLifetime lifetime, ProducerRoute route,
        WireContract<T> contract, string postgresUrl, Action<InboxResult> observe, int leaseMilliseconds = 35_000)
    {
        if (route.Target != DurableTarget.LocalQueue || leaseMilliseconds is < 1000 or > 3_600_000)
            throw new ArgumentException("Expected a local queue and a lease of 1 second to 1 hour.");
        ArgumentNullException.ThrowIfNull(contract);
        ArgumentNullException.ThrowIfNull(observe);
        ArgumentException.ThrowIfNullOrEmpty(postgresUrl);
        this.scopes = scopes;
        this.lifetime = lifetime;
        this.route = route;
        this.contract = contract;
        this.observe = observe;
        url = Encoding.UTF8.GetBytes(postgresUrl);
        request = JsonSerializer.SerializeToUtf8Bytes(new
        {
            route.Source, route.Tenant, route.Destination, lease_ms = leaseMilliseconds,
        }, Json);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(
            stoppingToken, lifetime.ApplicationStopping);
        while (!stop.IsCancellationRequested)
        {
            var result = await PumpAsync(stop.Token).ConfigureAwait(false);
            observe(result);
            if (result.Claim is ClaimStatus.Invalid or ClaimStatus.Uncertain
                || result.Settlement is SettlementStatus.Invalid or SettlementStatus.Uncertain)
                throw new InvalidOperationException("Inbox stopped; reconcile the reported outcome.");
            if (result.Claim != ClaimStatus.Claimed || result.Settlement == SettlementStatus.Unavailable)
                await Task.Delay(250, stop.Token).ConfigureAwait(false);
        }
    }

    private async Task<InboxResult> PumpAsync(CancellationToken stopping)
    {
        int count = NativeInbox.Claim(url, (uint)url.Length, request, (uint)request.Length,
            output, (uint)output.Length);
        if (count <= 0)
            return new(Enum.IsDefined((ClaimStatus)count) ? (ClaimStatus)count : ClaimStatus.Uncertain);
        if (count <= 16 || count > output.Length)
            return new(ClaimStatus.Uncertain);

        int action = 0;
        int result;
        Guid? job = null, id = null;
        HandlerDecision? decision = null;
        string? conversionError = null;
        try
        {
            using var doc = JsonDocument.Parse(output.AsMemory(16, count - 16),
                new JsonDocumentOptions { MaxDepth = 132 });
            var root = doc.RootElement;
            if (root.GetProperty("tenant").GetString() != route.Tenant
                || root.GetProperty("source").GetString() != route.Source
                || root.GetProperty("destination").GetString() != route.Destination)
                throw new InvalidOperationException("Claim outside the configured route.");
            job = root.GetProperty("job_id").GetGuid();
            var envelope = root.GetProperty("envelope");
            id = envelope.GetProperty("id").GetGuid();
            if (!stopping.IsCancellationRequested)
                (decision, conversionError) = await DispatchAsync(job.Value, id.Value, envelope, stopping)
                    .ConfigureAwait(false);
            if (!stopping.IsCancellationRequested && decision.HasValue)
                action = (int)decision.Value;
        }
        finally
        {
            // Once settlement begins cancellation cannot detach or undo its commit.
            result = NativeInbox.Settle(output.AsSpan(0, 16), action);
            CryptographicOperations.ZeroMemory(output.AsSpan(0, count));
        }
        return new(ClaimStatus.Claimed, job, id, decision,
            Enum.IsDefined((SettlementStatus)result) ? (SettlementStatus)result : SettlementStatus.Uncertain)
        {
            ConversionErrorType = conversionError,
        };
    }

    private async ValueTask<(HandlerDecision? Decision, string? ConversionError)> DispatchAsync(Guid job, Guid id,
        JsonElement envelope, CancellationToken stopping)
    {
        if (envelope.GetProperty("contract").GetString() != contract.Name
            || envelope.GetProperty("version").GetUInt32() != contract.Version)
            return (HandlerDecision.Reject, null);
        var payload = envelope.GetProperty("payload");
        T? message;
        try { message = payload.Deserialize<T>(Json); }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            return (null, null);
        }
        catch (Exception error) when (error is not OutOfMemoryException and not AccessViolationException)
        {
            // Only the typed conversion runs inside this boundary. Do not dead-letter
            // an unexpected dependency or configuration failure as malformed input.
            var decision = error is JsonException or ArgumentException or FormatException or OverflowException
                ? HandlerDecision.Reject : HandlerDecision.Retry;
            return (decision, error.GetType().FullName);
        }
        if (message is null) return (HandlerDecision.Reject, null);
        try
        {
            await using var scope = scopes.CreateAsyncScope();
            var handler = scope.ServiceProvider.GetRequiredService<THandler>();
            stopping.ThrowIfCancellationRequested();
            var answer = await handler.HandleAsync(new(job, id, route, envelope.Clone(), message), stopping)
                .ConfigureAwait(false);
            return (Enum.IsDefined(answer) ? answer : HandlerDecision.Retry, null);
        }
        catch (Exception)
        {
            // Includes async scope disposal. Shutdown overrides retry with forget.
            return (HandlerDecision.Retry, null);
        }
    }

    // An expired host budget must not detach an in-flight handler or native call.
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(CancellationToken.None).ConfigureAwait(false);
        if (ExecuteTask is { } task)
        {
            try { await task.ConfigureAwait(false); }
            catch (OperationCanceledException) when (task.IsCanceled) { }
        }
    }

    public override void Dispose()
    {
        try { StopAsync(CancellationToken.None).GetAwaiter().GetResult(); }
        finally
        {
            CryptographicOperations.ZeroMemory(url);
            base.Dispose();
        }
    }
}
