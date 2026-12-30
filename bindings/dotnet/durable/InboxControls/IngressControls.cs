using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Raddle;
using Raddle.Durable;
using Raddle.Durable.Hosting;

internal static class IngressControls
{
    public static async Task RunAsync(string mode, string directory, string pg, WireContract<Order> contract,
        CancellationToken token)
    {
        var route = new ProducerRoute("orders-api", "shop", "orders.publish", DurableTarget.RabbitMqOutbox);
        var bytes = File.ReadAllBytes(Path.Combine(directory, "publish.json"));
        var frame = PreparedAdmission.Restore(route, bytes);
        if (mode == "ingress-handle")
        {
            using var saved = JsonDocument.Parse(bytes);
            var probe = new ReceiptProbe(frame.MessageId, route with { Target = DurableTarget.LocalQueue },
                Path.Combine(directory, "ingress.effect"), saved.RootElement);
            var results = Channel.CreateUnbounded<InboxResult>();
            var builder = Host.CreateApplicationBuilder();
            builder.Logging.ClearProviders();
            builder.Services.AddSingleton(probe);
            builder.Services.AddScoped<ReceivedOrderHandler>();
            builder.Services.AddHostedService(provider => new LocalInbox<Order, ReceivedOrderHandler>(
                provider.GetRequiredService<IServiceScopeFactory>(),
                provider.GetRequiredService<IHostApplicationLifetime>(), probe.Route, contract, pg,
                row => { if (row.Claim != ClaimStatus.Empty) results.Writer.TryWrite(row); }));
            using var host = builder.Build();
            await host.StartAsync(token);
            InboxResult result;
            try { result = await results.Reader.ReadAsync(token); }
            finally { await host.StopAsync(CancellationToken.None); }
            if (result.Settlement != SettlementStatus.Completed || result.MessageId != frame.MessageId
                || result.JobId is not Guid job || probe.Calls != 1 || File.ReadAllText(probe.Path) != job.ToString())
                throw new InvalidOperationException("Typed ingress effect mismatch.");
            Console.WriteLine(result);
            return;
        }

        string amqp = Console.ReadLine() ?? throw new InvalidOperationException("Missing private broker URL.");
        using var ingress = new RabbitIngress<Order>(route, contract, pg, amqp);
        var actual = ingress.Receive();
        Console.WriteLine(actual);
        var expected = mode switch
        {
            "ingress-store" => (IngressStatus.Stored, IngressSettlement.AckSubmitted),
            "ingress-duplicate" => (IngressStatus.Duplicate, IngressSettlement.AckSubmitted),
            "ingress-empty" => (IngressStatus.Empty, IngressSettlement.None),
            "ingress-invalid" => (IngressStatus.Invalid, IngressSettlement.RejectSubmitted),
            "ingress-conflict" => (IngressStatus.IdentityConflict, IngressSettlement.RejectSubmitted),
            "ingress-uncertain" => (IngressStatus.Uncertain, IngressSettlement.None),
            "ingress-capacity" => (IngressStatus.Capacity, IngressSettlement.None),
            _ => throw new InvalidOperationException("Expected a witness process exit."),
        };
        if ((actual.Status, actual.Settlement) != expected
            || (actual.Status is not (IngressStatus.Empty or IngressStatus.Invalid)
                && actual.MessageId != frame.MessageId)
            || (actual.Status is IngressStatus.Stored or IngressStatus.Duplicate) != actual.JobId.HasValue)
            throw new InvalidOperationException("Unexpected ingress outcome.");
    }
}

internal sealed record ReceiptProbe(Guid Id, ProducerRoute Route, string Path, JsonElement Frame)
{
    public int Calls;
}

internal sealed class ReceivedOrderHandler(ReceiptProbe probe) : ILocalHandler<Order>
{
    public ValueTask<HandlerDecision> HandleAsync(LocalDelivery<Order> delivery, CancellationToken stopping)
    {
        stopping.ThrowIfCancellationRequested();
        var header = delivery.Envelope.GetProperty("headers").GetProperty("dotnet-admission-v1").GetString();
        using var schedule = JsonDocument.Parse(header!);
        var values = schedule.RootElement;
        if (Interlocked.Increment(ref probe.Calls) != 1 || delivery.MessageId != probe.Id
            || delivery.Route != probe.Route || delivery.Message != new Order(42)
            || !values[0].GetBoolean() || values[1].GetString() != probe.Route.Destination
            || values[2].GetInt64() != probe.Frame.GetProperty("created_ms").GetInt64()
            || values[3].GetInt64() != probe.Frame.GetProperty("available_ms").GetInt64()
            || values[4].GetInt64() != probe.Frame.GetProperty("expires_ms").GetInt64())
            return ValueTask.FromResult(HandlerDecision.Reject);
        using var file = new FileStream(probe.Path, FileMode.CreateNew, FileAccess.Write, FileShare.None);
        file.Write(System.Text.Encoding.UTF8.GetBytes(delivery.JobId.ToString()));
        file.Flush(true);
        return ValueTask.FromResult(HandlerDecision.Handled);
    }
}
