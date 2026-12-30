using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace Raddle.Durable;

public enum PublishClaim { NoMatch = 0, Claimed = 1, Invalid = -1, Unavailable = -4, Uncertain = -5 }
public enum BrokerOutcome { NotAttempted, Confirmed, Unroutable, Failed, Uncertain }
public enum PublishSettlement { None, Completed, RetryScheduled, Dead, Stale, Uncertain }

public sealed record PublishResult(Guid MessageId, Guid? JobId, PublishClaim Claim,
    BrokerOutcome Broker, PublishSettlement Settlement);

// One trusted queue on the default exchange. No route discovery or provisioning.
public sealed partial class RabbitOutbox : IDisposable
{
    private readonly object gate = new();
    private readonly ProducerRoute route;
    private readonly byte[] pg, amqp, binding;
    private int stopping;

    public RabbitOutbox(ProducerRoute route, string postgresUrl, string rabbitUrl)
    {
        ArgumentNullException.ThrowIfNull(route);
        ArgumentException.ThrowIfNullOrEmpty(postgresUrl);
        ArgumentException.ThrowIfNullOrEmpty(rabbitUrl);
        if (route.Target != DurableTarget.RabbitMqOutbox)
            throw new ArgumentException("Expected a RabbitMQ outbox route.", nameof(route));
        this.route = route;
        binding = JsonSerializer.SerializeToUtf8Bytes(new { route.Source, route.Tenant, route.Destination },
            JsonSerializerOptions.Web);
        pg = Encoding.UTF8.GetBytes(postgresUrl);
        amqp = Encoding.UTF8.GetBytes(rabbitUrl);
    }

    public PublishResult Dispatch(PreparedAdmission message)
    {
        ArgumentNullException.ThrowIfNull(message);
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref stopping) != 0, this);
            if (message.Route != route)
                throw new ArgumentException("Publisher route mismatch.", nameof(message));
            Span<byte> report = stackalloc byte[18];
            report.Clear();
            var claim = (PublishClaim)PublishCore(pg, (uint)pg.Length, amqp, (uint)amqp.Length,
                binding, (uint)binding.Length, message.Bytes, (uint)message.Bytes.Length, report, (uint)report.Length);
            if (!Enum.IsDefined(claim)) claim = PublishClaim.Uncertain;
            if (claim != PublishClaim.Claimed)
                return new(message.MessageId, null, claim, BrokerOutcome.NotAttempted, PublishSettlement.None);

            var job = new Guid(report[..16], bigEndian: true);
            var broker = (BrokerOutcome)report[16];
            var settlement = (PublishSettlement)report[17];
            if (!Enum.IsDefined(broker)) broker = BrokerOutcome.Uncertain;
            if (!Enum.IsDefined(settlement) || settlement == PublishSettlement.None
                || (settlement == PublishSettlement.Completed && broker != BrokerOutcome.Confirmed))
                settlement = PublishSettlement.Uncertain;
            return new(message.MessageId, job, claim, broker, settlement);
        }
    }

    public void Dispose()
    {
        Interlocked.Exchange(ref stopping, 1);
        lock (gate)
        {
            CryptographicOperations.ZeroMemory(pg);
            CryptographicOperations.ZeroMemory(amqp);
        }
    }

    [LibraryImport("raddle_durable", EntryPoint = "raddle_durable_v1_publish")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static partial int PublishCore(ReadOnlySpan<byte> pg, uint pgLength,
        ReadOnlySpan<byte> amqp, uint amqpLength, ReadOnlySpan<byte> binding, uint bindingLength,
        ReadOnlySpan<byte> frame, uint frameLength, Span<byte> report, uint capacity);
}
