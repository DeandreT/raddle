using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace Raddle.Durable;

public enum IngressStatus
{
    Empty = 0, Stored = 1, Duplicate = 2, Invalid = -1, IdentityConflict = -2,
    Capacity = -3, Unavailable = -4, Uncertain = -5,
}

public enum IngressSettlement { None, AckSubmitted, RejectSubmitted, Uncertain }

public sealed record IngressResult(IngressStatus Status, IngressSettlement Settlement,
    Guid? MessageId, Guid? JobId);

// One trusted queue maps to the same destination name in the local inbox.
public sealed class RabbitIngress<T> : IDisposable
{
    private readonly object gate = new();
    private readonly byte[] pg, amqp, binding;
    private int stopping;

    public RabbitIngress(ProducerRoute route, WireContract<T> contract, string postgresUrl, string rabbitUrl)
    {
        ArgumentNullException.ThrowIfNull(route);
        ArgumentNullException.ThrowIfNull(contract);
        ArgumentException.ThrowIfNullOrEmpty(postgresUrl);
        ArgumentException.ThrowIfNullOrEmpty(rabbitUrl);
        if (route.Target != DurableTarget.RabbitMqOutbox)
            throw new ArgumentException("Expected the trusted remote sender route.", nameof(route));
        var utf8 = new UTF8Encoding(false, true);
        foreach (string value in new[] { route.Source, route.Tenant })
            if (string.IsNullOrEmpty(value) || value.Contains('\0') || utf8.GetByteCount(value) > 128)
                throw new ArgumentException("Invalid ingress scope.", nameof(route));
        _ = new WireContract<T>(route.Destination, 1);
        LocalRoute = route with { Target = DurableTarget.LocalQueue };
        binding = JsonSerializer.SerializeToUtf8Bytes(new
        {
            route.Source, route.Tenant, route.Destination, contract = contract.Name, contract.Version,
        }, JsonSerializerOptions.Web);
        pg = utf8.GetBytes(postgresUrl);
        amqp = utf8.GetBytes(rabbitUrl);
    }

    public ProducerRoute LocalRoute { get; }

    public IngressResult Receive()
    {
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref stopping) != 0, this);
            Span<byte> report = stackalloc byte[33];
            report.Clear();
            var status = (IngressStatus)NativeIngress.ReceiveCore(pg, (uint)pg.Length, amqp, (uint)amqp.Length,
                binding, (uint)binding.Length, report, (uint)report.Length);
            var id = new Guid(report[..16], bigEndian: true);
            var job = new Guid(report[16..32], bigEndian: true);
            var settlement = (IngressSettlement)report[32];
            bool committed = status is IngressStatus.Stored or IngressStatus.Duplicate;
            if (!Enum.IsDefined(status) || committed != (job != Guid.Empty) || (committed && id == Guid.Empty))
                return new(IngressStatus.Uncertain, IngressSettlement.Uncertain, null, null);
            if (!Enum.IsDefined(settlement) || (settlement == IngressSettlement.AckSubmitted && !committed))
                settlement = IngressSettlement.Uncertain;
            return new(status, settlement, id == Guid.Empty ? null : id, committed ? job : null);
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
}

internal static partial class NativeIngress
{
    [LibraryImport("raddle_durable", EntryPoint = "raddle_durable_v1_receive")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial int ReceiveCore(ReadOnlySpan<byte> pg, uint pgLength,
        ReadOnlySpan<byte> amqp, uint amqpLength, ReadOnlySpan<byte> binding, uint bindingLength,
        Span<byte> report, uint capacity);
}
