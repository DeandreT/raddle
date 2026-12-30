using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace Raddle.Durable;

public enum DurableTarget
{
    LocalQueue,
    RabbitMqOutbox,
}

public enum AdmissionStatus
{
    Committed = 0,
    Invalid = -1,
    IdentityConflict = -2,
    Capacity = -3,
    Unavailable = -4,
    Uncertain = -5,
}

public sealed record AdmissionResult(Guid MessageId, AdmissionStatus Status);

// The application supplies this binding from trusted configuration, never from the payload.
public sealed record ProducerRoute(string Source, string Tenant, string Destination, DurableTarget Target);

public sealed class PreparedAdmission
{
    private readonly byte[] frame;
    internal ProducerRoute Route { get; }
    internal ReadOnlySpan<byte> Bytes => frame;
    public Guid MessageId { get; }

    private PreparedAdmission(ProducerRoute route, Guid id, byte[] bytes)
    {
        if (id == Guid.Empty || bytes.Length is 0 or > 1_048_576 || !Enum.IsDefined(route.Target))
            throw new ArgumentException("Invalid durable identity, target or frame size.");
        Route = route;
        MessageId = id;
        frame = bytes;
    }

    public static PreparedAdmission Create<T>(
        ProducerRoute route,
        WireContract<T> contract,
        T message,
        Guid messageId,
        DateTimeOffset created,
        DateTimeOffset available,
        DateTimeOffset? expires = null
    )
    {
        ArgumentNullException.ThrowIfNull(route);
        ArgumentNullException.ThrowIfNull(contract);
        var bytes = JsonSerializer.SerializeToUtf8Bytes(new
        {
            source = route.Source,
            tenant = route.Tenant,
            destination = route.Destination,
            remote = route.Target == DurableTarget.RabbitMqOutbox,
            id = messageId,
            contract = contract.Name,
            version = contract.Version,
            created_ms = created.ToUnixTimeMilliseconds(),
            available_ms = available.ToUnixTimeMilliseconds(),
            expires_ms = expires?.ToUnixTimeMilliseconds(),
            payload = message,
        }, JsonSerializerOptions.Web);
        return new(route, messageId, bytes);
    }

    public byte[] Export() => frame.ToArray();

    // Restore only a producer's own persisted bytes. Never reserialize the message on retry.
    public static PreparedAdmission Restore(ProducerRoute route, ReadOnlySpan<byte> snapshot)
    {
        if (snapshot.Length is 0 or > 1_048_576)
            throw new ArgumentException("Invalid snapshot size.", nameof(snapshot));
        byte[] copy = snapshot.ToArray();
        using var document = JsonDocument.Parse(copy);
        var root = document.RootElement;
        if (root.GetProperty("source").GetString() != route.Source
            || root.GetProperty("tenant").GetString() != route.Tenant
            || root.GetProperty("destination").GetString() != route.Destination
            || root.GetProperty("remote").GetBoolean() != (route.Target == DurableTarget.RabbitMqOutbox))
            throw new ArgumentException("Snapshot belongs to another producer route.", nameof(snapshot));
        return new(route, root.GetProperty("id").GetGuid(), copy);
    }
}

public sealed partial class PostgresProducer : IDisposable
{
    private readonly object gate = new();
    private readonly ProducerRoute route;
    private readonly byte[] url;
    private int stopping;

    public PostgresProducer(ProducerRoute route, string postgresUrl)
    {
        ArgumentNullException.ThrowIfNull(route);
        ArgumentException.ThrowIfNullOrEmpty(postgresUrl);
        this.route = route;
        url = Encoding.UTF8.GetBytes(postgresUrl);
    }

    // Synchronous by design: no detached operation can outlive the connection or caller.
    public AdmissionResult Admit(PreparedAdmission message)
    {
        ArgumentNullException.ThrowIfNull(message);
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref stopping) != 0, this);
            if (message.Route != route)
                throw new ArgumentException("Producer route mismatch.", nameof(message));
            var status = (AdmissionStatus)AdmitCore(url, (uint)url.Length, message.Bytes, (uint)message.Bytes.Length);
            return new(message.MessageId, Enum.IsDefined(status) ? status : AdmissionStatus.Uncertain);
        }
    }

    public void Dispose()
    {
        Interlocked.Exchange(ref stopping, 1);
        lock (gate)
            CryptographicOperations.ZeroMemory(url);
    }

    [LibraryImport("raddle_durable", EntryPoint = "raddle_durable_v1_admit")]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static partial int AdmitCore(
        ReadOnlySpan<byte> url, uint urlLength, ReadOnlySpan<byte> frame, uint frameLength
    );
}
