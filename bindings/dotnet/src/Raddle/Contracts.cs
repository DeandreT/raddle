using System.Text.Json;

namespace Raddle;

public sealed record WireContract<T>
{
    public string Name { get; }
    public uint Version { get; }

    public WireContract(string name, uint version)
    {
        Wire.ValidateName(name);
        ArgumentOutOfRangeException.ThrowIfZero(version);
        Name = name;
        Version = version;
    }
}

public sealed record HostOptions
{
    public string Tenant { get; init; } = "local";
    public string Source { get; init; } = "dotnet";
    public int Concurrency { get; init; } = 32;
    public TimeSpan Deadline { get; init; } = TimeSpan.FromSeconds(30);
    public int PollIntervalMilliseconds { get; init; } = 2;
}

public sealed class RaddleException : Exception
{
    public int Status { get; }

    internal RaddleException(long status, Exception? cause = null)
        : base($"Raddle dispatch failed: {(Interop.NativeStatus)status}.", cause)
    {
        Status = checked((int)status);
    }
}

internal static class Wire
{
    internal static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        MaxDepth = 128,
    };

    internal static void ValidateName(string name)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        if (
            name.Length > 128
            || name[0] is '.' or '-' or '_'
            || name.Any(c => !(char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c is '.' or '-' or '_'))
        )
            throw new ArgumentException("Invalid Raddle wire name.", nameof(name));
    }

    internal static byte[] Encode<T>(T frame) => JsonSerializer.SerializeToUtf8Bytes(frame, Json);
}

internal readonly record struct Route(string Name, uint Version, string Endpoint);

internal delegate ValueTask<byte[]> Handler(
    JsonElement payload,
    JsonElement expected,
    CancellationToken cancellation
);

public sealed class RaddleBuilder
{
    private readonly Dictionary<Route, Handler> handlers = [];

    public RaddleBuilder Handle<T>(
        WireContract<T> contract,
        Func<T, CancellationToken, ValueTask> handler,
        string endpoint = "managed"
    )
    {
        ArgumentNullException.ThrowIfNull(handler);
        return Add(
            contract,
            endpoint,
            async (payload, expected, token) =>
            {
                if (expected.ValueKind != JsonValueKind.Null)
                    throw new InvalidOperationException("This handler does not produce a reply.");
                await handler(payload.Deserialize<T>(Wire.Json)!, token).ConfigureAwait(false);
                return [];
            }
        );
    }

    public RaddleBuilder Respond<T, TReply>(
        WireContract<T> contract,
        WireContract<TReply> reply,
        Func<T, CancellationToken, ValueTask<TReply>> handler,
        string endpoint = "managed"
    )
    {
        ArgumentNullException.ThrowIfNull(reply);
        ArgumentNullException.ThrowIfNull(handler);
        return Add(
            contract,
            endpoint,
            async (payload, expected, token) =>
            {
                if (
                    expected.ValueKind != JsonValueKind.Object
                    || expected.GetProperty("name").GetString() != reply.Name
                    || expected.GetProperty("version").GetUInt32() != reply.Version
                )
                    throw new InvalidOperationException("Unexpected reply contract.");
                var value = await handler(payload.Deserialize<T>(Wire.Json)!, token)
                    .ConfigureAwait(false);
                return Wire.Encode(new { reply.Name, reply.Version, payload = value });
            }
        );
    }

    private RaddleBuilder Add<T>(WireContract<T> contract, string endpoint, Handler handler)
    {
        ArgumentNullException.ThrowIfNull(contract);
        Wire.ValidateName(endpoint);
        if (!handlers.TryAdd(new(contract.Name, contract.Version, endpoint), handler))
            throw new ArgumentException("Duplicate contract and endpoint.", nameof(endpoint));
        return this;
    }

    public RaddleHost Start(HostOptions? options = null) => new(new(handlers), options ?? new());
}
