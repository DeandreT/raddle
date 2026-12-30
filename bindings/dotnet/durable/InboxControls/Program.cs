using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Raddle;
using Raddle.Durable;
using Raddle.Durable.Hosting;

if (args.Length != 2 || args[0] is not ("seed" or "consume" or "conversion"
    or "ingress-store" or "ingress-duplicate" or "ingress-empty" or "ingress-invalid"
    or "ingress-conflict" or "ingress-uncertain" or "ingress-capacity" or "ingress-handle"
    or "ingress-before-commit" or "ingress-before-ack"
    or "publish-seed" or "publish-empty" or "publish-scope" or "publish-confirm" or "publish-return"
    or "publish-fail" or "publish-uncertain" or "publish-mark-failure" or "publish-crash" or "publish-recover"))
    throw new ArgumentException("Expected a control mode and an existing private fixture directory.");
string directory = Path.GetFullPath(args[1]);
string url = Console.ReadLine() ?? throw new InvalidOperationException("Missing private test database URL.");
if (args[0].StartsWith("publish-", StringComparison.Ordinal))
{
    PublisherControls.Run(args[0], directory, url);
    return;
}
var contract = new WireContract<Order>("order.placed", 3);
using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(3));
var token = deadline.Token;

if (args[0].StartsWith("ingress-", StringComparison.Ordinal))
{
    await IngressControls.RunAsync(args[0], directory, url, contract, token);
    return;
}

if (args[0] == "conversion")
{
    await ConversionControls.RunAsync(directory, url, token);
    return;
}

foreach (string scenario in new[] { "success", "retry", "reject", "exhaust", "cancel", "late", "late-fail" })
{
    string path = Path.Combine(directory, scenario);
    var route = new ProducerRoute("orders-api", "shop", "orders." + scenario, DurableTarget.LocalQueue);
    if (args[0] == "seed")
    {
        var now = DateTimeOffset.UtcNow;
        var frame = PreparedAdmission.Create(route, contract, new Order(42), Guid.NewGuid(), now, now);
        using (var file = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None))
        {
            file.Write(frame.Export());
            file.Flush(true);
        }
        using var producer = new PostgresProducer(route, url);
        Require(producer.Admit(frame) == new AdmissionResult(frame.MessageId, AdmissionStatus.Committed));
        Console.WriteLine($"{scenario} admitted {frame.MessageId}");
        continue;
    }

    using var snapshot = JsonDocument.Parse(File.ReadAllBytes(path));
    var saved = snapshot.RootElement;
    var probe = new Probe(route, saved.GetProperty("id").GetGuid(), saved.GetProperty("created_ms").GetInt64(),
        scenario, path + ".effect", token);
    Require(!File.Exists(probe.Effect));

    IHost HostFor(int lease)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(probe);
        builder.Services.AddScoped<OrderHandler>();
        builder.Services.AddHostedService(provider => new LocalInbox<Order, OrderHandler>(
            provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<IHostApplicationLifetime>(), route, contract, url,
            probe.Observe, lease));
        return builder.Build();
    }

    async Task Expect(SettlementStatus status)
    {
        var row = await probe.Results.Reader.ReadAsync(token);
        Console.WriteLine($"{scenario} {row.MessageId} {row.JobId} {row.Claim} {row.Decision} {row.Settlement}");
        Require(row.Claim == ClaimStatus.Claimed && row.MessageId == probe.Id
            && row.JobId == probe.Job && row.Settlement == status);
    }

    using var first = HostFor(scenario is "cancel" or "late" or "late-fail" ? 2000 : 35000);
    await first.StartAsync(token);
    if (scenario == "cancel")
    {
        await probe.Entered.Task.WaitAsync(token);
        Task stop = first.StopAsync();
        await probe.Cancelled.Task.WaitAsync(token);
        Require(!stop.IsCompleted && probe.Disposed == 0);
        probe.Release.TrySetResult();
        await stop.WaitAsync(token);
        await Expect(SettlementStatus.Forgotten);
        Require(probe.Disposed == 1 && File.Exists(probe.Effect));
        using var second = HostFor(35000);
        await second.StartAsync(token);
        await Expect(SettlementStatus.Completed);
        await second.StopAsync();
        Require(probe.Duplicates == 1);
    }
    else if (scenario is "late" or "late-fail")
    {
        await probe.Entered.Task.WaitAsync(token);
        using var second = HostFor(35000);
        await second.StartAsync(token);
        await probe.Successor.Task.WaitAsync(token);
        probe.Release.TrySetResult();
        await Expect(SettlementStatus.Stale);
        await first.StopAsync();
        probe.Finish.TrySetResult();
        await Expect(SettlementStatus.Completed);
        await second.StopAsync();
    }
    else
    {
        int retries = scenario switch { "retry" => 1, "exhaust" => 4, _ => 0 };
        for (int i = 0; i < retries; i++) await Expect(SettlementStatus.RetryScheduled);
        await Expect(scenario switch
        {
            "reject" => SettlementStatus.RejectedDead,
            "exhaust" => SettlementStatus.ExhaustedDead,
            _ => SettlementStatus.Completed,
        });
        await first.StopAsync();
    }
    int attempts = scenario switch { "success" or "reject" => 1, "exhaust" => 5, _ => 2 };
    Require(probe.Calls == attempts && probe.Disposed == attempts && probe.Errors == 0);
    Require(!probe.Results.Reader.TryPeek(out _));
    if (scenario is "reject" or "exhaust") Require(!File.Exists(probe.Effect));
    else Require(File.ReadAllText(probe.Effect) == probe.Id.ToString("D"));
}

static void Require(bool ok)
{
    if (!ok) throw new InvalidOperationException("Inbox fixture assertion failed.");
}

internal sealed record Order(int Number);

internal sealed class Probe(ProducerRoute route, Guid id, long created, string scenario,
    string effect, CancellationToken deadline)
{
    public ProducerRoute Route => route;
    public Guid Id => id;
    public long Created => created;
    public string Scenario => scenario;
    public string Effect => effect;
    public CancellationToken Deadline => deadline;
    public Guid? Job;
    public int Calls, Disposed, Duplicates, Errors;
    public readonly Channel<InboxResult> Results = Channel.CreateUnbounded<InboxResult>();
    public readonly TaskCompletionSource Entered = Signal(), Cancelled = Signal(), Release = Signal(),
        Successor = Signal(), Finish = Signal();
    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    public void Observe(InboxResult row)
    {
        if (row.Claim == ClaimStatus.Claimed && Volatile.Read(ref Disposed) == 0)
            Interlocked.Increment(ref Errors);
        if (row.Claim != ClaimStatus.Empty) Results.Writer.TryWrite(row);
    }
}

internal sealed class OrderHandler(Probe probe) : ILocalHandler<Order>, IAsyncDisposable
{
    private bool used;

    public async ValueTask<HandlerDecision> HandleAsync(LocalDelivery<Order> delivery, CancellationToken stopping)
    {
        int n = Interlocked.Increment(ref probe.Calls);
        var wire = delivery.Envelope;
        probe.Job ??= delivery.JobId;
        if (used || delivery.Route != probe.Route || delivery.JobId == Guid.Empty
            || delivery.JobId != probe.Job || delivery.MessageId != probe.Id || delivery.Message.Number != 42
            || wire.GetProperty("id").GetGuid() != probe.Id || wire.GetProperty("contract").GetString() != "order.placed"
            || wire.GetProperty("version").GetUInt32() != 3
            || wire.GetProperty("created_at").GetDateTimeOffset().ToUnixTimeMilliseconds() != probe.Created)
        {
            Interlocked.Increment(ref probe.Errors);
            return HandlerDecision.Reject;
        }
        used = true;
        if (probe.Scenario == "reject") return HandlerDecision.Reject;
        if (probe.Scenario == "exhaust") return HandlerDecision.Retry;
        if (probe.Scenario == "retry" && n == 1) throw new IOException("Fixture effect failed.");
        if (probe.Scenario is "late" or "late-fail")
        {
            if (n == 1)
            {
                probe.Entered.TrySetResult();
                await probe.Release.Task.WaitAsync(probe.Deadline);
                return probe.Scenario == "late" ? HandlerDecision.Handled : HandlerDecision.Reject;
            }
            probe.Successor.TrySetResult();
            await probe.Finish.Task.WaitAsync(probe.Deadline);
        }
        // A fixture-only idempotent effect, deliberately outside PostgreSQL.
        try
        {
            using var file = new FileStream(probe.Effect, FileMode.CreateNew, FileAccess.Write, FileShare.None);
            file.Write(System.Text.Encoding.ASCII.GetBytes(probe.Id.ToString("D")));
            file.Flush(true);
        }
        catch (IOException) when (File.Exists(probe.Effect))
        {
            if (File.ReadAllText(probe.Effect) != probe.Id.ToString("D")) throw;
            Interlocked.Increment(ref probe.Duplicates);
        }
        if (probe.Scenario == "cancel" && n == 1)
        {
            using var registration = stopping.Register(() => probe.Cancelled.TrySetResult());
            probe.Entered.TrySetResult();
            await probe.Release.Task.WaitAsync(probe.Deadline);
        }
        return HandlerDecision.Handled;
    }

    public async ValueTask DisposeAsync()
    {
        await Task.Yield();
        Interlocked.Increment(ref probe.Disposed);
    }
}
