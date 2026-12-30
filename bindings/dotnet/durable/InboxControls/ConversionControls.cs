using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Raddle;
using Raddle.Durable;
using Raddle.Durable.Hosting;

internal static class ConversionControls
{
    public static async Task RunAsync(string directory, string url, CancellationToken deadline)
    {
        var route = new ProducerRoute("orders-api", "shop", "orders.conversion", DurableTarget.LocalQueue);
        var wire = new WireContract<Order>("order.placed", 3);
        var inputs = new Dictionary<Guid, int>();
        var effects = new Effects(directory);
        using (var producer = new PostgresProducer(route, url))
        {
            foreach (int number in new[] { -1, -2, -3, 42 })
            {
                // Use the plain producer type so all four bodies are well-formed JSON.
                var now = DateTimeOffset.UtcNow;
                var frame = PreparedAdmission.Create(route, wire, new Order(number), Guid.NewGuid(), now, now);
                byte[] snapshot = frame.Export();
                using var doc = JsonDocument.Parse(snapshot);
                Require(doc.RootElement.GetProperty("payload").GetProperty("number").GetInt32() == number);
                inputs.Add(frame.MessageId, number);
                Require(!File.Exists(effects.PathFor(frame.MessageId)));
                using (var file = new FileStream(Path.Combine(directory, $"conversion-{number}.json"),
                    FileMode.CreateNew, FileAccess.Write, FileShare.None))
                {
                    file.Write(snapshot);
                    file.Flush(true);
                }
                Require(producer.Admit(frame) == new AdmissionResult(frame.MessageId, AdmissionStatus.Committed));
            }
        }

        var results = Channel.CreateUnbounded<InboxResult>();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(effects);
        builder.Services.AddScoped<CheckedHandler>();
        builder.Services.AddHostedService(provider => new LocalInbox<CheckedOrder, CheckedHandler>(
            provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<IHostApplicationLifetime>(), route,
            new WireContract<CheckedOrder>(wire.Name, wire.Version), url,
            row => { if (row.Claim != ClaimStatus.Empty) results.Writer.TryWrite(row); }));
        using var host = builder.Build();
        await host.StartAsync(deadline);
        var jobs = new Dictionary<Guid, Guid>();
        var counts = new Dictionary<int, int>();
        for (int i = 0; i < 8; i++)
        {
            var row = await results.Reader.ReadAsync(deadline);
            if (row.Claim != ClaimStatus.Claimed || row.MessageId is not Guid id || row.JobId is not Guid job
                || !inputs.TryGetValue(id, out int number))
                throw new InvalidOperationException("Unexpected conversion claim.");
            Require(job != Guid.Empty && (jobs.TryAdd(id, job) || jobs[id] == job));
            int count = counts[number] = counts.GetValueOrDefault(number) + 1;
            Console.WriteLine($"{number} {id} {job} {row.ConversionErrorType} {row.Decision} {row.Settlement}");
            switch (number)
            {
                case -1:
                case -2:
                    Require(count == 1 && row.Decision == HandlerDecision.Reject
                        && row.Settlement == SettlementStatus.RejectedDead);
                    Require(row.ConversionErrorType == (number == -1
                        ? typeof(ArgumentException).FullName : typeof(FormatException).FullName));
                    break;
                case -3:
                    Require(count <= 5 && row.ConversionErrorType == typeof(IOException).FullName
                        && row.Decision == HandlerDecision.Retry && row.Settlement == (count == 5
                            ? SettlementStatus.ExhaustedDead : SettlementStatus.RetryScheduled));
                    break;
                case 42:
                    Require(count == 1 && counts.ContainsKey(-1) && counts.ContainsKey(-2) && counts.ContainsKey(-3));
                    Require(row.Decision == HandlerDecision.Handled && row.Settlement == SettlementStatus.Completed
                        && row.ConversionErrorType is null);
                    break;
            }
        }
        await host.StopAsync();
        Require(jobs.Values.Distinct().Count() == 4 && counts[-3] == 5 && !results.Reader.TryPeek(out _));
        Require(effects.Calls == 1);
        foreach (var (id, number) in inputs)
        {
            if (number == 42) Require(File.ReadAllText(effects.PathFor(id)) == "42");
            else Require(!File.Exists(effects.PathFor(id)));
        }
    }

    private static void Require(bool ok)
    {
        if (!ok) throw new InvalidOperationException("Conversion fixture assertion failed.");
    }
}

internal sealed class CheckedOrder
{
    [JsonConverter(typeof(OrderNumberConverter))]
    public int Number { get; }

    [JsonConstructor]
    public CheckedOrder(int number)
    {
        if (number == -1) throw new ArgumentException("Invalid order number.");
        Number = number;
    }
}

internal sealed class OrderNumberConverter : JsonConverter<int>
{
    public override int Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
        reader.GetInt32() switch
        {
            -2 => throw new FormatException("Unsupported order format."),
            -3 => throw new IOException("Fixture dependency unavailable."),
            var number => number,
        };

    public override void Write(Utf8JsonWriter writer, int value, JsonSerializerOptions options) =>
        writer.WriteNumberValue(value);
}

internal sealed class Effects(string directory)
{
    public int Calls;
    public string PathFor(Guid id) => Path.Combine(directory, $"{id:D}.effect");
}

internal sealed class CheckedHandler(Effects effects) : ILocalHandler<CheckedOrder>
{
    public async ValueTask<HandlerDecision> HandleAsync(LocalDelivery<CheckedOrder> delivery, CancellationToken stopping)
    {
        Interlocked.Increment(ref effects.Calls);
        await File.WriteAllTextAsync(effects.PathFor(delivery.MessageId),
            delivery.Message.Number.ToString(System.Globalization.CultureInfo.InvariantCulture), stopping);
        return HandlerDecision.Handled;
    }
}
