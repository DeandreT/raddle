using Raddle;
using Raddle.Durable;

if (args.Length != 3 || args[0] is not ("first" or "lost-result" or "restart" or "capacity" or "numbers")
    || args[2] is not ("local" or "remote"))
    throw new ArgumentException("Expected first|lost-result|restart|capacity|numbers, a private snapshot path and local|remote.");

var target = args[2] == "local" ? DurableTarget.LocalQueue : DurableTarget.RabbitMqOutbox;
var opposite = args[2] == "local" ? DurableTarget.RabbitMqOutbox : DurableTarget.LocalQueue;
var route = new ProducerRoute("orders-api", "shop", "orders", target);
var contract = new WireContract<Order>("order.placed", 3);
var url = Console.ReadLine() ?? throw new InvalidOperationException("Missing private test database URL.");
using var producer = new PostgresProducer(route, url);

void Check(PreparedAdmission input, AdmissionStatus expected)
{
    var result = producer.Admit(input);
    if (result.MessageId != input.MessageId || result.Status != expected)
        throw new InvalidOperationException($"Expected {expected}, got {result.Status}.");
    Console.WriteLine($"{result.MessageId:D} {result.Status}");
}

if (args[0] == "numbers")
{
    var numeric = new WireContract<Invoice>("invoice.created", 1);
    var id = Guid.NewGuid();
    var now = DateTimeOffset.UtcNow;
    const string exact = "1.00000000000000001";
    PreparedAdmission InvoiceFrame(decimal amount, string text = exact) =>
        PreparedAdmission.Create(route, numeric, new Invoice([new Line(amount, text)]), id, now, now);

    void RejectPair()
    {
        foreach (var amount in new[] { 1.00000000000000001m, 1.00000000000000002m })
        {
            var invalid = InvoiceFrame(amount);
            var snapshot = invalid.Export();
            using var json = System.Text.Json.JsonDocument.Parse(snapshot);
            var token = json.RootElement.GetProperty("payload").GetProperty("lines")[0].GetProperty("amount");
            if (token.GetRawText() != amount.ToString(System.Globalization.CultureInfo.InvariantCulture))
                throw new InvalidOperationException("Producer rounded the decimal before admission.");
            Check(invalid, AdmissionStatus.Invalid);
            Check(PreparedAdmission.Restore(route, snapshot), AdmissionStatus.Invalid);
        }
    }

    RejectPair();
    var valid = InvoiceFrame(1.0m);
    using (var file = new FileStream(args[1], FileMode.CreateNew, FileAccess.Write, FileShare.None))
    {
        file.Write(valid.Export());
        file.Flush(flushToDisk: true);
    }
    Check(valid, AdmissionStatus.Committed);
    RejectPair(); // Same ID and otherwise identical body as the committed 1.0.
    Check(PreparedAdmission.Restore(route, File.ReadAllBytes(args[1])), AdmissionStatus.Committed);
    Check(InvoiceFrame(1.00m), AdmissionStatus.Committed);
    Check(InvoiceFrame(1.25m), AdmissionStatus.IdentityConflict);
    Check(InvoiceFrame(1.0m, "1.00000000000000002"), AdmissionStatus.IdentityConflict);
    return;
}

if (args[0] is "first" or "lost-result")
{
    var now = DateTimeOffset.UtcNow;
    var prepared = PreparedAdmission.Create(route, contract, new Order(42), Guid.NewGuid(), now, now.AddMinutes(5));
    byte[] saved = prepared.Export();
    using (var file = new FileStream(args[1], FileMode.CreateNew, FileAccess.Write, FileShare.None))
    {
        file.Write(saved);
        file.Flush(flushToDisk: true);
    }
    saved[0] = 0; // Mutating the exported copy must not affect the original.
    if (args[0] == "lost-result")
    {
        // The supervisor holds stdin open, observes the committed job from a second
        // connection and terminates this process before it records the outcome.
        var pending = producer.Admit(prepared);
        if (pending.Status != AdmissionStatus.Committed)
            throw new InvalidOperationException($"Admission failed: {pending.Status}.");
        _ = Console.ReadLine();
        throw new InvalidOperationException("Lost-result barrier released without termination.");
    }
    Check(prepared, AdmissionStatus.Committed);
    return;
}

var bytes = File.ReadAllBytes(args[1]);
var original = PreparedAdmission.Restore(route, bytes);
Check(original, AdmissionStatus.Committed);
if (args[0] == "capacity")
{
    var now = DateTimeOffset.UtcNow;
    Check(PreparedAdmission.Create(route, contract, new Order(43), Guid.NewGuid(), now, now),
        AdmissionStatus.Capacity);
    return;
}

using var document = System.Text.Json.JsonDocument.Parse(bytes);
var frame = document.RootElement;
var created = DateTimeOffset.FromUnixTimeMilliseconds(frame.GetProperty("created_ms").GetInt64());
var due = DateTimeOffset.FromUnixTimeMilliseconds(frame.GetProperty("available_ms").GetInt64());
PreparedAdmission Change(int number = 42, uint version = 3, int delay = 0) =>
    PreparedAdmission.Create(route, new WireContract<Order>(contract.Name, version),
        new Order(number), original.MessageId, created, due.AddMilliseconds(delay));
Check(Change(number: 43), AdmissionStatus.IdentityConflict);
Check(Change(version: 4), AdmissionStatus.IdentityConflict);
Check(Change(delay: 1), AdmissionStatus.IdentityConflict);
Check(PreparedAdmission.Create(route, contract, new Order(42), original.MessageId, created, due,
    due.AddHours(1)), AdmissionStatus.IdentityConflict);
Check(PreparedAdmission.Create(route, contract, new Order(42), original.MessageId,
    created.AddMilliseconds(1), due), AdmissionStatus.IdentityConflict);
Check(Change(delay: -300001), AdmissionStatus.Invalid);
foreach (var other in new[] {
    route with { Tenant = "another" }, route with { Source = "different" },
    route with { Destination = "other" }, route with { Target = opposite },
})
{
    try
    {
        PreparedAdmission.Restore(other, bytes);
        throw new InvalidOperationException("Cross-route restore accepted.");
    }
    catch (ArgumentException) { }
}
foreach (var changedRoute in new[] { route with { Destination = "other" }, route with { Target = opposite } })
{
    using var moved = new PostgresProducer(changedRoute, url);
    var changed = PreparedAdmission.Create(changedRoute, contract,
        new Order(42), original.MessageId, created, due);
    if (moved.Admit(changed).Status != AdmissionStatus.IdentityConflict)
        throw new InvalidOperationException("Producer ID was redirected.");
}
producer.Dispose();
try
{
    producer.Admit(original);
    throw new InvalidOperationException("Stopped producer accepted work.");
}
catch (ObjectDisposedException) { }

internal sealed record Order(int Number);
internal sealed record Invoice(Line[] Lines);
internal sealed record Line(decimal Amount, string Text);
