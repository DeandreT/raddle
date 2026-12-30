using System.Text.Json;
using System.Text.Json.Nodes;
using Raddle;
using Raddle.Durable;

internal static class PublisherControls
{
    public static void Run(string mode, string directory, string pg)
    {
        var route = new ProducerRoute("orders-api", "shop", "orders.publish", DurableTarget.RabbitMqOutbox);
        string path = Path.Combine(directory, "publish.json");
        if (mode == "publish-seed")
        {
            var now = DateTimeOffset.UtcNow;
            var input = PreparedAdmission.Create(route, new WireContract<Order>("order.placed", 3),
                new Order(42), Guid.NewGuid(), now, now.AddSeconds(15), now.AddHours(1));
            using (var file = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                file.Write(input.Export());
                file.Flush(true);
            }
            using var producer = new PostgresProducer(route, pg);
            var admission = producer.Admit(input);
            Console.WriteLine(admission);
            Require(admission == new AdmissionResult(input.MessageId, AdmissionStatus.Committed));
            return;
        }

        var bytes = File.ReadAllBytes(path);
        var frame = PreparedAdmission.Restore(route, bytes);
        string amqp = Console.ReadLine() ?? throw new InvalidOperationException("Missing private broker URL.");
        using var publisher = new RabbitOutbox(route, pg, amqp);
        if (mode == "publish-scope")
        {
            foreach (var field in new[] { "created_ms", "available_ms", "expires_ms" })
            {
                var changed = JsonNode.Parse(bytes)!.AsObject();
                changed[field] = changed[field]!.GetValue<long>() - 1;
                var other = PreparedAdmission.Restore(route, JsonSerializer.SerializeToUtf8Bytes(changed));
                Require(publisher.Dispatch(other) == Empty(frame.MessageId));
            }
            var otherRoute = route with { Source = "other-api" };
            var foreign = JsonNode.Parse(bytes)!.AsObject();
            foreign["source"] = otherRoute.Source;
            var wrong = PreparedAdmission.Restore(otherRoute, JsonSerializer.SerializeToUtf8Bytes(foreign));
            try { publisher.Dispatch(wrong); }
            catch (ArgumentException) { return; }
            throw new InvalidOperationException("Foreign route accepted.");
        }
        if (mode == "publish-recover")
        {
            using var producer = new PostgresProducer(route, pg);
            Require(producer.Admit(frame) == new AdmissionResult(frame.MessageId, AdmissionStatus.Committed));
        }
        var result = publisher.Dispatch(frame);
        Console.WriteLine(result);
        if (mode == "publish-empty")
        {
            Require(result == Empty(frame.MessageId));
            return;
        }
        Require(result.MessageId == frame.MessageId && result.Claim == PublishClaim.Claimed
            && result.JobId is Guid job && job != Guid.Empty);
        switch (mode)
        {
            case "publish-crash":
                throw new InvalidOperationException("Expected witness exit 86 before settlement.");
            case "publish-return":
                Require(result.Broker == BrokerOutcome.Unroutable && result.Settlement == PublishSettlement.Dead);
                break;
            case "publish-fail":
                Require(result.Broker == BrokerOutcome.Failed && result.Settlement == PublishSettlement.RetryScheduled);
                break;
            case "publish-uncertain":
                Require(result.Broker == BrokerOutcome.Uncertain && result.Settlement == PublishSettlement.RetryScheduled);
                break;
            case "publish-mark-failure":
                Require(result.Broker == BrokerOutcome.Confirmed && result.Settlement == PublishSettlement.Uncertain);
                break;
            case "publish-confirm":
            case "publish-recover":
                Require(result.Broker == BrokerOutcome.Confirmed && result.Settlement == PublishSettlement.Completed);
                Require(publisher.Dispatch(frame) == Empty(frame.MessageId));
                break;
        }
    }

    private static PublishResult Empty(Guid id) =>
        new(id, null, PublishClaim.NoMatch, BrokerOutcome.NotAttempted, PublishSettlement.None);

    private static void Require(bool condition)
    {
        if (!condition) throw new InvalidOperationException("Publisher fixture assertion failed.");
    }
}
