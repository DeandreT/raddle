using Raddle;

if (args is ["--expect-incomplete-abi"])
{
    try
    {
        await using var unexpected = new RaddleBuilder()
            .Handle(new WireContract<int>("probe", 1), (_, _) => ValueTask.CompletedTask)
            .Start();
        throw new InvalidOperationException("Started a host with an incomplete ABI.");
    }
    catch (BadImageFormatException error) when (error.Message == "Raddle ABI v1 missing raddle_v1_close.")
    {
        Console.WriteLine(error.Message);
        return;
    }
}

await CancellationBeforeAdmissionAsync().WaitAsync(TimeSpan.FromSeconds(10));
Console.WriteLine("Pre-cancelled admission preserved the only slot.");
Console.WriteLine("Cancellation during serialization preserved the only slot.");
await ExerciseAsync().WaitAsync(TimeSpan.FromSeconds(30));
Console.WriteLine("Raddle managed consumer passed.");

static async Task CancellationBeforeAdmissionAsync()
{
    var route = new WireContract<IEnumerable<int>>("probe", 1);
    int calls = 0;
    await using var host = new RaddleBuilder()
        .Handle(
            route,
            (value, _) =>
            {
                Interlocked.Increment(ref calls);
                Require(value.Single() == 2);
                return ValueTask.CompletedTask;
            }
        )
        .Start(new HostOptions { Concurrency = 1 });

    var cancelled = new CancellationToken(canceled: true);
    try
    {
        _ = host.Admit(route, [1], cancelled);
        throw new InvalidOperationException("Pre-cancelled admission returned a task.");
    }
    catch (OperationCanceledException error) when (error.CancellationToken == cancelled) { }

    using var caller = new CancellationTokenSource();
    IEnumerable<int> CancelDuringSerialization()
    {
        caller.Cancel();
        yield return 1;
    }
    try
    {
        _ = host.Admit(route, CancelDuringSerialization(), caller.Token);
        throw new InvalidOperationException("Admitted despite cancellation during serialization.");
    }
    catch (OperationCanceledException error) when (error.CancellationToken == caller.Token) { }

    Require(caller.IsCancellationRequested && calls == 0);
    await host.Admit(route, [2]);
    await host.StopAsync();
    Require(calls == 1);
}

static async Task ExerciseAsync()
{
    var send = new WireContract<Order>("orders.create", 1);
    var published = new WireContract<Order>("orders.created", 1);
    var request = new WireContract<int>("orders.lookup", 2);
    var reply = new WireContract<Order>("orders.found", 1);
    var fail = new WireContract<int>("orders.fail", 1);
    var wait = new WireContract<int>("orders.wait", 1);
    var noRoute = new WireContract<Order>("orders.create", 2);
    var entered = Signal();
    var finish = Signal();
    var subscribers = new List<string>();
    var firstRequest = Signal();
    var secondRequest = Signal();
    var started = new[] { Signal(), Signal() };
    var cancelled = new[] { Signal(), Signal() };
    var allowExit = Signal();
    var order = new Order(42, "雪\0λ");

    Reject(() => new WireContract<int>("Bad", 1));
    Reject(() => new WireContract<int>("valid", 0));
    var builder = new RaddleBuilder()
        .Handle(
            send,
            async (value, token) =>
            {
                Require(value == order);
                entered.SetResult();
                await finish.Task.WaitAsync(token);
            }
        )
        .Respond(
            request,
            reply,
            async (id, token) =>
            {
                if (id == 1)
                {
                    firstRequest.SetResult();
                    await secondRequest.Task.WaitAsync(token);
                }
                return new Order(id, $"reply-{id}");
            },
            "lookup"
        )
        .Handle(
            fail,
            async (_, _) =>
            {
                await Task.Yield();
                throw new InvalidOperationException("handler failed");
            }
        )
        .Handle(
            wait,
            async (id, token) =>
            {
                started[id].SetResult();
                try
                {
                    await Task.Delay(Timeout.Infinite, token);
                }
                finally
                {
                    cancelled[id].SetResult();
                    if (id == 1)
                        await allowExit.Task;
                }
            }
        );
    Reject(() => builder.Handle(send, (_, _) => ValueTask.CompletedTask));
    foreach (var endpoint in new[] { "audit", "notify" })
    {
        builder.Handle(
            published,
            async (value, _) =>
            {
                await Task.Yield();
                Require(value == order);
                lock (subscribers)
                    subscribers.Add(endpoint);
            },
            endpoint
        );
    }

    await using var host = builder.Start();
    var completion = host.Admit(send, order);
    await entered.Task;
    Require(!completion.IsCompleted);
    finish.SetResult();
    await completion;
    await host.PublishAsync(published, order);
    Require(subscribers.Order().SequenceEqual(new[] { "audit", "notify" }));
    await host.PublishAsync(noRoute, order);
    Require((await Throws<RaddleException>(host.SendAsync(noRoute, order))).Status == -6);

    var first = host.RequestAsync(request, 1, reply);
    await firstRequest.Task;
    Require(await host.RequestAsync(request, 2, reply) == new Order(2, "reply-2"));
    secondRequest.SetResult();
    Require(await first == new Order(1, "reply-1"));
    var failure = await Throws<RaddleException>(host.SendAsync(fail, 0));
    Require(failure is { Status: -7, InnerException: InvalidOperationException });

    using var cancel = new CancellationTokenSource();
    var pending = host.SendAsync(wait, 0, cancel.Token);
    await started[0].Task;
    cancel.Cancel();
    await Throws<OperationCanceledException>(pending);
    await cancelled[0].Task;

    var stopping = host.SendAsync(wait, 1);
    await started[1].Task;
    var shutdown = host.StopAsync();
    await cancelled[1].Task;
    Require(!shutdown.IsCompleted);
    allowExit.SetResult();
    await Throws<OperationCanceledException>(stopping);
    await shutdown;
    await Throws<ObjectDisposedException>(host.SendAsync(send, order));

    await FanoutAsync(wait, cancelCaller: false);
    await FanoutAsync(wait, cancelCaller: true);
}

static async Task FanoutAsync(WireContract<int> wait, bool cancelCaller)
{
    using var caller = new CancellationTokenSource();
    var entered = Signal();
    var dropped = Signal();
    var exit = Signal();
    var late = 0;
    await using var timed = new RaddleBuilder()
        .Handle(
            wait,
            async (_, token) =>
            {
                entered.SetResult();
                try
                {
                    await Task.Delay(Timeout.Infinite, token);
                }
                finally
                {
                    dropped.SetResult();
                    await exit.Task;
                }
            },
            "first"
        )
        .Handle(
            wait,
            (_, _) =>
            {
                Interlocked.Increment(ref late);
                return ValueTask.CompletedTask;
            },
            "second"
        )
        .Start(new HostOptions { Concurrency = 1, Deadline = TimeSpan.FromSeconds(1) });
    var publication = timed.PublishAsync(wait, 0, caller.Token);
    try
    {
        await entered.Task;
        if (cancelCaller)
        {
            caller.Cancel();
            await Throws<OperationCanceledException>(publication);
            Require(publication.IsCanceled);
        }
        else
        {
            await Throws<TimeoutException>(publication);
            Require(!caller.IsCancellationRequested && publication.IsFaulted);
        }
        await dropped.Task;
        Require(!timed.StopAsync().IsCompleted);
    }
    finally
    {
        exit.SetResult();
    }
    await timed.StopAsync();
    Require(late == 0);
}

static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

static void Require(bool condition)
{
    if (!condition)
        throw new InvalidOperationException("Unexpected Raddle consumer outcome.");
}

static void Reject(Action action)
{
    try
    {
        action();
    }
    catch (ArgumentException)
    {
        return;
    }
    throw new InvalidOperationException("Invalid registration accepted.");
}

static async Task<T> Throws<T>(Task task)
    where T : Exception
{
    try
    {
        await task;
    }
    catch (T error)
    {
        return error;
    }
    throw new InvalidOperationException($"Expected {typeof(T).Name}.");
}

internal sealed record Order(int Id, string Label);
