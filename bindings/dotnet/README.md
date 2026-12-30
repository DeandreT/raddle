# In-process native binding

The unpublished `native` workspace builds `raddle_native` as a `cdylib`. Its
[C header](native/include/raddle.h) and [internal .NET imports](src/Raddle/Interop/NativeMethods.cs)
define the v1 local send, publish and request/reply boundary. Each host runs an
inline `raddle_messaging::MessageBus` on one owned Tokio thread. The package-free
.NET 10 library starts its asynchronous pump with the host.

```csharp
using Raddle;

var greet = new WireContract<string>("example.greet", 1);
await using var host = new RaddleBuilder()
    .Handle(greet, async (name, token) =>
    {
        await Task.Delay(10, token);
        Console.WriteLine($"Hello, {name}!");
    })
    .Start();

Task completion = host.Admit(greet, "Ada"); // synchronous admission
await completion;                            // asynchronous handler completion
await host.StopAsync();                      // joins handlers and native work
```

`SendAsync` combines admission and completion. `PublishAsync` also succeeds
without subscribers. Register each subscriber with a distinct endpoint name.
Both methods follow all configured routes; Rust invokes inline destinations
sequentially for each message. A failure does not roll back successful siblings.
`RequestAsync` requires one destination and a matching `Respond` registration.
See the [console consumer](src/Consumer/Program.cs) for complete examples.

The host snapshots registrations at startup. Handlers can run concurrently across
messages. Create and dispose any per-delivery service scope inside the handler.
The managed pump preserves the first handler exception in `RaddleException.InnerException`.
`Status` carries the signed header code. Cancellation produces a cancelled task;
a dropped dispatch at its deadline produces `TimeoutException`. Dispose from
outside handlers and cancellation callbacks: awaiting shutdown inside one would
wait for itself. The pump releases operations even when callers stop awaiting.

## ASP.NET Core and Worker hosts

Reference [Raddle.Hosting](src/Raddle.Hosting/Raddle.Hosting.csproj) for
`IServiceCollection` integration. It uses the .NET 10 `Microsoft.AspNetCore.App`
shared framework, including for a generic Worker. The base `Raddle` library
keeps its existing framework requirements and owns all native imports.

```csharp
var greet = new WireContract<string>("example.greet", 1);
builder.Services.AddScoped<Greeting>();
builder.Services.AddRaddle(routes => routes.Handle<string, Greeting>(greet));
```

Implement `IDeliveryHandler<string>` on `Greeting`. Register handlers and their
dependencies as scoped services. Configure Raddle once, before hosted producers.
Inject `RaddleBus` into the producer and call `Task completion = bus.Admit(greet,
"Ada");`. The return means Rust accepted the send. Await `completion` to observe
the outcome. Each destination gets a new async scope, independent of any HTTP
request scope. The handler can await work inside that scope; the adapter awaits
its disposal before reporting the handler result.

`ApplicationStopping` closes intake. Calls before startup or after withdrawal
throw `InvalidOperationException`. An admission already in progress is included
in the drain. Stop waits for dispatch outcomes before invoking the underlying
cancel-and-join operation. Caller cancellations and dispatch deadlines still
apply: they can complete the caller's task while the handler unwinds. Shutdown
also joins those handlers and their scope disposal. A host shutdown timeout
does not detach them. Keep handlers cooperative, avoid awaiting host shutdown
inside a handler, and await `StopAsync` before disposing the root provider.

### Running the examples

Use the SDK and matching native library described under [Mixed execution](#mixed-execution).
From `bindings/dotnet`, choose `WorkerExample`, `WebExample` or `HostingControls`
as `app`. The examples require the .NET 10 ASP.NET Core runtime. The following
Linux commands assume `native_library` points to the matching `libraddle_native.so`.

```sh
app=WorkerExample
project="src/$app/$app.csproj"
dotnet restore "$project" --locked-mode
dotnet build "$project" -c Release --no-restore
out="src/$app/bin/Release/net10.0"
cp "$native_library" "$out/libraddle_native.so"
dotnet "$out/$app.dll"
```

- [WorkerExample](src/WorkerExample/Program.cs) sends once, reports admission
  and completion separately, then asks the generic host to stop.
- [WebExample](src/WebExample/Program.cs) accepts `POST /greet/Ada` at the
  advertised address. It waits for handler completion before returning HTTP 204.
  Stop it with Ctrl+C.
- [HostingControls](src/HostingControls/Program.cs) runs without a listener.
  It holds one send open while another completes, exercises failure and caller
  cancellation, then holds async disposal open during shutdown. It exits with
  an error on failed assertions, timeout or missing native library.

## Frames and ownership

Pass length-delimited UTF-8 JSON. A host configuration looks like:

```json
{"tenant":"local","source":"worker","contracts":[{"name":"orders.create","version":1}]}
```

Only trusted startup code sets `tenant` and `source` (defaults: `local` and
`dotnet`). Each registration binds one exact name and positive `u32` schema
version to one `endpoint` (default `managed`). Rust permits 256 endpoints and
16 destinations per contract. `HostOptions.Concurrency` (`concurrency`) defaults
to 32 to bound outstanding payload storage while allowing concurrent requests;
it follows the inline queue parallelism range 1–256. Full admission returns
`Full` immediately. `HostOptions.Deadline` (`deadline_ms`) defaults to 30 seconds
to bound abandoned waits and accepts whole milliseconds from 1 ms through 1 hour.
`PollIntervalMilliseconds` defaults to 2 ms to avoid spinning during active work;
idle hosts sleep until a submission or shutdown. Allow for polling and scheduling
latency when choosing a deadline.
Handles have meaning only within the loaded library. They confer no security
boundary between callers in the same process.

Submit a request with its expected reply contract:

```json
{"name":"orders.create","version":1,"payload":{"id":42},"reply":{"name":"orders.created","version":2}}
```

Omit `reply` for a send or set `publish` to true without `reply` for a publication.
`payload` is required and may be JSON `null`. Input
frames and canonical envelopes each have a 1 MiB limit. Bodies use Raddle's
plaintext JSON model. Encoding may change on reserialization; use strings for
values needing precision beyond JSON numbers supported by `serde_json::Value`.

1. `Create` returns the host ID. `Submit` copies and validates input and returns
   a positive operation ID on admission. `Result` reports the final dispatch
   outcome, including `NoRoute`. A successful send returns zero only after the
   handler completes.
2. Keep the pump active independently of callers awaiting results. `Take`
   returns a claim ID, `Pending` or `Closed`. Use the claim for `Delivery` and
   `Complete` only. `Delivery` returns `{"operation":...,"endpoint":...,"envelope":...,"reply":...}`.
   Use `operation` for caller correlation and `endpoint` for subscriber selection. Decode
   `envelope.payload` using `envelope.contract` and `envelope.version`.
   `reply` is null for a send. Query with an empty span, allocate the returned
   byte count, then read again. Check both results: cancellation can intervene.
   Short buffers stay unchanged. No native memory is loaned to managed code.
3. Await the handler and dispose its scope before calling `Complete`. Supply
   `Ok` with an empty span for send success, or a reply frame such as
   `{"name":"orders.created","version":2,"payload":{"id":42}}`. Rust derives
   correlation and causation from the active `MessageContext` and delivers the
   exact response through `ReplyHub`. `Result` returns a canonical reply envelope
   using the same size-query convention. An unexpected, missing or mismatched
   reply yields `Reply`. Valid completion consumes the claim, even when late.
4. Catch exceptions in managed code. Use `Handler` or `Cancelled` with no bytes
   for failed handlers. Malformed completion returns `Invalid` and leaves the
   claim open; report `Handler` with no bytes to finish it. Every caller must
   `Release` its operation once in `finally`, including abandoned waits.

## Cancellation and shutdown

`Cancel` signals unfinished dispatch. `Release` also abandons the result.
The dispatch deadline starts at native execution. Dropping the
Rust dispatch future closes the completion receiver. While a claimed handler
runs, query `Delivery` with an empty span and signal its cancellation token
on `Cancelled`. Cancellation cannot undo side effects. A claimed handler must
still finish and call `Complete`; a late `Cancelled` return releases its claim.

Call `Stop` to reject new work and cancel unfinished operations. Join the pump
and handler tasks and release the caller IDs. `Close` stops and joins the native
thread. It returns `Busy` while any caller or claimed handler remains; finish
those obligations and retry. Keep the library loaded until all calls have
returned and all hosts have closed. A blocked managed handler can delay shutdown.

## Mixed execution

Use the repository Rust toolchain and `native/Cargo.lock` with
`--manifest-path bindings/dotnet/native/Cargo.toml --locked --offline`.
The nested workspace depends on the repository's Rust crates by path. Run
its library tests with `cargo nextest run` and build the shared library with
`cargo build --release` using those same manifest and lock options.

Use SDK 10.0.114 from this directory. Restore `src/Consumer/Consumer.csproj`
in locked mode, then build it in Release with `--no-restore`. The project
reference compiles the library and its `LibraryImport` generator. Neither
project has a NuGet package dependency. For Linux x64, put the matching
`libraddle_native.so` beside `Consumer.dll`, then run `dotnet Consumer.dll`
from that output directory. Before creating the first host, the client checks
all ten v1 exports and binds every import to that same image. This checks the
export surface only. The caller must supply a trusted, matching build.

The consumer checks that a pre-cancelled admission leaves the only slot free,
then exercises delivery, reverse-order replies, fanout, cancellation, deadline
expiry and joined shutdown. Linux CI also runs a separate consumer process
with `--expect-incomplete-abi` against a test library missing `raddle_v1_close`.
It must report that missing export before calling any native operation.

Use `csharpier check src` with an existing installation for formatting checks.
For build diagnostics add `-bl:<private-path>` to the build. For a running
consumer use `dotnet-counters monitor --process-id <pid> --counters System.Runtime`
or `dotnet-trace collect --process-id <pid>` for targeted diagnostics.
