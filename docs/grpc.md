# Typed requests over protobuf gRPC

`raddle-grpc` connects generated protobuf services to registered runtime
handlers over standard gRPC/HTTP/2. It supports unary, server-streaming,
client-streaming, and bidirectional calls. The stable generic
`raddle.v1.Dispatch/Invoke` method also remains available for versioned JSON
application contracts.
Applications own listeners, TLS, connection policy, credential validation and
server task shutdown. The adapter does not start a listener automatically.

## Application protobuf services

Declare each method and its protobuf request and response alongside its application
schema. For example, [`telemetry.proto`](../crates/grpc/proto/examples/v1/telemetry.proto)
declares these four shapes:

```proto
service Telemetry {
  rpc Lookup (LookupRequest) returns (Reading);
  rpc Read (ReadRequest) returns (stream Reading);
  rpc Upload (stream Reading) returns (UploadSummary);
  rpc Exchange (stream ReadRequest) returns (stream Reading);
}
```

Generate Tonic server traits and clients with `tonic-prost-build` and Prost; see
the [vendored-protoc build script](../crates/grpc/build.rs). Keep the `.proto`
file as the client contract. Clients need no Raddle wire registration and can
generate stubs in any language their gRPC stack supports. Evolve schemas using
protobuf field numbers and compatibility rules; unrecognized fields are ignored
by ordinary Prost decode.

1. Implement `raddle::Request` for the generated unary and server/bidi input
   models. Set `Reply` to the generated protobuf response for unary, or a
   `Send + 'static` stream of `Result<ProtobufReply, DomainError>` for server/bidi.
   If the models live in a different crate, declare them in a contract crate
   you own so you can implement the local trait there.
2. Register handlers for `Authenticated<YourRequest>` using
   `RuntimeBuilder::handle`. Register client-stream inputs as
   `Authenticated<GrpcInput<Item, Reply, DomainError>>`; the handler polls the
   input and returns one typed reply. Poll until EOF before returning success.
3. Obtain `let typed = grpc.build().typed()` (retain the built `GrpcService` if
   you are also hosting generic Dispatch). Implement the generated service trait
   with `typed.unary`, `typed.server_streaming`, `typed.client_streaming` and
   `typed.bidirectional` as appropriate. The [Telemetry service
   shim](../crates/grpc/examples/support/telemetry.rs) shows the complete code.
4. Set both generated server message limits to `MAX_MESSAGE_BYTES`. Register
   the generated server using `typed.service(server, &[("MethodName",
   "permission.alias"), ...])` and pass the resulting `TypedService` to Tonic's
   `add_service`. Use the exact case-sensitive protobuf method names. A method
   omitted from the allowlist is unavailable regardless of its implementation.
   `TypedService::methods()` lists the configured method paths and permissions
   without inspecting request data.

The verifier and exact method permission run before the generated decoder or
stream handler starts. Credentials are removed from typed service requests;
identity always comes from the verified principal. Initial metadata plus any
request trailers share the bounds described below. For streaming requests,
trailers arrive after authentication and potentially after handlers have processed
items: forbidden or oversized trailers terminate the call, never replace identity,
and do not roll back effects already completed.

Server streams pull from the registered handler as transport capacity becomes
available, with Tonic's bounded codec/HTTP/2 buffering. Bidi calls drain each
request's replies before starting the next request. No adapter queue, independent
producer or collection of all input or output items is introduced. An input
decode/trailer failure cannot become a successful client-stream reply even if its
handler ignores the error. A request stream that closes without items can still
produce a single reply.

Clones of a built `GrpcService` and every service derived from its `typed()`
share the same RPC capacity. Typed permits last through response production and
terminal status, independently of the runtime's local handler permits. If
HTTP/2 flow control stops polling, a per-call deadline guard still releases the
source and admission. Its deadline trailer can reach the client only once
transport credit permits pending data to clear. Dropping a call drops its
remaining input, handler or reply stream and signals its `RpcContext`; handlers
should use that context for cooperative work. No other call is cancelled.

Use any generated client. In Rust, `GrpcCall` can add explicit bearer metadata,
apply a local whole-call deadline, and classify failures without losing the
original Tonic status, error details or trailing metadata:

```rust,ignore
let mut call = GrpcCall::new(bearer, Duration::from_secs(5))?;
let request = call.request(ReadRequest { sensor: "temperature".into(), limit: 3 });
let mut replies = call.stream(client.read(request)).await?.into_inner();
while let Some(reading) = replies.message().await? {
    println!("{} #{}", reading.sensor, reading.sequence);
}
```

Use `finish` for single responses, including client streaming, and `stream`
for server streaming or bidi. For streaming requests, wrap the input stream
with `call.request(input)`; closing the producer half does not discard pending
responses. A streaming terminal error may follow successful items and is
reported by `message` (or the `Stream` implementation). Dropping the
`ClientStream` also cancels an open request half; dropping only raw Tonic
response consumption while keeping a bidi sender open does not guarantee reset.
A custom status
classification returning `None` falls back to the default mapping. Pass the
final future after any application-owned resilience layer, so classification
does not change which remote errors that layer receives.

With `messaging`, `GrpcCall::with_message_context` can copy diagnostic
correlation, tenant, message, parent and conversation metadata from an existing
`MessageContext`. Explicit initial metadata takes precedence. The receiving
adapter exposes a valid correlation UUID in `RpcContext`, and scoped handlers
inherit it in their new envelope. It does not accept tenant identity, parent
or conversation authority from those headers.

Run the [loopback Telemetry example](../crates/grpc/examples/telemetry.rs) with
`cargo run -p raddle-grpc --example telemetry`. It uses an ephemeral listener
and fixture credentials.

### Select a verified tenant

The default for every call is `Principal::tenant()`, set by the credential
verifier. To let a caller choose another tenant it already belongs to, return a
principal with `Principal::with_tenant_grant(tenant, permissions)` from that
verifier. Supply each tenant's permissions independently from trusted grants.
Then opt the generated service into metadata selection:

```rust,ignore
let selection = TenantSelection::metadata("x-workspace", MissingTenant::UseVerifiedDefault)?;
let service = typed.service(server, &[("Lookup", "lookup.read")])?
    .with_tenant_selection(selection);
```

One initial `x-workspace` value selects an exact, case-sensitive tenant ID.
Use `MissingTenant::Reject` if the configured field is mandatory. Missing
mandatory, malformed or duplicate values return `InvalidArgument`; an
ungranted tenant or missing permission in the selected tenant returns
`PermissionDenied`. Authentication still runs first. A selected tenant's
permissions replace the default tenant's permissions for that call.
The selected identity reaches the typed handler and the logical-key check.
Other services, generic Dispatch, and peer services without this opt-in
continue using the verifier's default tenant.

This is the native counterpart of the explicit metadata selection and
required/fallback options in [Wolverine V6.62.0 gRPC tenant detection][grpc-tenants].
Raddle does not automatically use `tenant-id` as a selector or assign a
tenant that the verifier has not granted.

[grpc-tenants]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/docs/guide/grpc/multi-tenancy.md

### Endpoint diagnostics

Use `TypedGrpc::service_with_descriptors` to report the protobuf contract as
well as the route. Generate a `FileDescriptorSet` in the same build as the
Tonic server (`prost_build::Config::file_descriptor_set_path`), and pass its
bytes alongside the existing method allowlist. A missing or ambiguous service
or a method missing from that schema fails registration. The allowlist drives
both request admission and `TypedService::endpoint_descriptors()`.

Read the descriptors from the same configured service instances you give to
Tonic. The serializable results include the canonical path, input and output
protobuf type names, streaming directions and permission alias. A streaming
type names an individual item. The native peer builder supplies its schema
automatically. For generic Dispatch, `GrpcService::endpoint_descriptor()`
describes `/raddle.v1.Dispatch/Invoke` and `registered_contracts()` lists the
JSON-in-protobuf contracts actually enabled on that service.

These local diagnostics do not inspect listeners or infer where hand-written
methods dispatch. A descriptor does not attest that the application has
started its listener or registered a corresponding runtime handler. The
path-only `service` registration remains available; neither registration
publishes a gRPC reflection service or enables dynamic discovery.

### Public errors and validation details

Generated shims can call `typed.validate(&request, validate)` before they
invoke a unary or server-streaming handler. The validator receives the
decoded message, verified principal, and call context. Return a `Rejection`
to skip execution. For client-streaming and bidi requests, validate individual
items as the handler reads them; there is no decoded single body at call setup.

The default typed bridge returns fixed error messages and never includes a
handler's `Display` text. Install an `ErrorPolicy` with
`GrpcBuilder::with_error_policy` to map exact domain error types. Plain mappings
use the most recent registration for the same Rust type. Rich providers run
in registration order and use the first result; they can inspect the verified
principal and call context, or return `None` to defer. An optional final opaque
`ErrorInfo` provider precedes the plain table. The generic Dispatch error
contract is unchanged.

Use a `Rejection` with a fixed public message and `RichDetail::bad_request` for
structured validation errors. Clients decode ordinary
[`google.rpc.Status`](https://cloud.google.com/apis/design/errors#error_model)
from `grpc-status-details-bin` and unpack the `Any` as `google.rpc.BadRequest`
or the application's public detail type. Include field names and public
validation rules, never submitted values, private errors or database diagnostics.
The adapter emits at most 16 detail messages and 4096 encoded rich-status bytes;
an oversized group is omitted while preserving the original code and message.
On output streams, a rich error arrives as the final status after any previous
items, and `RpcFailure::status` preserves those raw details.

### Unary method middleware

For an application-generated unary method, store a
`typed.unary_method(middleware).with_validation(validate)` on the service and
delegate that method to `UnaryMethod::invoke(request)`. Mount it with the usual
`typed.service` allowlist. The validator is optional; when present it runs
after authentication, any mounted tenant selection, and method permission,
before `UnaryMiddleware::before`. The normal runtime handler follows `before`;
`after` sees only a successful, size-checked reply. The hooks all see the
verified principal for that call.

The hooks run inside the call budget and apply only to the generated method
that delegates to this configuration. A validation refusal can release an
opt-in logical key under the existing pre-dispatch rule; a middleware refusal
retains it because middleware may already have performed work. Once `before`
starts, `UnaryMiddleware::finally` runs synchronous cleanup once as the
middleware exits, even if the RPC deadline drops its future. It does not run
on pre-middleware refusal or acknowledge delivery. Streaming methods and
scoped transactional invocation keep their existing entry points.

### Enrolled persistence

Enable the `messaging` feature to invoke the application's existing
`ScopedRegistration<M, H>` from a generated unary method using
`typed.scoped_unary(request, &bus, &registration, map_request)`. The request
mapping explicitly converts the protobuf model to the registered wire business
contract. For saga calls, validate the saga identity in the protobuf body; a
`saga-id` metadata field does not select the saga.

To use different stores, create a `BusBuilder::scoped` registration for each
store and bind the corresponding registration to each generated service when
mounting it. The supplied `Store` is where the handler's SQL and its returned
outgoing work commit together. Configure the durable destinations and any
outbox worker or flush for that store as well. Use the verifier-derived
`MessageContext` origin for tenant-scoped data, and the `Scope` given by the
bus for handler SQL. Request metadata does not choose the store. Each invocation
uses a single store transaction.

This explicit registration covers the downstream handler boundary of
[Wolverine's ancillary store routing][ancillary-stores]. Raddle does not discover
stores by assembly or namespace or apply CLR parameter attributes.

[ancillary-stores]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/docs/guide/durability/marten/ancillary-stores.md

The gRPC service does not open, commit, or retry a business transaction. A
successful response follows the scoped commit; the host remains responsible
for cancellation cleanup and outbox work. If the root committed but a separate
post-commit phase failed, the response still contains the committed reply and
`raddle-post-commit: incomplete`. A lost response or transport deadline is
not a rollback acknowledgment. The same scoped handler can also be used by
normal configured bus routes.

### Logical idempotency keys

With `messaging`, create a `LogicalRpcStore` from the application's PostgreSQL
pool and provision its table with `migrate`. On a `TypedService`, call
`require_idempotency("CreateOrder", "Idempotency-Key", window, store)` before
mounting it. The configured header name is case-insensitive. Clients supply
one nonempty key in initial metadata; it is scoped to the exact method and
verified tenant. Missing or ambiguous keys get `InvalidArgument`. A duplicate
gets `AlreadyExists` and does not invoke a handler or replay a previous reply.

The claim commits before decoding and forwarding the request. A rejection
returned by a side-effect-free `typed.validate` before dispatch releases its
own fenced claim before the error is sent. Once a typed bridge takes over
dispatch, a handler error, partial response, timeout, or disconnect leaves the
claim until expiry. An error code does not prove that earlier work rolled back,
including work for earlier bidi items. Unclassified refusals also retain the
claim. The window covers at least the adapter's admitted budget; `prune_expired`
removes a bounded page of expired claims.

Use keys with the ordinary typed runtime bridges whose futures are owned by the
adapter. A keyed request to `typed.scoped_unary` returns `FailedPrecondition`
before mapping or submitting work, because the host can still be committing
or flushing after the RPC ends. Keep enrolled routes unkeyed. A logical claim
is separate from any business transaction; use stable business identities and
application deduplication for work outside the adapter's lifetime.

### Call tracing

Mounted protobuf services emit a `grpc.server` span through the application's
`tracing` subscriber once a call passes route and ingress admission. It records
the protobuf method path, terminal gRPC status code, and trace and span IDs.
Correlation is recorded if present; tenant is recorded only after verification
and authorization. Credentials, bodies and status messages are not recorded.
The span stays open through the response body, including terminal trailers,
disconnects and deadline cleanup. The ordinary typed bridges run the existing
`raddle.invoke` span under it and use `grpc.output` for streamed handler output.

Typed services accept one valid W3C version `00` `traceparent`. Absent, invalid
or duplicate values start a new local trace. To continue a call on a second
endpoint, use `GrpcCall::with_trace_context(request.context())` with a generated
client. An explicit outgoing `traceparent` wins. Trace context is independent of
message correlation and tenant authorization. The application owns exporting
spans and choosing sampling policy; this adapter does not configure an
OpenTelemetry pipeline or propagate `tracestate`.

## Native gRPC peer transport

[`raddle.peer.v1.Peer`](../crates/grpc/proto/raddle/v1/peer.proto) carries Raddle
envelopes between peers, separately from application-specific protobuf methods
and generic `Dispatch`. The envelope field uses the native canonical Raddle
encoding, including original identity, contract/version, correlation and
causation. This is a native Raddle wire contract.

The protobuf frame carries canonical Raddle envelope bytes; a bare protobuf
body or an unregistered contract/version is refused. With a durable receive
route, an `Accepted` receipt confirms committed custody, while the job may
still be waiting for application execution. The application owns the
listener and channel. After a receiver restart, retry an unconfirmed
delivery with its original envelope; the receiving store can recognize
already committed custody. `PeerClient` does not automatically replay it.

- Use `PeerBuilder` with the built gRPC server's `TypedGrpc` and a
  `PeerConsumer`. The resulting generated service uses the same verifier,
  admission and deadline. Configure explicit, separate permission aliases for
  `Ping`, send/batch, and inline call. `Ping` checks the peer endpoint; it
  does not qualify storage readiness.
- `Send` and `SendBatch` return per-message `Accepted`, `Retry` or `Rejected`.
  A consumer returns `Accepted` only after it owns the dispatch. A configured
  durable bus route commits custody before acknowledgment; a buffered route
  confirms volatile custody. Batch members are processed in order with
  independent outcomes, bounded to 64 members and the 1 MiB encoded RPC limit.
  Retain original identities for unconfirmed messages. Never replay confirmed
  siblings solely because another member failed.
- Register `Call` request contracts explicitly through `PeerBuilder::request`
  and ordinary `Authenticated<M>` handlers. Inline calls do not fall back to
  remote execution at the receiving peer. The caller validates the reply
  contract and checks that correlation and causation both point to the request.
- `PeerClient` uses explicit endpoint aliases, configured channels, bearer
  credentials, and one whole-operation budget. It implements confirmed
  `raddle::transport::Transport`. With `messaging`, use `BusPeerConsumer` for
  receive/path selection and register the client as the publishing transport
  and `RemoteInvoker`. Remote invocation checks the originating trusted tenant
  against the configured endpoint's credential tenant. Publishing routes
  choose fixed credentials by alias; the application must configure routing
  accordingly. Use authenticated TLS across trust boundaries.

The local `peer_process` gate runs a sender and a separate receiver process
against an owned PostgreSQL fixture. It verifies the native envelope and
tenant scope, a blocked commit before acknowledgment, independent batch
receipts, inline reply correlation, and outbox settlement after a graceful
stop and reconnect. Run it with a disposable Unix-socket `DATABASE_URL`:

```sh
cargo test --locked -p raddle-grpc --features messaging --test peer_process \
  -- --ignored --nocapture
```

The behavioral reference is Wolverine V6.62.0's
[`WolverineTransport`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine.Grpc/Internals/wolverine.proto).
The local gate exercises `raddle.peer.v1.Peer`; it does not exercise
Wolverine's envelope serializer, batch acknowledgment or CLR runtime.

## Stable generic Dispatch contract

The included [`raddle/v1/dispatch.proto`](../crates/grpc/proto/raddle/v1/dispatch.proto)
defines one unary RPC, `/raddle.v1.Dispatch/Invoke`:

```proto
service Dispatch {
  rpc Invoke (InvokeRequest) returns (InvokeReply);
}
message InvokeRequest {
  string contract = 1;
  uint32 version = 2;
  bytes json = 3;
}
message InvokeReply {
  bytes json = 1;
}
```

The package is `raddle.v1`. These protobuf field numbers and route are the stable
generic transport contract. `contract` and positive `version` identify the
application's `WireMessage::NAME` and `VERSION`; JSON bytes follow that request's
Serde schema. Reply JSON follows `Request::Reply`. This bridge deliberately does
not generate a per-command protobuf schema. Non-Rust clients generate their
normal gRPC stub from the included `.proto` and implement the registered JSON
application schemas. The outer protobuf package version is separate from each
application schema version. There is no implicit upcasting, reflection, schema
discovery, streaming, durable acceptance or automatic retry.

## Generic Dispatch assembly

Register ordinary handlers for this adapter's `Authenticated<M>` wrapper, then
explicitly expose each wire contract and its required permission alias:

```rust,no_run
use std::convert::Infallible;
use raddle::{Request, RuntimeBuilder};
use raddle::wire::WireMessage;
use raddle_grpc::{Authenticated, Authenticator, GrpcBuilder, GrpcService};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Greeting { name: String }
impl Request for Greeting {
    type Reply = String;
    type Error = Infallible;
}
impl WireMessage for Greeting {
    const NAME: &'static str = "greeting.say";
    const VERSION: u32 = 1;
}

fn assemble(auth: impl Authenticator)
    -> Result<GrpcService, Box<dyn std::error::Error>>
{
    let mut handlers = RuntimeBuilder::default();
    handlers.handle(|request: Authenticated<Greeting>| async move {
        // Repository access must be scoped to request.principal().tenant().
        // request.context() carries the monotonic deadline/cancellation signal.
        Ok(format!("Hello, {}", request.message().name))
    })?;
    let mut grpc = GrpcBuilder::new(handlers.build(), auth).with_capacity(64)?;
    grpc.request::<Greeting>("greeting.invoke")?;
    Ok(grpc.build())
}
```

Add the returned service to an application-owned `tonic::transport::Server` with
`add_service`. The normal bounded `Runtime::invoke` path executes each registered
`Authenticated<M>` handler; no parallel executor bypasses runtime admission.
Missing runtime handlers are reported as unavailable, not dynamically installed.

The application chooses TLS settings and enables its Tonic TLS provider/features
when using `Server::tls_config` or a TLS client channel. Bearer authentication
does not encrypt credentials; use TLS across trust boundaries. Plaintext
loopback and the opt-in local CA test cover the socket and TLS handshake
separately. The latter checks that an absent trust root or wrong hostname fails
before the gRPC authenticator runs.

## Authentication and ownership

`GrpcBuilder::new` requires an `Authenticator`; there is no anonymous default.
Async closures accepting an owned token and returning
`Result<Principal, AuthenticationError>` implement it automatically. Verify the
credential's signature, issuer, audience, validity and application authorization
using the application's real identity system before constructing a principal.
Token presence or a caller-provided tenant is not verification. Tokens are not
logged, echoed, or included in domain/serialization error messages by the adapter.

`Principal::new` validates bounded tenant and subject identifiers and an explicit
list of permission aliases. Each is 1–128 printable ASCII bytes without spaces;
permission aliases use the core's lowercase wire-name syntax and at most 128
distinct entries. An empty permission list is valid but grants no invocation
rights. Aliases have exact equality semantics, not wildcards or patterns.

`request::<M>("permission.alias")` exposes only the exact registered contract and
version, requiring that exact permission from the verified principal. There are
at most 256 registrations. Registration rejects malformed names, zero versions,
duplicates and invalid policy before altering the builder.

`authorization: Bearer <token>` in the initial metadata is the only credential
input. Duplicate initial bearer fields and trailer-only credentials are rejected
before credential verification. Generic Dispatch also rejects trailing bearer
fields before verification; a streaming method cannot verify a trailer that
has not arrived, so it rejects such a field while reading the stream.
Caller metadata such as `x-tenant`, `x-subject`, roles or
permissions is never mapped to trusted ownership. The wrapper's fields and
constructor are private; handlers obtain identity only from the verifier-created
principal. This adapter does not automatically filter SQL: application handlers
must use that trusted tenant when accessing tenant-owned data.

## Bounds and status contract

Each encoded protobuf request/reply is capped at **1 MiB**, excluding gRPC's
five-byte frame prefix. JSON has a slightly smaller limit, **1 MiB minus 256
bytes**, leaving bounded room for the protobuf envelope. Request decoding is
bounded before handler execution; response serialization writes through a
capped buffer rather than allocating an unbounded serialized reply. Serde's
normal JSON recursion limit remains enabled. Custom application serializers,
deserializers and handlers must remain cooperative and resource-conscious.

Initial metadata and request trailers share a limit of 32 fields and 8192 bytes,
counting names, values and 32 bytes of per-field overhead, including standard
transport fields. The service checks initial headers before decoding a body and
inspects trailer frames before Tonic merges their metadata. Repeated names across
initial headers and trailers each consume the budget; overwriting a name cannot
hide its original cost. Trailing credentials and timeout fields are rejected
when read. Other bounded request trailers remain supported.
The application should also set
`Server::http2_max_header_list_size` and connection/stream limits: HTTP/2 header
decompression occurs before the adapter sees a request. A transport-level header
rejection may reset the stream rather than return an adapter gRPC status.

Adapter statuses are fixed and do not expose domain errors, JSON input, runtime
type names or serializer error text:

- Missing/rejected credentials: `Unauthenticated`.
- Missing verified permission: `PermissionDenied`.
- Unknown contract or version: `NotFound` (after authentication).
- Malformed JSON or timeout metadata: `InvalidArgument`.
- Message, metadata or in-flight admission limit: `ResourceExhausted`.
- Domain rejection: `FailedPrecondition` with `request rejected`.
- Closed/missing runtime handler or unavailable verifier: `Unavailable`.
- Reply serialization/internal execution failure: sanitized `Internal`.
- Adapter whole-call deadline: `DeadlineExceeded`.
- Wrong canonical RPC route: `Unimplemented`.

Tonic's length-prefix decoder normally reports oversized messages as
`OutOfRange`; this unary service normalizes that decoder response to
`ResourceExhausted`, before returning it over the actual gRPC transport.

## Deadlines, cancellation and backpressure

The service defaults to 128 in-flight calls, shared across all its clones.
`with_capacity` accepts 1–65535; excess calls fail immediately, without creating
an internal queue. The permit covers body decode, authentication, runtime
admission and execution, and response production. The runtime's independent
shared concurrency limit still controls active business handlers.

`with_max_duration` accepts 1 ms–120 s (default 30 s). The whole-call budget starts
at service ingress, before protobuf decode and authentication. A valid standard
`grpc-timeout` can shorten it, never extend it. Tonic 0.14 has no public request
deadline getter, so the service parses the standard bounded 1–8-digit timeout and
unit (`H`, `M`, `S`, `m`, `u`, `n`) directly from ingress metadata. Zero means an
already-expired call. Malformed or duplicate timeout fields are rejected.

`Authenticated::context` provides a monotonic `deadline`, `is_cancelled` and an
awaitable `cancelled` signal. Deadline expiry or a cancelled HTTP/2 stream drops
the caller-polled runtime future, releases admission and signals that call's
context. Other calls and the runtime remain live. There are no detached handler
tasks. Tonic itself may win a transport-level timeout race and report `Cancelled`;
this still cancels the handler, not the entire service.

Timeouts are cooperative, not CPU preemption. Synchronous application code that
does not yield cannot be interrupted while it runs. Connection establishment,
TLS handshake and pre-service transport limits are owned by the application.
Cancellation does not undo effects already performed. A lost reply or timeout
does not establish that an operation failed; design idempotency at the business
boundary when retries are appropriate.

## Typed client and checks

`GrpcClient::new(channel)` uses an application-created Tonic channel, retaining
its TLS/connection policy. `invoke::<M>(&message, bearer, timeout)` serializes the
typed request, sends the standard protobuf RPC and deserializes `M::Reply`.
It applies the message bound, marks bearer metadata sensitive, sets standard
timeout metadata and also bounds its local wait. `protocol::dispatch_client`
exposes the generated standard client for other integrations and diagnostics.
Remote gRPC statuses pass through unchanged: another server's application-level
`OutOfRange` is not reinterpreted as a message-size failure. The server adapter's
decoder normalization is limited to errors with a known local decoder origin.

`cargo test -p raddle-grpc` uses real loopback sockets and HTTP/2, including the
generated client and an ordinary Tonic codec client. Tests cover verified versus
spoofed identity, exact contract/version routing, authorization, actual decoder
limit statuses, bounded metadata, malformed JSON, sanitized failures, deadlines,
HTTP/2 cancellation and shared admission/runtime concurrency.
Request-trailer tests also cover metadata overwrites, combined budgets and
credential ambiguity before authentication; an independent standard service
checks preservation of remote `OutOfRange` errors. No cloud resource,
external server or global protoc installation is needed. The build uses the
locked `protoc-bin-vendored` executable through Prost's safe configuration API;
it does not change process environment variables.
