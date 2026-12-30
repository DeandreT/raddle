# raddle-axum

Use `NativeApiBuilder::new_async` for bearer verification that needs to await
application I/O. The verifier runs before binding or resource authorization.
`InvalidCredentials` produces a bearer challenge on protected endpoints;
`Unavailable` returns a redacted 503 even on an anonymous endpoint. An
anonymous request with no credentials can still proceed without an identity.

In a native endpoint's `bind`, `request.json::<T>().await?` keeps the default
400 response for unreadable JSON. Select `request.json_or_422::<T>().await?`
for Wolverine.Http 7.4.4's default `InvalidRequestBodyStatusCode`: malformed,
wrong-typed or empty JSON and required `null` return 422 Problem Details.
This reader rejects required `null` even for `serde_json::Value`. With
`BodyMode::Json { optional: true, .. }`, an absent body or JSON `null` yields
`None`; a present stream ending without JSON still fails. Media selection
and byte limits retain their own 415 and 413 responses.

Native endpoints can use `RequestInput::json_with` for an endpoint-specific
JSON conversion. It shares the declared body mode, media checks and byte
limit with the default JSON reader. The decoder supplies its input schema
through `Endpoint::body_schema` and handles its own syntax and null policies.

Native GET endpoints can set `EndpointContract::conditional_json` to revalidate
finite JSON representations. Authentication, authorization and the current
handler run on each request. A matching `If-None-Match` yields a body-free 304
with the current ETag and private cache headers. The limit is 1 MiB; this policy
does not combine with output caching, response replay or separate cache headers.
The application cache default does not override its private revalidation.

**Native rate policies.**

Set `EndpointContract::rate` to `Some(policy.clone())` on routes that share
a quota. Choose a different policy to override it or `None` to exempt a route.
`RateLimiter::new` rejects immediately with 429 by default. To wait in FIFO
order, configure both queue limits and a deadline:

```rust,ignore
let limiter = RateLimiter::queued(
    RateAlgorithm::Concurrency { permits: 4 },
    256, Duration::from_secs(60), // partition count and idle lifetime
    8, 128, Duration::from_secs(2), // per partition, total, maximum wait
)?;
let policy = RatePolicy::new("reports", limiter)?
    .partition_by(RatePartition::Tenant)
    .reject_with(RateRejection::ServiceUnavailable);
```

Authentication runs first. By default, verified tenant and subject share a
partition; `Tenant` groups all subjects in that tenant. Both give anonymous
requests one separate quota. `Shared` groups everyone. Clones share the
limiter's partition and queue limits across policy names. Exhausted tables,
full queues and expired waits return the configured problem status (429 or
503). Cancellation frees the waiting position. Concurrency permits last
through `finally`; fixed, sliding and token quotas refill on monotonic time.
Waiting requests still occupy core runtime capacity, so size queues accordingly.

With `sqlite-replay`, set `EndpointContract::sqlite_replay` to a
`SqliteReplayPolicy` with `store.enable_response_claims().await?` and a
retention period. Authenticated POSTs require an `Idempotency-Key` scoped to
the effective tenant, subject, version and route. An unanswered duplicate
returns 409; a changed request fingerprint returns 422. Completed JSON
responses replay the status, body and Location. Claims and answers commit
separately from application effects. `AfterCommit` forwarding requires an
enrolled PostgreSQL business transaction. Registration allows it with either
PostgreSQL replay mode and rejects it with SQLite replay. Reap expired claims
explicitly with `delete_expired`; a superseded handler cannot change its
successor's claim, but expiry cannot undo external effects.

Authenticated Axum ingress over raddle's execution contracts. Typed synchronous
requests use the local runtime; durable acceptance uses the PostgreSQL store.
The router and its OpenAPI 3.1 document are generated from the same registrations.

Applications supply bearer authentication, tenant/subject identity, and explicit
permissions. Operational inspection, metrics, and audited replay are opt-in.
No listener is started automatically, and payloads are not logged by default.

`ReplayMode::LateTransaction` is an explicit PostgreSQL option for required-key
JSON endpoints without alternate writers, caching or forwarding. Invalid
registrations fail rather than silently falling back. Use `context.scope()` for
business writes and outbox staging. Do not commit directly, call other services,
or return inline effects: concurrent handlers can both execute, and rollback
cannot undo external work. After authorization a committed answer wins before
validation. Otherwise the unique insert at the end of business work arbitrates
with a five-second wait. A loser rolls back before reading the winner afresh;
a different fingerprint returns 422 and an unanswered claim returns 409.

Only a JSON serialization error on a successful result commits the business
writes and outbox with an unanswered claim, returning 500. Oversize responses
and ordinary precommit failures roll back. A failed commit can have an unknown
outcome; retry with the same key. Claims remain authoritative until explicitly
pruned with `Store::prune_http_responses`.

Durable acceptance requires an idempotency key scoped to the authenticated tenant
and route. A 202 response means custody committed, not handler completion.

## Inline broker push

`push::PushReceiver` mounts an opt-in POST at `/_raddle/push`. Choose
`require_authorization` or `allow_anonymous` with a fixed application identity.
The mapper gets at most 1 MiB. Return the original per-item JSON bytes, contract,
version, stable UUID and positive attempt; never take routing or identity from
the wrapper. Map malformed input to an empty batch (400); mapper errors return
500. Oversized bodies return 413; interrupted body reads return 500 for retry.
All members (up to 128) must decode against registered handlers before
work. Within a batch the first instance of an original wins; conflicting
versions, contracts or payloads for the same UUID reject the batch with 422.

Use the handler's PostgreSQL scope for writes. Each member commits separately
before 200; redelivery skips completed members by endpoint, tenant, subject
and UUID. A stored fingerprint mismatch returns 422 at that member. An active
duplicate, handler error, retry or failed success-path send returns 500 and
stops the batch. Return `HandledError` for a settled error policy. Await a
dead-letter copy before reporting `DeadLettered`; a later failed fault
notification cannot undo that decision. The whole request has 15 seconds
and the mount admits 32 concurrently. Use `Store::prune_http_responses`
explicitly after the retention period measured from receipt recording, not
claim acquisition. Remote sends and the
database commit are not atomic: use stable outgoing identities on retry.

## Buffered HTTP queue sends

With `transport-buffered`, call `TransportClient::buffered(&mut host, name,
capacity, members, delay)` before starting the Host. Register clones of the
returned transport with the message bus under the configured endpoint aliases.
Wait for Host readiness. Each alias has its own serial HTTP sender and room
for `capacity` outstanding originals (including in-flight work, up to 4096).
Concurrent sends flush at `members` (1–64, at most capacity), or after
`delay` (1 ms–60 s) from the oldest admission. Repeated IDs and the 4 MiB
body limit split requests. A busy sender can delay the next flush.

Each caller waits for its own peer custody receipt. Retry transient outcomes
with the same envelope ID; a permanent rejection needs correction. The client
does not retry confirmed siblings. Before startup, at capacity and during
shutdown new sends fail transiently. Await `Host::run` after requesting stop:
admitted sends drain without waiting for the batching timer. Allow time for
the outstanding HTTP requests in the Host shutdown budget. Cancellation after
admission does not retract a send. These memory buffers do not survive a crash.
`transport-client` alone retains direct sends and explicit `send_batch`;
`InvokeClient` always uses the single-envelope invocation route.

## Read-only administration

Use `ApiBuilder::admin_diagnostics` to mount the JSON node snapshot at
`/_wolverine/api/nodes` and the HTML node and message-storage view at
`/_wolverine/views/nodes`. Both require `Inspect` and an application policy
that approves the selected cluster and every configured store or tenant.
`admin_diagnostics_at` mounts the same views at an application-chosen prefix.
The routes use application-owned PostgreSQL pools and do not start workers.

- [HTTP setup, identity, idempotency, and operations](https://github.com/DeandreT/raddle/blob/main/docs/http.md)
- [Runnable-router contract tests](https://github.com/DeandreT/raddle/blob/main/crates/axum/tests/contracts.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
## Native endpoint contracts

The opt-in `raddle_axum::native` API prepares typed endpoint pipelines before the
existing core runtime is built. See [native HTTP contracts](../../docs/http-contracts.md)
for binding, response, policy, replay and remaining-parity boundaries. Existing
`ApiBuilder` behavior is unchanged.

### PostgreSQL event streams

In `Endpoint::bind`, use `AggregateRoute::bind(&input.parameters, "target")`
for an explicit route capture, or `AggregateRoute::for_type(&input.parameters,
"cart")` to try `cartId` and then `id` only if `cartId` is absent. Neither
reads a body ID. In `handle`, `route.stream::<Cart>(context)?` uses the
authenticated principal's tenant and the aggregate's name and epoch. Keep
object authorization in the application.

The [mounted cart example](tests/native_versioned_aggregate/binding.rs)
enrolls a PostgreSQL scope through `DeduplicationPolicy`. It loads the required
cart, checks the caller's revision, appends with `ExpectedRevision::Exact`
and rehydrates on the same scope. Return the updated resource through the
endpoint so the pipeline commits before sending success. Propagate failures
to roll back the append and claim together.

For history, read `load_events` after an exclusive revision cursor and cap
the page at the authorized head. The example maps missing streams and its
own `Archived` state to 404. It exposes original envelopes, including headers;
authorize that data or project a narrower response. These are native
PostgreSQL event streams, with no built-in document soft-delete convention.

## SignalR messaging

Enable `signalr`, create a `signalr::Hub` with the application's event source,
and nest `hub.router()` at the application's hub path. Protect negotiation and
the HTTP upgrade with the application's authentication and audience
authorization. Each hub instance is a broadcast audience; clones share it.
Select the hub in the application's configured handler or route, then call
`hub.publish(&envelope)`. Envelope headers do not select the audience or the
client operation.

Clients can use `POST <hub-path>/negotiate?negotiateVersion=1`, then upgrade
at the hub path with the returned `connectionToken` as the `id` query parameter.
The token is single-use, expires after 30 seconds, and is scoped to the hub
path and, for ingress, the host-verified origin. Clients can also skip
negotiation and connect directly. In both cases the transport is WebSockets
with text frames and SignalR's `json` Hub Protocol version 1. A publication is
a `ReceiveMessage` invocation with one string argument containing CloudEvents
JSON. Version-1 native envelopes supply
the event ID, canonical contract name and JSON data; the server supplies its
configured source and publication time. Native correlation, when present, is
carried as `traceid`. Arbitrary headers and native dispatch metadata are not
projected. The hub offers bounded, volatile delivery to connected clients;
publication does not confirm receipt or persist history.

With both `signalr` and `transport-messaging`, mount
`hub.router_with_ingress::<MyMessage>(bus)` to also accept client
`ReceiveMessage` invocations for the selected contract. The host must insert a
verified `raddle_messaging::TrustedOrigin` request extension at negotiation and
again at upgrade. The adapter dispatches to the application's bus; client
`tenantid` and `source` do not set origin. The string argument needs `type` and `data`; a
supplied UUID `id` is retained, and a missing ID is assigned on receipt. An
identified invocation gets a void SignalR completion even if application
dispatch fails. A send without an invocation ID gets no completion.

### Reply to the calling connection

In a bus handler registered for `router_with_ingress`, call
`signalr::respond_to_caller(&context, &reply)` to queue a typed publication
for the connection that supplied the original message. The server binds the
connection before dispatch. The handler supplies the reply; the client cannot
choose its recipient through headers, payload fields, or user identity.
Authorization and the trusted origin still come from the host.

Only the original server-side dispatch context and its clones carry the
caller binding. Ordinary local sends, child messages, and native client
ingress have no binding and return `ReplyError::NoCaller`.

The reply is a new, correlated publication using the hub's configured operation.
A successful call submits it to the original socket's bounded queue. Socket receipt,
client handling, and the initial invocation's optional void completion are
separate. If the caller disconnects, a queued reply can be lost. An already
closed or full queue returns an error. Replies never spill over to a
broadcast or a replacement connection.

To acknowledge committed work, a handler registered with `BusBuilder::scoped`
can call `respond_to_caller` from `ScopedHandler::after_commit`. The hook receives
the original trusted context after SQL commit and successful configured flush.
The reply goes directly to the socket queue without staging another outbox job
or flushing earlier effects again.

`Hub::publish` still broadcasts to the configured audience.
Targeted messages and broadcasts use separate queues, with no ordering
guarantee between the two.
User addressing, negotiation v0, fallback transport and
reconnect replay are outside this profile.

### Publish to a group

A handler reached through `router_with_ingress` can call
`signalr::add_caller_to_group(&context, group)` or
`signalr::remove_caller_from_group(&context, group)`. The application chooses
the case-sensitive group name and authorizes the switch using its trusted
origin or other server-side policy. No hub method or envelope field changes
membership by itself. Membership is for the current connection on this hub
instance and its clones; disconnect removes it, and reconnect starts without
groups. A connection can join up to 16 groups.

An application route or handler can call `hub.publish_to_group(group, &envelope)`
to publish on its configured operation only to the connected members of
that group. The result counts queues that accepted it and members skipped
because their queue was full or closed. A group without members sends to no one.
Group publications share each socket's bounded queue with caller replies.
Leaving a group does not retract an already queued frame. Queue acceptance is
volatile and does not confirm receipt or handling; there is no cross-host
membership or delivery.

### Publish later to a selected connection

During a dispatch from `router_with_ingress`, application code can get a
`ConnectionTarget` using `signalr::calling_connection(&context)` and retain it
for a later local handler or job. The server binds the handle to the actual
socket and hub during ingress. Decide which handle to retain using server-side
policy; negotiation identifiers and client-supplied envelope data are not
selectors. No caller context is required when publishing later.

Use `target.publish(&envelope)` to send the application's original v1
envelope to that socket using its captured publication operation. Success means
enqueue, and a disconnect can still
discard queued work. A full or closed queue returns an error; a stale handle
never broadcasts or targets a replacement socket. `target.closed().await`
observes queue closure, not delivery. Handles are process-local and cannot
be serialized or restored by a durable workflow.

### Coalesce outbound publications

Call `hub.coalesce_outgoing(CoalescingOptions::default())` to get a publisher
for a configured hub and its worker. Register `worker.run(service.cancelled())`
as an application host service. Use the publisher from a registered bus
handler to submit original envelopes for broadcast, a named group, or a
retained connection on that hub. Existing immediate sends stay immediate.

Each audience has its own window within a worker.
Defaults are 100 ms from the first buffered item or 200 items,
whichever flushes first. The native sender also flushes early to stay within
its 1 MiB frame and bounded window budgets. A multi-item window sends one
JSON Hub invocation named `ReceiveCoalescedMessages`. Its string argument
contains `{"wolverineBatch":true,"items":[...]}`; each item is a complete
CloudEvents JSON string in submission order. A singleton keeps the worker's
configured ordinary operation (`ReceiveMessage` by default).

Publish success means admission to the worker's bounded input queue. Clean
shutdown closes admission and drains accepted items to the available socket
queues; keep the sockets live while joining the worker. A receiver that
disconnects or cannot accept a frame can miss the publication. Group
membership is evaluated at flush time. Flush does not acknowledge socket
receipt or client handling.

### Carry a connection selector through a workflow

Use `signalr::calling_connection_selector(&context)` in the initial
server-side hub handler. Carry the selector as a typed field in a new
application message on a server-owned continuation route. After decoding
that message, the later handler can use `hub.resolve_connection(selector)`
and publish its reply through the resolved target. Configure the hub's
public ingress for the initial request contract, not the continuation.

The application must authorize the continuation and its selector before
resolving it. Do not copy a selector from client bodies, envelope headers,
or negotiation metadata. This serialized path requires explicit propagation.
A selector resolves only on its original running hub while the connection
is live. A stale or foreign selector returns `Closed`; there is no user
lookup, reconnect binding or broadcast fallback. Serialization preserves
the selection, not the socket or delivery guarantee.

### Inherit the calling connection in local handler returns

Mount the initial request contract with `Hub::router_with_returning_ingress`
and supply the same host-verified origin as for `router_with_ingress`.
Register each stage with `BusBuilder::handle_returning` and route its plain
typed return as an ordinary bus publication. For the terminal contract,
register a local queue and route, then call `hub.register_return_publication`
with a policy returning `ReturnAudience::InheritedConnection`. The handlers
and their payloads do not need a SignalR selector. The registered ingress
captures the real caller once; the bus carries the selection only in local
return context, including across a host-owned buffered queue.

A registered policy may choose an explicit `ReturnAudience::Group`, which
takes precedence over the inherited connection for that publication. An
absent, closed or full inherited target fails the terminal handler without
broadcasting. A buffered handler's failure is separate from ingress
admission and the client's void method completion. The binding only works
on the original live hub. It is not serialized, added to an envelope header,
or available to durable/remote consumers or already-flushed outbox returns.

### Publish through a remote hub

Enable `signalr-client` and construct
`signalr::client::ClientEndpoint::new(configured_hub_url, event_source)`.
Use the exact configured hub path, call `connect().await`, and publish
`Envelope::encode(&typed_message)?` on the connected client. The destination
and event source come from the application configuration. The operation is
`ReceiveMessage`, with one CloudEvents JSON string argument. Envelope headers
cannot change the destination, method or source.

The client negotiates HTTP v1 and selects WebSockets/Text, then starts JSON Hub
Protocol v1. `publish` waits for a matching void hub completion; this is not
application acknowledgment or durable custody. Call `close().await` when
finished. A failed or interrupted publish is never retried automatically.

Client invocations are capped at 4 KiB (`MAX_CLIENT_INVOCATION_BYTES`), including
the JSON wrapper and record separator. The client rejects oversized invocations
before sending; the Raddle hub enforces the same limit on all client text
messages, including the handshake. Server publications can use up to 1 MiB per
text record. Remote hubs may impose their own limits.

The default client sends no credentials. To supply an application-owned
bearer token, configure `ClientEndpoint::with_access_token_provider` with
an async callback returning `Result<Option<String>, AccessTokenError>`.
It runs before each negotiation and WebSocket upgrade, including reconnect;
`None` sends no credential. A token goes in the `Authorization` header, with
HTTPS required outside literal loopback addresses. Neither redirects nor
URL access tokens are supported. A callback error or rejected startup
is returned to the application. `TrustedOrigin` still identifies local
dispatch; the application supplies any token and the remote hub verifies it.
The established socket makes no token-provider calls for ordinary messages.

### Receive publications from a remote hub

With `signalr-client` and `transport-messaging`, use
`connect_with_ingress::<MyMessage>(bus, trusted_origin)` with an application
bus that routes the selected contract to its handler. Call `receive().await`
to drive the connection and dispatch a publication. The same session
dispatches publications while `publish` waits for its own matching completion.

This handles the hub's ordinary `ReceiveMessage` send: one CloudEvents JSON
string and no invocation ID. It produces no protocol completion or application
reply to the hub. A supplied UUID, type, data, timestamp, and UUID correlation
are mapped to the native envelope. The configured `TrustedOrigin` supplies the
tenant and origin; remote claims and arbitrary extensions do not override it.
The native client also unwraps `ReceiveCoalescedMessages` through the same
registered bus path, in item order. One call to `receive` can therefore
dispatch multiple accepted messages. Hub-to-client result invocations are
outside this profile.

### Name an ordinary server publication operation

For an application route that publishes on a different operation, configure
its hub handle with `hub.clone().with_publication_operation("ReceivePriorityOrder")?`.
On the receiving side set `ClientEndpoint::with_receive_operation("ReceivePriorityOrder")`
before calling `connect_with_ingress`. Each registered client matches its own
configured operation and contract. Custom operation names match exactly;
the default `ReceiveMessage` still matches without regard to ASCII case.

These settings do not rename the client-to-hub invocation: the stock hub
still accepts `ReceiveMessage`, and the native client still uses that name when
publishing to it. A custom publisher shares its hub's existing audience;
operation names select application handlers, not who is authorized to see
the data. An unmatched broadcast can traverse the client's socket without
entering its registered handler. Configuration sets the operation independently
of envelope headers.
To coalesce a named operation, configure the hub handle before calling
`coalesce_outgoing`. Each worker has its own windows for broadcast, group and
connection audiences. A multi-item batch uses the fixed `ReceiveCoalescedMessages`
operation and has no per-item operation name. Native receivers on that audience
dispatch matching message contracts regardless of their ordinary receive operation.

### Reconnect a registered client

To recover an established connection, opt in with
`ClientEndpoint::with_automatic_reconnect()` before calling
`connect_with_ingress`. Initial connection failures still return to the
caller. Keep driving `receive()` to recover after a connection loss; it
negotiates again at the configured URL, retaining the same local route
and trusted origin. It makes up to four attempts, waiting 0, 2, 10, or
30 seconds before each respective attempt, with the existing I/O deadline
on each attempt. A hub close without `allowReconnect` ends the session.

The replacement socket has a fresh negotiated identity. Publications sent
while disconnected are not recovered, groups are not rejoined, and a failed
invocation is not replayed. To stop, cancel any pending `receive()` and call
`close().await` on the client. The receive future owns recovery, so dropping
it cancels pending attempts and leaves no background retry task.

### Atomic MariaDB response replay

Enable `mysql-replay`, migrate the existing `raddle_mysql::Store`, and use
`EndpointRegistration::prepare_with_mysql_replay` with `MySqlReplayPolicy`.
The route requires authentication, principal or required tenancy, and one
`Idempotency-Key`. Each attempt is authorized. The effective tenant, subject,
operation name and API version scope the key. Method, path, raw query and body
bytes distinguish requests; do not vary business inputs through other headers.

Use `EndpointContext::mysql_connection()` for transactional InnoDB writes.
Writes, status, JSON bytes and optional `Location` commit together. The encoded
answer is limited to 1 MiB; streaming, custom writers and arbitrary response
headers are outside the replay contract. A matching concurrent request waits
for the transaction and replays its committed answer. Changed input returns
422. A refusal before commit rolls back the work and key; after an uncertain
commit retry the same input and key. The existing store retains answers
indefinitely. Keep the route identity and storage mode stable for those keys.

### Separate MariaDB claims

After migrating the store, `prepare_with_mysql_claims` accepts the same policy
plus `raddle_mysql::responses::ResponseRetention` (one second to 365 days,
in whole seconds). Choose one replay provider and mode per route. This mode commits a
visible claim first. Matching unfinished calls return 409, changed input 422.
Only the current unexpired attempt may commit transactional business writes,
release a refusal, or record an answer. An expired writer loses its writes.
The answer is recorded after `after_commit` and renews retention. A crash or
error in that gap can leave committed effects without an answer. Retry the
same key within retention; after expiry another execution is possible.

Switching modes on a live operation is unsupported. Retained keys in the
other table return 409, including atomic NULLs and unpruned expired claims.
Do not mix old writers with separate claims, rename an operation to bypass
retained keys, or use a retention shorter than the retry horizon.
