# HTTP integration

For Google Pub/Sub delivery, the optional [wrapped push adapter](pubsub-push.md)
accepts authenticated messages into PostgreSQL custody.

`raddle-axum` produces an Axum router and its OpenAPI 3.1 document from the same
registrations. It starts no listener or administration service automatically.
The application owns binding, TLS termination, and graceful shutdown.

Supply an `Authenticator` that verifies bearer tokens and returns a bounded
`Principal`. Authentication runs before body extraction. The library checks
explicit Invoke, Inspect, and Replay permissions; resource-level authorization
still belongs in application handlers. No raw token, body, or handler error is
logged or returned in the HTTP error contract.

## Requests and acceptance

`ApiBuilder::request<M>` registers a typed POST operation whose body is `M` and
whose response is `M::Reply`. Register its handler as `Authenticated<M>` in the
ordinary raddle runtime. That wrapper carries the verified principal into the
same bounded executor used by local callers. Domain failures return a fixed 422
response, not the potentially sensitive error string. Replies are serialized
inside the adapter before a success response is returned. Serialization failures
return the stable JSON error contract with status 500; neither partial reply
content nor the serializer's error text is returned.

A transactional synchronous handler must await its SQLx scope's commit before
returning a reply, and propagate commit failures through its handler error. The
adapter awaits that same handler; it does not open or commit a hidden transaction.
Consequently, a failed application commit cannot become an HTTP success merely
because business statements or message staging finished earlier.

`ApiBuilder::durable<M>` registers a POST operation returning 202 only after its
SQLx transaction commits. It requires an `Idempotency-Key` header scoped by
tenant and route. Concurrent equivalent submissions return the original message
identity; changed content under that key returns 409. A failed transaction
leaves neither a key record nor queued work. Acceptance does not mean execution
has finished.

`Store::prune_idempotency` applies an explicit bounded retention cutoff and keeps
records with live jobs. Removing a record ends duplicate protection for that
tenant, route, and key; choose the cutoff according to the client's retry horizon.

## Synchronous duplicate refusal

For an authenticated native endpoint, call `store.enable_logical_deduplication()`
once during provisioning and set `contract.deduplication` to
`Some(DeduplicationPolicy::new(store))`. Use the same comparison mode for
provisioning, execution and `Store::delete_expired_logical_claims`. A missing
or blank `Idempotency-Key` is a 400; `required = false` allows unkeyed work
without claiming it. Select another header, a declared route capture or a
typed member via `DeduplicationKey::Input` and `Endpoint::deduplication_key`.

Keys are scoped to the authorized tenant, authenticated subject, stable route
name and selected version, deliberately not global. After authorization and
validation, a unique PostgreSQL insert and `context.scope()` business work
share one transaction. A concurrent repeat waits for that transaction. A
commit keeps the claim even for a redirect or a subsequent `after_commit`
failure. Handler errors and responses of 400 or higher roll back before the
answer. A confirmed transaction rollback releases the key. If the connection
is lost during commit, an error response does not establish rollback: the
original transaction may have committed, and repeating with a different key
can repeat the business work. External effects cannot be rolled back. The
24-hour `window_seconds` default runs from the claim attempt, not completion.
Expired claims still refuse repeats until bounded cleanup removes them.

The first successful response is unchanged. Even changed input under the
same key gets 409 Problem Details, never the original body. Set
`NativeApiBuilder::default_duplicate_status` before mounting, or override it
with `duplicate_status = Some(...)` per endpoint (including explicit 409).
Use a bare 2xx or a 4xx/5xx problem. Do not combine this policy with response
replay, conditional JSON or output caching.

## Opt-in operations

`operations(prefix, store)` registers tenant-scoped job inspection, audited
dead-letter replay, and aggregate HTTP counters. These endpoints require their
own permissions. Metrics contain no per-request IDs, tenant labels, tokens or
payloads. Keep the operational router private even when the application's
business endpoints are publicly reachable.

`dead_letters(store, authorizer)` separately opts into bounded canonical failed
message search, independently confirmed replay and audited discard. It requires
an application policy for each operation and mutation approval, not merely
inspection permission. See [secured dead-letter management](http-dead-letters.md)
for native routes, tenant/cancellation rules and retained discard tombstones.

All supplied routes, the authenticated `/openapi.json` endpoint, intentional
headers, request/response schemas, errors, and security scheme come from the
builder. Generated JSON Schema references are relocated into OpenAPI components
without dropping nested definitions. Request schemas describe deserialization;
response schemas describe serialization, including direction-specific Serde names
and skipped fields. Tests validate actual responses against those schemas and
exercise both router calls and a real HTTP socket. Authenticated per-operation
checks distinguish actual registered handlers from authentication on a fallback
route. Database-backed socket checks cover committed replies, failed commits,
durable acceptance rollback, and tenant-scoped audited replay. Additional
application-owned routes require their own implementation-checked contracts.

The body limit is 1 MiB. JSON, path, authentication, method, and missing-route
errors use one stable JSON shape. The 401 response includes a Bearer challenge.
HTTP tracing records only completion status and duration.

## Typed binding and validation

Implement `HttpRequest` with explicit Serde/JSON Schema `Path`, `Query` and `Body`
types and a fallible `bind` function. `ApiBuilder::query` binds body-free GETs;
`bound_request` binds POST JSON alongside path/query/header inputs. Named scalar
path fields must match the template exactly. Query defaults follow Serde; nested
JSON query objects and catch-all paths are not silently advertised as supported.
Declare additional scalar headers in `HEADERS`; the adapter checks required
headers before invoking the binder. Authorization remains the authenticator's
responsibility, and the trusted principal remains separate in `Authenticated<M>`.
The binder can return `ApiError::invalid()` without exposing supplied values.
Runtime pipelines can add reusable asynchronous validation to the same handler.

## Bounded server-sent events

`ApiBuilder::events` registers authenticated GET query ingress whose typed reply
is `EventStream<T>`. `EventStream::channel` requires a finite capacity of 1–256;
`StreamOptions` bounds event count and lifetime. SSE carries JSON `data` values;
OpenAPI advertises `text/event-stream` and the `x-raddle-event-schema` describing
each JSON value. A serialization failure closes the stream rather than returning
private error text after headers have already been sent.

The application owns producer tasks. Dropping or completing the response closes
the channel, unblocking pending sends with a closed error. The runtime's handler
permit covers stream creation, not its lifetime. Clients must reconnect/reconcile
using application-defined cursors if durable streaming is needed: this bounded
stream is not a persisted subscription or delivery acknowledgment protocol.

## Readiness and diagnostics

`health(prefix, store, workers_ready)` adds private `/live`, `/ready` and `/queues`
routes. All require Inspect permission. Liveness reports that the router is
responding; readiness combines a bounded database round trip with the configured
worker readiness callback, returning 503 when either is false. Connect that
callback to actual host readiness rather than assuming a spawned task is ready.
A database probe or idle outbox cannot establish broker connectivity.

The queue view is scoped to the authenticated tenant and contains aggregate
ready/active/dead/completed/due counts, never bodies, error text or cross-tenant
enumeration. See [raddle-admin](../crates/admin/README.md) for command-line
diagnostics and explicit audited replay without an HTTP listener.

## Ingress limits and conditional responses

`limits(RequestLimits)` opts the API into a finite fixed-window request budget
per authenticated tenant and subject. The identity table is bounded; when it is
full, new identities receive the same safe 429 response until old windows expire.
Caller-supplied tenant/subject headers cannot select a new budget. Authentication
still runs on denied requests. This is an in-process limiter, not a distributed
quota service; apply an upstream limiter when a shared cluster budget is required.

`conditional_get(path)` opts an already registered JSON GET into SHA-256 ETag
revalidation. A matching `If-None-Match` returns a body-free 304, but only **after**
current authentication, binding, validation and handler execution. Resource-level
authorization cannot be bypassed by a previous response. Responses use
`Cache-Control: private, no-cache` and vary on Authorization. The adapter retains
no shared response cache and buffers at most 1 MiB for two seconds; it does not
apply conditional caching to SSE or error responses. This saves unchanged response
transfer, not application/database execution.
## Native batch intake

The separate [HTTP batch transport](http-batch-transport.md) receives native
Raddle envelopes into authorized PostgreSQL queues and returns ordered custody
receipts.

The separate [inline invoke transport](http-inline-invoke.md) returns a native
response envelope on the same HTTP exchange and can use a registered scoped
PostgreSQL handler.

## Arbitrary streaming responses

Native endpoints can return `EndpointResponse::Started` with an application
stream. Declare `ResponseKind::Started` and explicit response metadata on the
`EndpointContract`. `stream_response` accepts a content type and a fallible
byte stream. `sse_response` accepts Axum SSE `Event`s, including event names,
IDs, retry hints, comments and multiline data. Bind path, query and headers
through the endpoint's normal typed input.

The helpers start pulling when the response body starts. A one-frame buffer
backpressures slow readers, frames are capped at 1 MiB, and `StreamOptions`
limits the number of frames and the source's lifetime. Disconnects and
deadlines drop the source, including while waiting for send capacity.
Midstream errors interrupt the body without exposing diagnostics or rewriting
the HTTP status. The endpoint's runtime permit covers response creation;
the application owns any independent producer and resources. These responses
are not replayable. The existing finite JSON `ApiBuilder::events` API remains
available for simple SSE.
