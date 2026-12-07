# raddle-messaging

Explicit application messaging above the unchanged caller-polled `raddle`
runtime: bounded host-owned queues, local-first invocation with configured native
request/reply fallback, trusted message context, typed scoped factories and
transactional returned effects.

See [the message bus contract](../../docs/message-bus.md) for routing, deadlines,
queue ownership, transaction phases, cancellation, post-commit outcomes and the
remaining behavior boundaries. This crate is not a claim of full Wolverine or
.NET wire compatibility.

Opt-in [buffered native grouping](../../docs/native-grouping.md) adds logical
group resolution and finite process-local slots over the same publication
resolver. Unsupported custody and codec profiles are explicitly refused.

## Tracking local handlers in tests

Start `bus.track_activity()?` before sending messages on the normal `MessageBus`.
Call `session.wait_for_message::<Answer>(timeout).await` to wait for the first
recorded success or failure of that exact wire contract and version. Inspect
the returned record's `kind` to distinguish success from failure. Receipt and
explicit cancellation do not satisfy the wait. `session.history()` returns
payload-free records, including after a timeout.

The session observes decoded messages at ordinary local handlers registered with
`BusBuilder::handle` on this bus and its clones. Tenant, correlation and
causation do not filter the wait. The history keeps the first 1024 records; if
records are lost before a match, the wait returns `HistoryFull`. Dropping the
session stops observation. The timeout covers the wait itself, and leaves the
session and handlers running. Remote and durable execution, request/reply
invocation, and queue drain or app-wide idle detection are outside this scope.

## Local streaming

The application bus also supports caller-polled typed output streams and
input-stream aggregation. Both require local registration and never fall back to
remote routing. See [local streaming](../../docs/local-streaming.md) for source
ownership, backpressure, cancellation and timeout boundaries.

`event_relay::attach` mounts one PostgreSQL event-to-outbox relay on a host.
It polls bounded pages, retries transient failures and pauses the affected
binding on a permanent error. Restart a repaired binding with the same
projection name and stream to resume from the committed checkpoint.

## PostgreSQL documents

Configure `effects::PostgresDocuments` with a collection name and a typed
identity selector. Load optional or required documents into the handler's
resources to make them available to `Before` and the handler. Return decisions
using `Effect::storage`; document writes share the scope and trusted tenant
with the handler and its outgoing messages. Use `Upsert` explicitly when a
document may not exist. Documents are limited to 1 MiB of serialized JSON.
