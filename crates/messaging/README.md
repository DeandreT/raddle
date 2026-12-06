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
