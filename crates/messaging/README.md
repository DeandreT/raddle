# raddle-messaging

Explicit application messaging above the unchanged caller-polled `raddle`
runtime: bounded host-owned queues, local-first invocation with configured native
request/reply fallback, trusted message context, typed scoped factories and
transactional returned effects.

See [the message bus contract](../../docs/message-bus.md) for routing, deadlines,
queue ownership, transaction phases, cancellation, post-commit outcomes and the
remaining behavior boundaries. This crate is not a claim of full Wolverine or
.NET wire compatibility.

## Local streaming

The application bus also supports caller-polled typed output streams and
input-stream aggregation. Both require local registration and never fall back to
remote routing. See [local streaming](../../docs/local-streaming.md) for source
ownership, backpressure, cancellation and timeout boundaries.

## Partitioned local queues

Register a `PartitionedQueue` with `BusBuilder::partitioned_local` and attach
its runner to the host. The group selector routes each message to one of the
fixed sequential lanes or to an optional exempt lane with its own parallelism.
`snapshot()` reports waiting depth and capacity across all lanes, the deepest
sequential lane, and the exempt lane's depth when configured. Each lane enforces
its own buffer limit; aggregate headroom does not imply headroom for a hot group.
