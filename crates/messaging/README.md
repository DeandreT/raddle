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

### Application heartbeats

Route `ApplicationHeartbeat` with the normal bus builder and opt in through
`MessageBus::attach_heartbeats`. The default interval is 30 seconds. Each
message reports the configured service and node, UTC send time, and elapsed
uptime. With no subscriber, the heartbeat is a no-op. Set
`HeartbeatPolicy::enabled` to `false` to disable it per environment.
