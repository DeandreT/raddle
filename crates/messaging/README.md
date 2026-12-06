# raddle-messaging

Explicit application messaging above the unchanged caller-polled `raddle`
runtime: bounded host-owned queues, local-first invocation with configured native
request/reply fallback, trusted message context, typed scoped factories and
transactional returned effects.

See [the message bus contract](../../docs/message-bus.md) for routing, deadlines,
queue ownership, transaction phases, cancellation, post-commit outcomes and the
remaining behavior boundaries. This crate is not a claim of full Wolverine or
.NET wire compatibility.

## Tracking local handlers in tests

Start `bus.track_activity()?` before sending messages on the normal `MessageBus`.
Call `session.wait_for_message::<Answer>(timeout).await` to wait for the first
recorded success or failure of that exact wire contract and version. Inspect
the returned record's `kind` to distinguish success from failure. Receipt and
explicit cancellation do not satisfy the wait. `session.history()` returns
payload-free records, including after a timeout.

The session observes ordinary handlers registered with `BusBuilder::handle` and
ordinary PostgreSQL `DurableEndpoint` handlers bound to this bus with
`message_bus`. PostgreSQL records include the delivery ID. They report success
after SQL commit and failure after an explicit rejection is persisted. A retry
classification, scheduled admission, or post-commit broker confirmation does
not satisfy this wait.

The wait matches wire contract and bus; tenant and correlation can be used in
observation filters. History keeps the first 1024 records; if records are lost
before a match, the wait returns `HistoryFull`. Dropping the session stops
observation. The timeout leaves the session and handlers running. Queue drain,
app-wide idleness and policy-managed durable outcomes are outside this scope.

## Local streaming

The application bus also supports caller-polled typed output streams and
input-stream aggregation. Both require local registration and never fall back to
remote routing. See [local streaming](../../docs/local-streaming.md) for source
ownership, backpressure, cancellation and timeout boundaries.
