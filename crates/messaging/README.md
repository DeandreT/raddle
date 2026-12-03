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

The session observes decoded messages at ordinary local handlers registered with
`BusBuilder::handle` on this bus and its clones. Tenant, correlation and
causation do not filter the wait. The history keeps the first 1024 records; if
records are lost before a match, the wait returns `HistoryFull`. Dropping the
session stops observation. The timeout covers the wait itself, and leaves the
session and handlers running. Remote and durable execution, request/reply
invocation, and queue drain or app-wide idle detection are outside this scope.

For a test action followed by a wait for all observed local deliveries, use
`session.execute_and_wait(timeout, async { /* ordinary bus sends */ }).await`.
This counts work dispatched to `BusBuilder::handle` during the operation, even
while a delivery is queued or waiting for admission. After a successful action
return it waits for those deliveries, including downstream sends during the
wait. Clones of the same bus share that window; unrelated tenants and message
chains can also extend the wait. It makes no claim about future traffic or
another bus.

The action and completion wait have separate timeouts of the supplied length.
An action error returns immediately; a failed, cancelled, or dropped delivery
fails an otherwise completed wait. Inspect the same session's bounded history
for dispatch and handler records. If the history truncates, the operation
reports `HistoryFull`. A timeout keeps history available and does not cancel
host-owned buffered work. An action timeout drops the action future, including
any inline work it owns. This operation does not wait for durability,
transaction commit, remote peers, or work dispatched before it began.

## Local streaming

The application bus also supports caller-polled typed output streams and
input-stream aggregation. Both require local registration and never fall back to
remote routing. See [local streaming](../../docs/local-streaming.md) for source
ownership, backpressure, cancellation and timeout boundaries.
