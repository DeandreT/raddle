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

For a test action followed by a wait for the observed local deliveries, use
`session.execute_and_wait(timeout, async { /* ordinary bus sends */ }).await`.
The operation counts only deliveries dispatched to ordinary local
`BusBuilder::handle` registrations on this bus and its clones during the
action and the subsequent wait. Counting starts before queue admission, so
both deliveries waiting for capacity and buffered deliveries whose handler
hasn't started can keep the wait pending. Downstream sends count when they
reach these registrations. Unrelated traffic on the same bus can also extend
the wait, even from another tenant or message chain. Work dispatched before
the operation began, scoped transactional work, remote peers, and durable
settlement are outside the wait's scope.

The supplied duration applies separately to the action and the completion wait.
After the action succeeds, all observed deliveries share one fresh wait budget
of the full duration.
For example, a 5-second timeout can spend almost 5 seconds running the action
and another 5 seconds waiting for deliveries. Handler deadlines are separate.
An action error returns immediately; a failed, cancelled, or dropped delivery
fails an otherwise completed wait. Inspect the session's bounded history for
dispatch and handler records. If history truncates, the operation reports
`HistoryFull`.

If either stage times out, already queued buffered work stays with the host
and can still run; the timeout neither removes it from the queue nor cancels
it. An action timeout drops the action future and any inline work it owns.
A delivery-wait timeout stops only the wait. The session's history remains
available after either timeout.

## Local streaming

The application bus also supports caller-polled typed output streams and
input-stream aggregation. Both require local registration and never fall back to
remote routing. See [local streaming](../../docs/local-streaming.md) for source
ownership, backpressure, cancellation and timeout boundaries.
