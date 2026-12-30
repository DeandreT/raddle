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

## Durable RabbitMQ companions

Enable `rabbitmq-durable-shards` for the durable global partitioning path.
Use `NativeAckShards` for its numbered single-active queues and confirmed
publisher. Give each `RabbitCompanion` a zero-based slot, trusted tenant and
stable source, and a pure verifier for the permitted producers, contracts and
resolved groups. Restrict publication to trusted writers. A group selects
`<base>N` even when a separate transport key is present. Use disjoint queue
names and `global-<base>N` destinations across topologies, matching counts
and an unprefixed connection. Drain before changing those bindings.

Register `AgentSpec::exclusive_inbox` and the transactional `Worker` handler
with `destination()`. Call `listen` from `Host::postgres_startable_listener`
using its lease, a dedicated connection and the same PostgreSQL database,
schema and cluster namespace on every owner. The application drives placement,
heartbeats and renewal. The owner can call `admit_local` with its live lease;
other publishers send through the numbered broker route. Select the path
before sending. Reconcile uncertain commits by original identity. A busy
local admission can return SQLSTATE `55P03`; retry outside the handler.

Broker intake commits the same exclusive inbox job before ACK. Redelivery
can therefore reuse the committed job. The listener joins each assigned
poll and closes its receiver on withdrawal. Invalid input stops the listener
without ACK; resolve the offending delivery before restarting. A failed
close needs independent confirmation of withdrawal and task exit before
handoff. The database fence protects the execution transaction while it
holds the assignment. It cannot revoke arbitrary external effects or stop
application code after loss of the database session. Keep effects in the
transaction. Broker-only listeners can still overlap after a disconnect;
keep them and assigned NativeAck consumers off these companion queues.

## Assigned native acknowledgements

`MessageBus::bind_native_ack` binds a registered inline handler endpoint to
one trusted origin and physical broker slot. Use a dedicated handler endpoint
without a local publication route. Every send goes through the broker, including
from the owner. There is no companion queue, inbox, shortcut or deduplication.
Handlers must tolerate redelivery. Normal inline ingress still rejects dispatch.

Use the same PostgreSQL database, cluster namespace, provider, `SlotSet` base,
count and tenant configuration on every participant. The zero-based slot
maps to `<base>1`, `<base>2`, etc. The first successful grant pins the slot
count for the namespace and provider/base, including while idle. A different
count requires a drained cutover to a new base or namespace. The adapter
must check the actual queue or topic and subscription, authenticate the sender
and verify its authority to supply the canonical envelope. Only plaintext
resolved groups without an explicit partition key are accepted. Bind only
single-active RabbitMQ, exclusive durable Pulsar or standard SQS receivers.
These are adapter requirements; selecting a provider does not configure it.

Use `ingress.agent()` for `AgentSpec::new` and the Balanced Host's
`postgres_startable_listener`. In its attach factory, call
`ingress.activate(cluster, lease)` before opening the receiver. A busy grant
prevents attachment even after SQL reassignment. Check the grant before each
pull; `dispatch` checks it again after inline admission. Keep visibility
renewal active while waiting, running and settling. Check again before positive
settlement, which requires successful handler completion. On error leave the
original for recovery. Call `settled()` only after settlement or relinquishment
has joined. Finish one delivery before dispatching another on this slot.

On graceful stop, halt intake, join admitted work, close the receiver and
convert the assignment with `into_retirement()` in the listener's withdrawal
method. Retain the resulting release-only capability until its `withdraw()`
succeeds. A timeout or lost reply is safe to retry against the same token,
even after another grant is issued. For failed startup,
withdraw only if no active receiver or work remains. Never detach callback
work. A failed or uncertain close, dropped grant, broker disconnect, loss of
SQL connectivity or expired lease leaves the durable slot guarded.

On Linux a supervisor can call `NativeSlotChild::observe` with the direct,
live `std::process::Child` after activation. It must share the worker's boot
and PID namespace. Call `observe_slot(agent)` for each additional grant while
the child is alive. After the OS confirms exit, `release_after_exit` removes
only observed tokens. A replacement still needs a current assignment and
fresh provider attachment. Without a supervised exit or confirmed withdrawal
the slot stays unavailable. No SQL transaction spans handler or broker I/O.

## Sending from a handler

Use `bus.send_from(&context, &command)` or `bus.publish_from(&context, &event)`
to carry the conversation ID and trusted origin into a new message. Each child
gets a fresh ID and records the parent as its cause. `propagate_header` selects
application headers; reply addresses, request tokens and response requirements
stay with the parent.

Set `BusBuilder::sender_service` to label ordinary remote sends and publications.
`context.sender_service()` reads that diagnostic label. Use `context.origin()`
for the identity authenticated by the receiving application.

## Starting a PostgreSQL agent over RabbitMQ

Enable `rabbitmq-agent-control` and register `RabbitAgentStart::attach` on a
Balanced Host with its `PostgresAgentStart` routes. Reserve the control queue
for one authenticated leader incarnation. Bind its UUID and cluster namespace
through `TrustedOrigin` and restrict broker access to that identity. Configure
the reply publisher and allowed return addresses separately.

Route `RabbitAgentStart` to `raddle.control.<destination UUID>` in the same
broker prefix and invoke it with a hosted reply queue. PostgreSQL checks the
leader epoch when claiming the assignment. `queued` confirms admission to
the factory mailbox; observe the Host for readiness. A timeout does not undo
a committed assignment.

## Waiting for command completion

For a `WireMessage` command with no business result, register a request
handler that returns the built-in marker after its work succeeds:

```rust,ignore
use raddle::Request;
use raddle_messaging::CommandCompleted;

impl Request for Record {
    type Reply = CommandCompleted;
    type Error = std::io::Error;
}

runtime.handle(|record: Record| async move {
    record.save().await?;
    Ok(CommandCompleted)
})?;
```

`bus.send_and_wait(record, origin).await` calls `invoke` and maps success to
`Ok(())`. A registered local request handler wins; its errors stay typed
in `InvokeError::Local`. For remote use, register `RemoteResponder::handle::<Record>()`
on the peer and configure the caller's invocation route and `ReplyHubInvoker`.
For native v1, a successful reply body contains a `raddle.command-completed`
v1 envelope with a JSON `null` payload. A valid negative reply has no body
and yields `InvokeError::Bus(BusError::RemoteFailure)`. If no reply arrives,
the wait can time out. `MissingResponse` belongs to the separate
`send_requiring_response` API, which creates no waiter.

Custom native v1 peers must set both IDs on the **outer** `raddle.native-reply`
envelope for success and failure. Copy the request's `raddle-request-token`
into `correlation_id` and its envelope ID into `causation_id`. `RemoteResponder`
already does this. `accept_reply` now ignores replies with missing or mismatched
causation and leaves the waiter pending.

`invoke_with` and `invoke_context` provide custom deadlines and cancellation.
Timeout returns `TimedOut`; explicit cancellation returns `Cancelled`.
Dropping the wait releases its native reply registration. None of these
undoes remote work. Completion does not imply final broker settlement.
Plain `send` waits only for admission or transport confirmation, and
`handle_returning` with `Ok(())` still produces zero messages.

## Invoking a recurring request

Use `Host::cron_timer_skip_while_running` with an async callback that awaits
`bus.invoke_context(request, context, options.for_skip_while_running())`.
Build the context from the occurrence's envelope and trusted origin; attach
the caller's cancellation signal with `with_cancellation`. Handle errors in
the callback and return so the timer can resume on its next future grid tick.

This opt-in policy caps the remote request/reply wait at five seconds. A
shorter remote or total deadline still wins. Local handlers keep their normal
execution budget. The invocation does not publish to subscribers or enqueue
an inbox or dead-letter job. A timeout removes the native reply registration,
but remote work can continue and overlap the next occurrence. Use an
idempotent handler when that matters. Manual publication remains separate.

## Explicit replies

`bus.send_with_reply_to(&query, "replies").await` advertises an alias and
returns the sent ID. On the receiver, register a remote endpoint with that
alias and bind it to the authenticated tenant and source using `response_route`.
An inline handler can then call `context.respond_to_sender(&answer).await`.
Only the configured caller receives that reply. Ordinary returned values
still follow their publication routes.

Await each reply before sending the next. A failed or cancelled publication
can leave delivery uncertain, so the handler and its clones cannot send again.
The permission expires when the handler ends. For a required response, use
`send_requiring_response` and return the requested type from the handler.

## Opt-in message start logging

Use `BusBuilder::handle_with_start_audit` in place of `handle` to register a
`MessageStartAudit` with a level and typed member selections. For example,
`MessageStartAudit::new(tracing::Level::INFO).member("category", |m: &Notice| &m.category)`
logs only the declared business value when the decoded message enters the
handler. Each declared member has its own structured `message_start_audit`
event at that level. Ordinary registrations and `LevelFilter::OFF` emit no
business-member events.

## Opt-in endpoint outcomes

Use `BusBuilder::wire_tap` after registering a local handler endpoint or direct
remote publisher. The callback receives the endpoint, wire contract/version,
message ID, operation and result. Local observations report what the typed
handler returned; remote observations report what the publisher returned.
Bodies, headers, tenant and error details are omitted. Keep the callback short:
it runs synchronously, and its panic cannot change the operation's result.

## Tracking local handlers in tests

Start `bus.track_activity()?` before sending messages on the normal `MessageBus`.
Call `session.wait_for_message::<Answer>(timeout).await` to wait for the first
recorded success or failure of that exact wire contract and version. Inspect
the returned record's `kind` to distinguish success from failure. Receipt and
explicit cancellation do not satisfy the wait. `session.history()` returns
payload-free records, including after a timeout.

A selected local endpoint without a matching contract and version records
`NoHandler` with that endpoint's alias. It does not satisfy a typed wait.

The session observes decoded messages at `BusBuilder::handle` registrations and
PostgreSQL `DurableEndpoint` handlers bound with `message_bus`. PostgreSQL
records carry a delivery ID. Success requires a committed handler scope, and
failure requires a persisted terminal disposition. A policy retry is visible
after it is persisted (`RetryScheduled`), but does not satisfy a typed wait.
Scheduled admission, unpersisted retry decisions, broker confirmation, and
remote execution do not produce typed outcomes.

For Host-owned volatile policy queues, attempts dispatched through the bus
produce outcomes after the queue updates its in-memory state. These records
have no durable delivery ID. `RetryScheduled` also does not satisfy a typed wait
for these queues.

For missing wire handlers, call `UnknownMessageHandler::no_handlers()` before
passing the handler to `unknown_messages`. Its private `snapshot()` lists
settled outcomes oldest first, up to `tracking_capacity`. Zero disables
collection. Give this handle only to callers authorized to read every message
on the endpoint. General activity tracking does not receive these bytes.

Register buffered queues with `BusBuilder::policy_queue`. For PostgreSQL,
migrate the store, configure handlers first, then call `BusBuilder::durable_policy`
with the same endpoint that will run the worker. Keep handler inventories
consistent across workers. `ReceivingEndpoint::dispatch_json_bytes` accepts
plaintext JSON using the bound trusted origin. Only tracked unknown contracts
retain first-admission bytes, subject to the envelope and handler limits.
Canonical identity still controls duplicates. PostgreSQL clears the extra
bytes on terminal settlement or envelope edits. A decoded envelope, local send
or replay has no original bytes. A missing local typed request still returns
`ExecutionError::Unregistered`.

Use `also_track` to enroll another bus and `wait_for_message_at` to select it
for a typed wait. Tenant, correlation and causation do not filter the wait
itself; observation filters can select which handler records are retained.
History keeps the first 1024 records; if records are lost before a match, the
wait returns `HistoryFull`. Dropping the session stops observation. A timeout
leaves handlers running.

For a test action followed by a wait for the observed local deliveries, use
`session.execute_and_wait(timeout, async { /* ordinary bus sends */ }).await`.
The operation counts only deliveries dispatched to ordinary local
`BusBuilder::handle` registrations on enrolled buses during the
action and the subsequent wait. Counting starts before queue admission, so
both deliveries waiting for capacity and buffered deliveries whose handler
hasn't started can keep the wait pending. Downstream sends count when they
reach these registrations. Unrelated traffic on an enrolled bus can also extend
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

`event_relay::attach` mounts one PostgreSQL event-to-outbox relay on a host.
It polls bounded pages, retries transient failures and pauses the affected
binding on a permanent error. Restart a repaired binding with the same
projection name and stream to resume from the committed checkpoint.

## Application heartbeats

Route `ApplicationHeartbeat` with the normal bus builder and opt in through
`MessageBus::attach_heartbeats`. The default interval is 30 seconds. Each
message reports the configured service and node, UTC send time, and elapsed
uptime. With no subscriber, the heartbeat is a no-op. Set
`HeartbeatPolicy::enabled` to `false` to disable it per environment.

## PostgreSQL documents

Configure `effects::PostgresDocuments` with a collection name and a typed
identity selector. Load optional or required documents into the handler's
resources to make them available to `Before` and the handler. Return decisions
using `Effect::storage`; document writes share the scope and trusted tenant
with the handler and its outgoing messages. Use `Upsert` explicitly when a
document may not exist. Documents are limited to 1 MiB of serialized JSON.

`PostgresDocuments::load` and `require` lock the row through the enrolled
transaction. For edits across transactions, use `documents.revisioned()`.
Its `load` reads without locking. Edit the snapshot's `value` and pass the
snapshot to `update` or return `StorageAction::Update` or `Store` through
`Effect::storage` with the revisioned repository. Keep the original tenant,
collection and document ID. `Nothing` skips storage. A missing or superseded
version returns `EffectError::DocumentConflict` at Read Committed. Stronger
isolation can instead report a PostgreSQL serialization failure. Reload in
a fresh transaction before deciding whether to retry.

Migration starts existing documents at revision one with a UUID shared by
that table's existing rows. Each independent upgrade generates its own UUID.
Updates check it alongside the tenant, collection, document ID and revision.
The constant defaults preserve the heap. PostgreSQL still takes an
`ACCESS EXCLUSIVE` lock and can scan rows to validate the revision check.
New inserts receive individual UUIDs. Every update, including an ordinary
unconditional write, advances the revision and replaces the UUID. Recreating
a deleted key starts at one with a fresh UUID. The direct update result is
provisional until commit. Use the ordinary repository for inserts and deletes.

## Serverless with a PostgreSQL outbox

Pair a `ServerlessWithOutbox` host with `BusBuilder::serverless_with_outbox`.
Register local aliases with `serverless_local` and confirmed publishers with
`remote`. The bus uses one PostgreSQL store and starts no worker.

`MessageBus::execute_serverless` commits the scoped handler and its delivery
intents before trying to confirm the remote jobs on that receipt. Check
`Committed::post_commit` separately from the root response: a flush error
leaves the root committed. Routed `send` and `publish` also commit their work
before confirmation; `BusError::OutboxPending` means the dispatch is already
in durable custody. `schedule` books work without sending it, even when due.

Configure a PostgreSQL `DurabilityPass` with `bus.outbox_transport()` and
the handlers for the configured local aliases. Run it explicitly through
`HostHandle::run_durability_pass`. The pass can deliver due local work and
retry unconfirmed sends without releasing future bookings.

## Node-local broadcast

`MessageBus::broadcast_local` delivers a typed event only on the current node.
It uses the node's configured local routes or invokes typed runtime subscribers
directly when those routes are absent. Plain serverless uses direct invocation;
mediator-only mode refuses broadcasts.
