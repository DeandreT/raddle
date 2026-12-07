# raddle-oracle

Oracle-backed native Raddle inbox and transactional outgoing custody. Build with
Rust 1.95 and a C compiler; at runtime `rust-oracle`/ODPI-C loads the compatible
Oracle Client libraries from the application environment. This crate does not
bundle OCI or use SQLx for Oracle.

1. Create a `Store` for an application schema using a bounded Oracle Net connect
   descriptor. Call `initialize` once in that fresh schema with table creation
   permission. Oracle DDL commits independently of application transactions.
2. Authorize the tenant and resolve the destination in application code. Use
   `DeliveryKey::new` with the native `Envelope::id`, then `Store::admit` and
   await durable custody before acknowledging an upstream delivery. `Duplicate`
   reports pending or handled custody; changed canonical bytes under the same
   key are an error.
3. Use `Store::handle` for one exact pending key. The synchronous handler runs on
   a bounded blocking executor. `Scope` offers business DML/queries with
   data-only `Bind` parameters and outgoing staging on that same session.
   Queries yield owned scalar or tuple values. Returning an error rolls back
   effects and leaves the incoming row pending. Callbacks must avoid external
   effects and autonomous transactions.
4. Enable each outgoing mode explicitly. For remote publication, apply
   `Store::initialize_outbox` once and stage with `Scope::stage_outgoing`. For
   same-schema queue delivery, apply `Store::initialize_native_queue` once and
   stage with `Scope::stage_native_outgoing` using a configured queue handle.

Keys scope the native UUID to tenant, destination and inbox/outbox lane. Tenant
and destination are binary UTF-8 keys; the UUID uses the native RFC byte order
in `RAW(16)`. BLOBs contain Raddle’s canonical envelope bytes; they are not the
Wolverine serializer or .NET `Guid` wire layout.

The store holds a blocking slot until the Oracle operation finishes, even if the
awaiting future is dropped. Configure connection deadlines and handle `Busy`,
`Locked`, and unknown commit outcomes at the application boundary. Use the same
incoming key to reconcile uncertain outcomes. The store starts no background
workers.

## Polling the inbox

Register a synchronous transaction handler for a trusted tenant and destination
with `inbox::InboxWorker::new`, then call `run_once` from the application's
polling loop. It discovers one pending row in that binding, preferring the
oldest available row, and skips rows locked by other workers. The handler uses
the same `Scope` as `Store::handle`: its business writes, outgoing staging and
the pending-to-handled change commit together. The worker reports success only
after commit.

With `run_once`, a handler error rolls back and leaves the row eligible on a
later poll. The caller controls cadence and whether to poll again after an error.
There is no automatic backoff, attempt limit or scheduled retry.

In Wolverine V6.62.0, `PersistMessagesWithOracle` enrolls the Oracle message
store, whose [`BuildAgent`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/OracleMessageStore.cs)
starts the per-database durability agent. Its
[`RecoverIncomingMessagesCommand`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Persistence/Durability/RecoverIncomingMessagesCommand.cs)
loads globally owned incoming rows by receiving address, claims them for the
node and enqueues them into the registered listener's normal handler pipeline.
Oracle also supports marking the exact incoming delivery handled in the
handler's transaction. Raddle's caller-polled worker takes the row lock and runs
the synchronous handler in that same transaction; it needs neither a separate
durable owner assignment nor a listener buffer.

### Recovering an ordinary node's reserved inbox work

Use `initialize_inbox_ownership` to opt into durable node reservations.
Register each receiver with `register_inbox_node`, then use `InboxNode::admit`
to commit incoming bytes and reserve that delivery for the registered
incarnation. An identical admission cannot take over an existing reservation.
The owning receiver can hand off its reservation with `InboxNode::handoff`;
normal `InboxWorker` polling handles a row after handoff, in a separate
transaction. `incoming_state` reports reserved work as pending;
`incoming_owner` distinguishes it from pending work available to a poll.

When the trusted host confirms an incarnation has departed, call
`depart_inbox_node` with its ID. This changes membership only. A surviving
registered node calls `InboxNode::recover_one` for an authorized binding. It
changes at most one unlocked reservation whose owner is absent from the same
schema's registry to ordinary pending custody. The reservation is released
before normal handler dispatch; the envelope and delivery key are unchanged.
Dropping a client or missing an OCI call deadline is not evidence of node
departure. The application owns liveness detection and polling cadence.

In Wolverine V6.62.0, an ordinary
[`DurableReceiver`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Runtime/WorkerQueues/DurableReceiver.cs#L1504)
persists its assigned node number before enqueueing; the
[durable Oracle queue listener](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/Transport/OracleQueueListener.cs#L422)
commits the node number at queue-to-inbox handoff. The shared
[`NodeAgentController`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Runtime/Agents/NodeAgentController.HeartBeat.cs)
ejects stale peers through provider persistence. Oracle's node deletion also
attempts to clear its inbox and outbox ownership. Separately, Oracle builds
the shared [`DurabilityAgent`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Wolverine.RDBMS/DurabilityAgent.cs);
outside Solo mode, it schedules
[`ReleaseOrphanedMessagesCommand`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Wolverine.RDBMS/Durability/ReleaseOrphanedMessagesCommand.cs)
to find persisted owners absent from the active node list and release their
rows. Oracle uses the command's unbatched update fallback. A later recovery
pass claims globally owned incoming work by destination. Single-node
listeners and global partition queues are excluded from that ordinary dispatch
pass and are recovered on the listening node.

Raddle models same-schema ordinary inbox membership and the separate orphan
release step. It does not implement ancillary membership caching, exclusive
listeners, or orphaned outbox recovery.

#### Expired membership

Wolverine's main Oracle store persists `health_check` with the node's identity
and assignment capabilities. The
[`OracleNodePersistence` heartbeat](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/OracleNodePersistence.cs#L345)
updates it using the Oracle clock. The shared
[`NodeAgentController` health check](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Runtime/Agents/NodeAgentController.HeartBeat.cs#L587)
compares it against the stale timeout and requires consecutive stale
observations before ejecting a peer. Only a node holding the leadership lock
can eject the recorded leader. Capabilities and the optional load
advertisement are for assignment, not proof of liveness.

For an ordinary same-schema Oracle deployment, opt in with
`initialize_inbox_heartbeats`, then register a new incarnation with
`register_heartbeating_inbox_node` and renew it using `InboxNode::heartbeat`.
Oracle computes and checks the persisted membership deadline. A missed
deadline blocks the incarnation from renewing or acquiring or handing off
work. The host can poll `InboxNode::reap_expired_peer` from a live
heartbeating incarnation to remove at most one expired member. This scan
does not name a victim or modify its inbox rows. A subsequent binding-scoped
`recover_one` makes an orphaned reservation eligible for the normal worker.
Manually registered nodes without a deadline still require an explicit
departure and are excluded from the expiry scan.

This is a caller-driven scan with a hard database-clock deadline, not
Wolverine's repeated-observation or leader-protection policy. It starts no
heartbeat or scheduler tasks and introduces no leader role or election.

### Terminal handler rejection

After `Store::initialize`, create the separate table with
`Store::initialize_dead_letters`. Poll the registered handler with
`InboxWorker::run_once_with_policy(FailurePolicy::DeadLetterRejected)` to make
an explicit `Error::Rejected` terminal for that poll. Other errors still
propagate. `run_once` and `Store::handle` continue to leave refusals pending.

The handler's business writes and any staged native or remote outgoing rows
roll back on the handler session. Only after a successful rollback does a new
session delete the exact still-pending inbox row and insert its original bytes,
tenant, destination, UUID, rejection code and message, and Oracle failure time
in one settlement transaction. A known settlement failure rolls back the move;
`DeadLettered` reports only a confirmed commit. A concurrent worker that has
already settled the row takes precedence. Inspect `incoming_state` and
`dead_letter` by the original key after an uncertain outcome.

The move leaves no handled marker. A later admission can create a new inbox
row at that key; `dead_letter` reads the latest terminal failure.

Wolverine V6.62.0's
[`MoveToErrorQueue`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/ErrorHandling/MoveToErrorQueue.cs)
policy asks the ordinary durable receiver to move the failed envelope. Without
an external dead-letter sender, the
[`DurableReceiver`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Runtime/WorkerQueues/DurableReceiver.cs)
uses Oracle's
[`MoveToDeadLetterStorageAsync`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/OracleMessageStore.Incoming.cs#L228),
which deletes incoming custody and inserts the failure record in its own
transaction. Raddle guards the move by the full original binding and leaves
failure metadata outside the native envelope bytes.

### Replaying one dead letter

After `initialize_dead_letters`, use `initialize_dead_letter_replay` to create
the replay history table. Select the latest terminal record at the exact
tenant/destination/UUID with `dead_letter_record`, and separately authorize
`replay_dead_letter` for that record. The store locks and reads that stored
record, inserts its original bytes into the pending inbox, updates replay
history for that binding, and removes only the selected dead letter in one
transaction. A missing record or an identical inbox row returns `false`;
different bytes under an occupied inbox key return an identity conflict. None
of these cases consumes a dead letter. After a successful replay, run the
normal inbox worker in a separate transaction. Inspect the inbox and dead
letters by key after an uncertain commit.

At V6.62.0, Wolverine's public
[`IDeadLetters.ReplayAsync`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Persistence/Durability/IDeadLetters.cs#L74)
marks matching unarchived rows via the
[Oracle store](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/OracleMessageStore.DeadLetters.cs#L283).
The shared
[`MoveReplayableErrorMessagesToIncomingOperation`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Wolverine.RDBMS/Durability/MoveReplayableErrorMessagesToIncomingOperation.cs)
runs later in a durability batch transaction. It copies the stored body, UUID,
message type, and receiving address into a new incoming row, writes replay
count and first-failure/last-replay times to history, and deletes the moved
dead letters. History is part of that transaction; archiving and operator
actor/reason audit are not prerequisites. Raddle performs the exact move on
the caller's request instead of marking rows for a background pass. It scopes
history by the full binding rather than grouping by UUID and does not add
archive, filtered/bulk replay, or operator-audit operations.

## Explicitly scheduled inbox delivery

After `Store::initialize`, opt in with `Store::initialize_scheduled_incoming`.
The setup adds a due timestamp and installs the replacement state check before
removing the old check. Run setup outside business transactions with one
installer and no concurrent schema changes. Each DDL commits separately. If an
attempt fails, wait for its session to finish before retrying the same setup
method. It verifies the existing due column and state checks, then applies only
the remaining steps. A complete install is left unchanged; an incompatible
layout is refused. Do not recreate the custody table to resume this setup.

`Store::schedule_incoming` books an ordinary message with an explicit UTC
execution time and the same trusted tenant, destination and UUID as immediate
admission. A scheduled row is not eligible for `handle` or `InboxWorker`.
Call `Store::promote_due_incoming` for a configured binding to lock and move one
due row to pending, using `scheduled_at <= SYSTIMESTAMP`. Its transaction does
not invoke the handler. After that commit the normal inbox worker owns the
row for its handling transaction. An identical retained booking does not
change its due time, and a late repeat does not reopen a handled row.

The Wolverine V6.62.0 path starts with
[`IMessageBus.ScheduleAsync`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/IMessageBus.cs)
and durable local inbox persistence. The shared
[`RunScheduledMessagesOperation`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Wolverine.RDBMS/Durability/RunScheduledMessagesOperation.cs)
calls Oracle's
[`PollForScheduledMessagesAsync`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/OracleMessageStore.Scheduled.cs).
Wolverine selects scheduled rows with execution time at or before UTC now,
commits promotion and node ownership, then enqueues them. Raddle uses the
Oracle clock and commits pending eligibility with no persistent node owner.
The worker acquires ownership through its row lock in the next transaction.
The caller runs both operations; there is no scheduler or automatic retry.

### Inspecting, canceling, and rescheduling

`Store::scheduled_incoming_at` reads the due time by exact `DeliveryKey`.
`Store::cancel_scheduled_incoming` removes that booking, and
`Store::reschedule_incoming` changes only its due time. Both mutations match
the full tenant/destination/UUID and the scheduled state in one statement.
After promotion, inspection returns `None` and either mutation returns `false`;
neither can alter pending or handled work. Cancel removes the unpromoted
booking without leaving a handled marker. A later explicit rebooking is a new
operation.

Wolverine's public
[`IScheduledMessages`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Persistence/Durability/ScheduledMessageManagement/IScheduledMessages.cs)
is implemented directly by
[`OracleMessageStore.ScheduledMessages`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/OracleMessageStore.ScheduledMessages.cs).
Its ordinary query and cancel filter scheduled rows, and reschedule updates
only execution time for a scheduled UUID. Raddle's exact operations also require
tenant and destination, so a same-UUID booking in another binding is preserved.
These operations cover individual bookings; filtered lists, summaries, bulk
cancellation, and saga-specific management are separate scopes.

## Using both delivery modes

`Store::initialize` creates only the original custody table. In a fresh schema
using both modes, run `initialize`, `initialize_outbox`, then
`initialize_native_queue`. Each is one-time DDL, outside handler transactions.
Remote publication uses the outgoing lane of `raddle_custody`; native staging
and ready custody use `raddle_native_queue`. They can use the same tenant,
alias, and UUID independently. Inspect remote custody with `Store::outgoing`
and native custody with `NativeQueue::state`.

Wolverine selects the native path for a configured durable Oracle queue endpoint
(`ToOracleQueue` / `ListenToOracleQueue`), not for a general remote sender.
Raddle makes the same choice in application configuration: bind a `NativeQueue`
to the store for local delivery, or bind an `OutboxWorker` to the tenant's
configured transport for remote publication. The chosen staging method keeps
that mode in its respective storage. Message headers do not select a worker,
tenant, or destination.

## Same-schema Oracle queues

For explicit native delivery, call `Store::initialize_native_queue` after
`Store::initialize`, then bind a trusted tenant and destination using
`Store::native_queue`. Pass that handle to `Scope::stage_native_outgoing` in the
source handler. The handle must come from the same `Store` instance or a clone
and match the incoming tenant. Header values cannot route a delivery.

1. `NativeQueue::handoff_once` commits the transition from staged sender custody
   to ready queue custody. `NativeQueue::receive_once` cannot take a staged row.
2. `NativeQueue::receive_once` removes a ready row and durably admits the exact
   UUID and wire bytes to the receiver's inbox in one transaction. An identical
   existing inbox row satisfies delivery. A byte conflict retains both records,
   parks the queue row, and returns `ReceiveOutcome::Conflicted` with the exact
   key. Subsequent polls skip the parked row so later work in that binding can
   proceed. `NativeQueue::state` reports `Conflicted` and
   `NativeQueue::conflicted` reads the retained envelope for application
   reconciliation. There is no automatic redrive or overwrite.
3. The caller uses the key from `ReceiveOutcome::Admitted` with `Store::handle`
   in a separate transaction. If a move's commit outcome is unknown, inspect
   native queue and inbox custody by the original identity.

The two moves use Oracle `FOR UPDATE SKIP LOCKED` and process one row per call,
oldest unlocked first within the configured binding. Neither calls a remote
transport. The staged and ready phases share a native table; existing remote
outbox rows are never auto-adopted. The inbox is still Raddle's ordinary
durable inbox.

Oracle rolls back a uniqueness violation at the statement level. If a native
stager sees a duplicate but the ready row moves before the follow-up read, the
stager checks the exact inbox key and accepts only byte-identical custody.

This models the **ordinary durable Oracle queue** in Wolverine V6.62.0.
[`ToOracleQueue`/`ListenToOracleQueue`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/OracleConfigurationExtensions.cs)
register the Oracle transport, which requires an Oracle message store.
[`OracleQueueSender`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/Transport/OracleQueueSender.cs)
commits outgoing-to-queue together, and
[`OracleQueueListener.TryPopDurablyAsync`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/Transport/OracleQueueListener.cs)
has a second commit for queue-to-incoming. There is no single transaction
from original outbox to receiver inbox. The pinned listener deduplicates by
message ID and receiving address; the native queue also compares bytes and
parks conflicts so both records survive. This implementation covers immediate
staged delivery within one schema; scheduled queues, direct sends without
staging, buffered endpoints, and cross-database routing are separate paths.

## Remote outgoing publication

Bind each worker to the tenant's configured `raddle::transport::Transport` and
the exact destination alias staged by the handler. A poll claims one eligible
row for that pair using an Oracle row lock and a database-clock lease, then
commits and releases the session before transport I/O. It uses the persisted
alias and unchanged envelope. The earliest eligible row is preferred within
the pair (readiness, stored time, then UUID), but retry delays and skipped locks
mean there is no strict FIFO guarantee.

Only a transport confirmation removes the row. A refusal (including an
unregistered alias) parks the row for inspection through `Store::outgoing`;
there is no automatic redrive for a refusal. A timeout or uncertain send keeps
the row and makes it eligible after the retry delay. Expired claims can be
reacquired. An old token or expired lease cannot settle a newer claim. If a
confirmation is lost or local settlement fails after acceptance, a later poll
may resend the same UUID. Delivery across Oracle and the remote transport is
not exactly-once.

The reference is Wolverine V6.62.0
([pinned Oracle store](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/OracleMessageStore.Outgoing.cs),
[recovery command](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Persistence/Durability/RecoverOutgoingMessagesCommand.cs),
[durable sending agent](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Persistence/Durability/DurableSendingAgent.cs)).
Its ordinary recovery reads a destination batch of `AnyNode` rows with no
explicit sort, reassigns survivors to a node, and removes confirmed sends.
This worker uses scoped per-attempt leases in place of node assignment. It
does not implement Wolverine's expiration/discard, dead-letter move, or
background scheduling. Wolverine's
[Oracle queue sender](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/Transport/OracleQueueSender.cs)
can atomically move an outbox row into a queue or scheduled table in the same
database. That separate mode is outside this remote worker.
`external_tables::Listener` polls an application-owned Oracle table using
explicit source columns and a default contract or exact type aliases. It
deletes a source row only with committed inbox admission. Malformed and
unregistered inputs stay in the source; continue with the returned cursor.
Registered handler failures use ordinary Oracle dead-letter replay.
