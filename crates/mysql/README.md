# raddle-mysql

SQLx MySQL-protocol external-table ingress for Raddle. The initial provider
scope is caller-polled admission and explicit raw quarantine replay, qualified
against native MariaDB 13.1.2 on a private Unix socket. Oracle MySQL has not
been qualified.

Create a `Store` from an application-configured `MySqlPool`, then run
`Store::migrate` explicitly. Use `external_tables::Listener` with a trusted
tenant, source, destination, table mapping and explicit typed `Aliases`.
The source catalog may differ from the custody catalog but must use the same
server and InnoDB. The native columns are a single-column `CHAR(36)` UUID
primary key, a `LONGBLOB` JSON body, a `DATETIME` diagnostic timestamp and
an optional `VARCHAR` type alias. Identifiers are ASCII letters, digits and
underscores up to 64 bytes. The listener uses a registered alias or the
explicit default for null/empty aliases.

Source control is off by default. With explicit control, `provision_source`
can create the table in an existing catalog. Constructors and polling do no
DDL. Each physical source table belongs to one trusted binding in the store.
Configure a single custody store per physical table.

Concurrent polls on one table share a nonblocking database advisory lock.
Every source row is reselected with a row lock. Canonical admission or
quarantine and source deletion commit together; malformed rows can be
isolated while valid neighbors are admitted. Very large inputs, exhausted
quarantine budgets, and locked rows are retained at source. The bounded scan
cursor advances independently of admission. Closing or cancelling the poll
releases the connection and its advisory lock; reconcile an uncertain commit
by identity rather than interpreting a timeout as a rollback confirmation.

`Listener::admitted` reads one committed envelope within the trusted binding.
`search_quarantine` reveals bounded, private raw snapshots. Authorized callers
can replay one occurrence with a typed body correction and an actor/reason
audit; doing so preserves its original UUID and first quarantined time.
Accepted and corrected inputs are deduplicated against retained stored
body/alias bytes and their typed canonical content. Diagnostic timestamps
never set canonical creation times.
Do not authorize operators or routing from producer-supplied payload fields.

## Same-database native queue sender

Apply `Store::migrate`, then use `Store::native_queue` and
`NativeQueue::provision` to bind a trusted tenant and destination in this
database. `Store::outbox_transaction` commits business DML and
`Scope::stage_native` together. Use InnoDB tables and avoid SQL that implicitly
commits the transaction. A failed or cancelled staging call prevents commit.

Poll `NativeQueue::handoff_once` to move one committed outgoing row. Inserting
the unchanged envelope into the registered destination and removing the
outgoing row share one InnoDB commit. Rollback retains the pending row. An
identical existing copy confirms custody without duplicating it; a conflicting
copy leaves both rows in place. `NativeQueue::received` reads the committed
envelope by identity. Handoff does not establish handler execution. This
sender leaves remote rows for the remote publisher and does not infer routing
from envelope headers.

If native queue tables are missing in a migrated database, pause native
activity and call `Store::rebuild_native_queue_storage` with the exact
database name on an authorized maintenance connection. It recreates missing
tables empty, preserves surviving tables and staged outbox work, and can be
retried if a DDL statement fails. Re-provision trusted bindings if the
registration table was lost.

### One-time native scheduling

Inside `Store::outbox_transaction`, call
`Scope::stage_native_at(destination, &envelope, not_before)` to persist a
UTC deadline and the original envelope with your business writes. Deadlines
are rounded up to database microseconds; an already reached deadline can
be handed off on the next poll. This uses the existing indexed outbox
`ready_at` column and leaves the envelope bytes and UUID unchanged.

The configured queue's `NativeQueue::handoff_once` compares the deadline
with database UTC. Until then, the message remains in outgoing custody
and cannot be admitted or handled. Once due, the same handoff, admission,
and registered worker path handles it as an ordinary native delivery.
Applications can explicitly register these polls with `raddle_host::Host`
and choose their cadence. See the [hosted MariaDB case](tests/outbox/scheduled.rs).

## Remote transactional outbox

Use `Scope::stage` inside `Store::outbox_transaction` to commit the original
envelope with business writes for an application-configured remote alias.
Remote and native rows use the same outbox schema and separate delivery
modes. A failed business transaction publishes nothing.

Run `outbox::Worker::run_once_for` on an authorized tenant and destination
with a confirmed `Transport`. The worker locks one due remote row, passes the
trusted tenant and alias through `Transport::publish_scoped`, and commits
removal only after the transport confirms acceptance. Refusal or uncertainty
defers the original row using database UTC and preserves its UUID and bytes.
Acceptance is not consumer completion. If the peer accepts and local
settlement fails or is uncertain, the same envelope can be sent again.

## Tenant custody maintenance

Stop admission and drain workers for the selected tenant before maintenance.
`Store::clear_envelope_storage` removes staged delivery and external inbox
custody. `Store::clear_all_custody` also removes native queue rows and their
replay audit records in the same transaction. Both require the exact
database name and preserve routing definitions and application tables.

## Stored request responses

After `Store::migrate`, bind `Store::request_handler` to an authorized tenant
and a stable operation name. Call `execute(key, request)` with a printable
ASCII idempotency key and the exact request bytes. The handler's InnoDB
business writes and response bytes commit together.

The same tenant, operation, key, and request replay the committed response
without running the handler. A different request under the same key is
rejected. A refused handler rolls back the claim and effects. If commit is
uncertain, retry with the same key and request.

## Native queue recipient

`NativeQueue::admit_once` commits one queued delivery into the durable inbox.
`durable::Worker::for_native_queue` polls the selected tenant and destination
and dispatches to registered typed handlers. The worker cannot claim a
delivery before it is admitted. Its business DML and successful settlement
commit together. A terminal handler refusal rolls back the handler's writes
and retains the original envelope in terminal custody. A cancelled poll
leaves the admitted work retryable without another queue admission.

`NativeQueue::delivery_state` distinguishes queued, inbox-ready, completed,
and dead-lettered work. The handler sees the configured tenant and recipient,
regardless of producer headers. The same `durable::Worker` can also poll the
durable inbox of an external-table listener. Authorize each binding before
operating on it; handler transactions do not make external network effects
atomic.

### Wolverine SQL transport intake

With `wolverine-interop` enabled, migrate the Raddle store and provision the
native queue for the Wolverine adapter's configured tenant and destination.
`WolverineMySqlQueue::poll_into_raddle_inbox` uses that store's connection to
decode Wolverine binary frames, commit ready inbox custody, and settle their
transport rows in the same transaction. The transport and Raddle databases
must be on the same MariaDB server. `durable::Worker::for_native_queue` then
runs registered handlers independently; no `admit_once` call is needed for
this ingress. Identical redeliveries retain existing completion or failure
state; a different envelope under the same scoped UUID rolls back the poll.

## Exact native dead-letter replay

After authorizing the selected tenant and recipient, use
`NativeQueue::dead_letter(id)` to read its current terminal episode. Pass that
selection, the authorized tenant, actor, and reason to `Store::replay_dead_letter`.
Reopening the original inbox row and writing its audit share one InnoDB
transaction. The UUID, exact envelope bytes, and recipient stay fixed. A
stale or consumed selection reopens nothing. A database error or timeout
does not establish the commit outcome.

The next ordinary native worker poll can handle the reopened row. Replay does
not resend through the queue, edit the body, or settle the handler in the
operator transaction. This is the exact-selection counterpart to
[Wolverine V6.62.0 relational replay](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Wolverine.RDBMS/Durability/MoveReplayableErrorMessagesToIncomingOperation.cs#L20-L55).

### Filtered native replay

List current native terminal episodes with
`NativeQueue::dead_letters_by_code("handler-rejected", None, 10)`. The
configured queue fixes the database, tenant, and destination; the failure code
is an exact match on the worker's stored classification. Listing is read-only
and returns metadata without reading envelope bytes. Use the page's
`next_after()` with the same code to continue in UUID order. Pages are live
views of the queue.

After separately authorizing replay, call `page.replay(actor, reason)` to
reopen the still-current episodes from that preview. It returns the UUIDs
reopened in the bound queue. The entire page's changes and audits commit
together, and a stale or previously used episode is skipped. Any newly
matching delivery needs its own preview. The ordinary worker handles the
original messages after commit.

### Replay all matches by wire contract

`NativeQueue::replay_all_dead_letters_by_contract(contract, actor, reason)` is
a separately authorized operation for one configured database, tenant and
destination. It matches the exact wire contract in validated retained
envelopes, across all terminal episodes in the initial database snapshot.
Unreadable or identity-mismatched envelopes cannot establish a match. The
operation does not depend on a preview or its page size.

The selection is read in UUID order, and each episode is checked again
against the current inbox row before it is reopened. The transaction commits
all the reopens and their audits together and returns the number reopened.
The original rows are immediately eligible for the next normal worker poll.
By comparison, Wolverine's relational `ReplayMatchingAsync` marks matching
dead letters for a later durability pass.

Each call takes a new snapshot, so retrying after an error or timeout can
include newly terminal episodes, including a replayed delivery that failed
again. An error or timeout does not establish the commit outcome.

### Request replay for later recovery

An operator authorized for staged replay on one configured queue can call
`NativeQueue::request_replay_all_dead_letters_by_contract(contract, actor, reason)`.
It uses the same exact contract and current-episode checks as immediate replay
and returns the number of **new requests committed**. Terminal rows remain
dead letters; their marks and operator details persist even when recovery is
offline. `NativeQueue::replay_requested_at(id)` reads the committed mark.
Repeating a request does not count or change existing marks. A later call can
mark a new failure episode.

Poll `NativeQueue::recover_replay_once()` separately from admission and handler
polling. Each successful poll consumes one request, reopens that original row,
and writes the replay audit using the stored operator details in a single
transaction. The registered worker can then process the unchanged envelope.
Immediate replay remains available; if it reopens a marked episode first, that
request is cleared by the same commit and recovery will not reopen it again.
`NativeQueue::pending_replays` lists only marked, active failures in the
configured queue, without reading their envelope bodies. A Host can register
recovery and recipient polls as supervised application services.

### Native archive and restore

After `Store::migrate`, use the authorized `NativeQueue::dead_letter(id)` to
select an exact native failure episode, including an archived one. The
payload-free result reports its archive timestamp. `archive_dead_letter`
sets that timestamp and clears any pending replay request in one transaction.
It keeps the dead state, original envelope and identity, failure episode,
failure time, and code. Active previews, replay, marking and recovery exclude
archived episodes.

`restore_dead_letter` clears the timestamp. The same failure is visible again
and remains dead and unmarked until a separate, authorized replay action. Both
operations check the selected queue and episode. An archive/restore cycle
invalidates old selections, even though it preserves the failure episode.
Authorize the archive or restore separately from reading the queue. Neither
operation dispatches or deletes a message.

With separate authorization for the entire group, use
`NativeQueue::archive_all_dead_letters_by_code` and
`NativeQueue::restore_all_dead_letters_by_code`. Each operation updates all
eligible dead letters in that tenant and queue with the exact stored native
failure code, independently of preview paging. One transaction changes the
group and returns the number of transitions. Already archived rows are
excluded from archive; active rows are excluded from restore. Raddle's
failure code is a native classification, not a Wolverine exception fingerprint.

## Native saga handlers

After `Store::migrate`, register a typed handler with `Worker::handle_saga`.
Supply a stable `SagaState::NAME` and a correlation UUID from each decoded
message. The trusted worker tenant, saga kind, and UUID identify the state.

`SagaTransition::Save` persists the returned state; `Complete` removes it.
The application decides whether a missing correlation starts a saga. Saga
state and handler SQL commit with inbox settlement; a refusal rolls them
back and leaves the message in terminal custody.

A saga handler can call `durable::Scope::stage_native(destination, &envelope)`
to stage a follow-up for a provisioned destination in its configured tenant.
The worker commits the saga mutation, handler SQL, outgoing rows, and input
settlement together. If staging or settlement fails before commit, the
transaction rolls back and the input stays ready to retry. An error or
timeout during commit does not establish its outcome. A handler rejection
still takes the normal terminal path with its effects and outgoing rows
rolled back.

Provide the output UUID, body, and any correlation or causation metadata on
the envelope. Staging keeps it unchanged for `Worker::handle_saga`. If you
register with `Worker::handle_saga_with_identity`, staging fills a missing or
empty `saga-id` header with the resolved saga ID. A separate native handoff
transfers the committed output; admission and recipient execution follow
separately.

## Logical deduplication

Provision the hash or collation-aware string claim table explicitly through
`Store::logical_claims`. `Scope::claim_logical` commits an allowed claim
with business writes and delivery completion. A rolled-back handler does
not reserve the ID. The comparison modes use separate tables. Reap expired
claims after the application's retry and replay window.
