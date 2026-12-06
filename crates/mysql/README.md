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
sender does not publish remote rows or infer routing from envelope headers.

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
### Tenant custody maintenance

Stop admission and drain workers for the selected tenant before running
maintenance. `Store::clear_envelope_storage` removes staged and scheduled
outbox rows and external inbox custody, leaving native queue records in place.
`Store::clear_all_custody` also removes native queue records in the same
transaction. Both require the exact database name and retain routing
definitions and application tables.
