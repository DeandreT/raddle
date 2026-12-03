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
