# raddle-sqlite

Single-node durable messaging for raddle using SQLx and SQLite. Local work,
transactional fan-out, outbox publication, retries, scheduling, and audited replay
share application-owned transactions. The built-in store uses WAL and full
synchronization on a local filesystem.

Tagged event boundaries read across streams in one trusted tenant. An
append against a loaded boundary refuses newer matching events and rolls
back the surrounding scope on a conflict. Load directly on the worker
scope to include earlier, uncommitted writes in that transaction.

SQLite has one active writer. Keep handlers short and free of network effects;
use PostgreSQL when parallel writers or its saga-dispatch features are needed.

## Lightweight saga state

Apply `Store::migrate`, implement `SagaState` with a stable kind, and register
the typed handler with `Worker::handle`. `Scope::load_saga` and
`Scope::insert_saga` use the inbox claim's tenant and an explicit string ID.
Inserts start at revision one and refuse to overwrite an existing identity.
`Scope::save_saga` checks the loaded revision and rejects a snapshot from
another tenant. Saga writes, outgoing messages staged on the scope, and inbox
completion share the transaction. Discard snapshots from rolled-back scopes.

`Store::load_saga` reads committed state for an application-authorized tenant.
The API provides load, insert and revision-checked update; the application
owns correlation, lifecycle policy and database selection.

## Transactional event streams

Apply `Store::migrate`, then use `events::EventStream` with a tenant, UUID, stable
aggregate contract, and epoch. In a registered `Worker::handle` handler, use
the tenant from `Scope::tenant()` and call `Scope::append_messages` with
`ExpectedRevision::NoStream` to start a stream or `ExpectedRevision::Exact(n)`
when the stream head must still be `n`. The first event is revision 1, and
each event advances the revision by one. Use `Scope::append_events` with
canonical envelopes to preserve caller-supplied event UUIDs and wire versions.
Envelopes must fit the default wire limits. Event identities are unique within
a tenant; reusing an event UUID is a conflict.

Successful appends, `Scope::stage` outgoing work, and inbox completion commit
on the worker's one SQLite connection. The returned revision is provisional
until commit. A stale revision or other failed or cancelled append makes the
scope rollback-only, even if the handler catches the error. This commits outbox
custody; it does not publish to a broker from inside the transaction.

`Scope::rehydrate` folds a typed aggregate up to an explicit event limit.
`Scope::decide` applies a pure decision and appends its returned events at the
observed revision in the same transaction as handler writes and outgoing
messages. Register upcasters for older event versions.

After commit, `Store::load_events` returns the stream head and a bounded ordered
page after an exclusive revision. The read uses an application-authorized
tenant and does not upcast the original envelopes.

The [durable example](https://github.com/DeandreT/raddle/blob/main/crates/sqlite/examples/sqlite_durable.rs)
commits a credit, closes and reopens the database, then applies the credit once.
Run it against a dedicated example file from the repository checkout:

```sh
cargo run -p raddle-sqlite --example sqlite_durable -- /path/to/example.sqlite
```

Repeat the command with the same file: the balance remains 25 and the second run
reports `processed=false`. The example's fixed message identity and routing
snapshot deliberately model redelivery; do not reuse them for different input.

`external_tables::Listener` transfers rows from a configured application table
in the same SQLite file. Register a default message type or exact per-row aliases,
then call `poll_once`; inbox staging and source deletion commit together. A
malformed or unregistered row stays in the source and can be passed using the
page cursor. Handler failures after transfer use ordinary inbox replay.

To book one-off work, call `Scope::stage_scheduled` with each delivery's due
time. The booking commits with the application's writes. `Store::schedule`
lists, summarizes, cancels and reschedules bookings within one trusted tenant,
destination and delivery kind. Ordinary delayed jobs and retries stay outside
booking management. The existing worker claims due work; the initial claim
identifies the delivery as promoted from a booking.

- [Backend guarantees and qualification](https://github.com/DeandreT/raddle/blob/main/docs/adapters.md)
- [Staging, destination admission and lease boundaries](https://github.com/DeandreT/raddle/blob/main/docs/sqlite-custody.md)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

## Transactional documents

`Documents` loads typed documents by tenant and collection within an existing
SQLite scope. Apply `raddle::storage::StorageAction` decisions to commit document
changes with business writes, outgoing messages, and inbox completion. A worker
scope enforces its custody tenant. `StorageAction::Store` updates an existing
document; use `Upsert` to allow insertion.

## Dead-letter management

Dead-letter metadata searches support tenant-scoped paging, exact filters and
counts by native failure code. Archive and restore operate on bounded batches
without moving or rewriting the original envelope. Restore leaves the delivery
dead; it can then be replayed through the ordinary audited API.

Batch replay uses the same pending quota as ordinary replay. It records one
audit per requeued delivery and rolls back the whole batch if it cannot fit.
Explicit discard removes the selected custody and its attached audit. For
retention, expire old audit rows separately; archive pruning preserves any
delivery that still has replay history.

For classified terminal failures, `fail_with_diagnostic` stores a stable
category/site fingerprint and optional operator-safe text. Searches and
mutations can use the fingerprint and literal text filters. Unclassified
historical rows still group by their stored native failure code.

## Native queue transport

`native_queue::Queue` addresses a queue by **file, table prefix and queue
name**. The `main` prefix is the default. Changing a prefix selects different
tables; it does not move messages or change the envelope tables.

Provision each queue in its file. `send` and `schedule` write transport
custody, `publisher` plugs into `OutboxWorker`, and `poll_into` transfers due
messages into the receiver's inbox using one SQLite writer transaction.
`poll_buffered` instead removes work before giving it to the caller. Poll
each configured queue independently on a bounded interval. Timestamps and
rowids order ties within a queue; there is no global ordering across queues
or files.

`native_queue::Registry` keeps a master mapping to separate files. Register
the configured tenants at startup and register new authorized tenants at
runtime. Registration publishes the mapping after migrating the tenant's
inbox/outbox and provisioning its configured queues. A receiving application
can page `tenants_after` and `resolve` the keys to maintain one set of polls
per file. `Tenant::poll_into` supplies the trusted tenant key. Message headers
cannot choose a file.

`Queue::purge` removes that queue's ready and scheduled rows. The envelope
store's `clear_tenant_custody` has a separate scope and leaves those
transport tables alone.

MIT licensed. Source versions are not evidence of a registry release.
