# raddle-sqlite

Single-node durable messaging for raddle using SQLx and SQLite. Local work,
transactional fan-out, outbox publication, retries, scheduling, and audited replay
share application-owned transactions. The built-in store uses WAL and full
synchronization on a local filesystem.

SQLite has one active writer. Keep handlers short and free of network effects;
use PostgreSQL when parallel writers or persisted sagas/conversations are needed.

The [durable example](https://github.com/DeandreT/raddle/blob/main/crates/sqlite/examples/sqlite_durable.rs)
commits a credit, closes and reopens the database, then applies the credit once.
Run it against a dedicated example file from the repository checkout:

```sh
cargo run -p raddle-sqlite --example sqlite_durable -- /path/to/example.sqlite
```

Repeat the command with the same file: the balance remains 25 and the second run
reports `processed=false`. The example's fixed message identity and routing
snapshot deliberately model redelivery; do not reuse them for different input.

To book one-off work, call `Scope::stage_scheduled` with each delivery's due
time. The booking commits with the application's writes. `Store::schedule`
lists, summarizes, cancels and reschedules bookings within one trusted tenant,
destination and delivery kind. Ordinary delayed jobs and retries stay outside
booking management. The existing worker claims due work; the initial claim
identifies the delivery as promoted from a booking.

- [Backend guarantees and qualification](https://github.com/DeandreT/raddle/blob/main/docs/adapters.md)
- [Staging, destination admission and lease boundaries](https://github.com/DeandreT/raddle/blob/main/docs/sqlite-custody.md)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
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
