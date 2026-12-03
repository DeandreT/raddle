# raddle-postgres

SQLx PostgreSQL persistence for raddle: transactional inbox/outbox, independently
retried subscribers, scheduling, fenced claims, audited replay, versioned sagas,
and durable request/reply. Application writes and messaging effects share the
same actual SQLx transaction.

Workers and migrations are explicit. Confirmed remote publication remains
at-least-once: a crash after broker acceptance can cause republishing, so consumers
must be idempotent. PostgreSQL 14 or later is the supported database baseline.

The [durable example](https://github.com/DeandreT/raddle/blob/main/crates/postgres/examples/postgres_durable.rs)
stages a purchase, commits its business row and completed saga together, and
processes a durable receipt. Repeating it retains the original effects. It
requires an **isolated example database**, since workers claim from that database
and the example creates its own application table.

Set `DATABASE_URL` securely and `RADDLE_EXAMPLE_CONFIRM=isolated`, then run from
the repository checkout:

```sh
cargo run -p raddle-postgres --example postgres_durable
```

### Logical deduplication for local handlers

Provision the claim table with `Store::enable_logical_deduplication` before
starting workers, then register a local handler with `Worker::handle_deduplicated`
and a retention window. The worker reads the envelope's `deduplication-id`
header. A missing, blank or NUL-containing ID rejects the job. Ordinary
`Worker::handle` registrations, physical inbox UUIDs and producer idempotency
are unchanged.

This registration uses the single-chain `CompareByHash` behavior from Wolverine
V6.62.0: SHA-256 of the exact UTF-8 ID with the readable key stored alongside it.
Case and accents matter. Keys share one namespace across tenants and
destinations using the same store schema. Applications that need isolation must
include the trusted tenant or chain namespace in the ID itself.

The claim, inbox completion and writes through the handler's `Scope` commit in
one PostgreSQL transaction. A duplicate completes its physical job without
running the handler. Rejection or rollback leaves the logical key available
to a later delivery. External effects are outside this guarantee. Expired
claims remain effective until the application calls
`Store::delete_expired_logical_claims` to remove them.

- [Transactions, workers, retention, and qualification](https://github.com/DeandreT/raddle/blob/main/docs/postgres.md)
- [Saga and conversation contracts](https://github.com/DeandreT/raddle/blob/main/docs/orchestration.md)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
