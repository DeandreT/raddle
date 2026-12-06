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

## Logical deduplication for local handlers

Ordinary staging still uses the physical envelope UUID and resolved delivery.
To suppress repeated business work across distinct deliveries, explicitly call
`Store::enable_logical_deduplication` and register the handler with
`Worker::handle_deduplicated`. A retained `deduplication-id` completes the
duplicate job without invoking the handler. Missing or blank IDs are rejected
by that registration. A `Worker::handle` registration does not use logical IDs.

`LocalSender::deduplicate_by` derives the ID from a typed message. The first
nonempty rule wins; a nonempty argument to `send_with_deduplication_id`
overrides it. Each send still admits a fresh physical envelope.

Claims are **file-wide, across tenants**, by default. Use
`LogicalDeduplication::for_chain(window)` to namespace a claim by the stable
subscription and contract. This does not add tenant isolation. If tenants
share a file and must not collide, include a trusted tenant namespace in the
logical ID. The default comparison hashes exact UTF-8 with SHA-256;
`CompareByString` uses SQLite's binary collation. Case and accents are
significant in both modes. Configure all workers for the file consistently:
changing comparison mode selects a different claims table, and changing the
chain scope or name does not move existing claims.

The claim, inbox completion, and writes made through the handler's SQLite
transaction commit together. A failed handler rolls back the claim and its
transactional writes. External effects are outside that guarantee. Expiration
does not free a key by itself: the application must call
`Store::delete_expired_logical_claims` for the selected mode.

- [Backend guarantees and qualification](https://github.com/DeandreT/raddle/blob/main/docs/adapters.md)
- [Staging, destination admission and lease boundaries](https://github.com/DeandreT/raddle/blob/main/docs/sqlite-custody.md)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
An explicit `Store::enable_logical_claim_recovery` adds envelope ownership to
the selected claim table without invalidating older claims. Use the original
envelope ID to renew an owned reservation. The application still owns
exclusive handling of each physical delivery.
