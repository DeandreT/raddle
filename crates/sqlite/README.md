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

- [Backend guarantees and qualification](https://github.com/DeandreT/raddle/blob/main/docs/adapters.md)
- [Staging, destination admission and lease boundaries](https://github.com/DeandreT/raddle/blob/main/docs/sqlite-custody.md)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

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

MIT licensed. Source versions are not evidence of a registry release.
