# raddle-sqlite

Single-node durable messaging for raddle using SQLx and SQLite. Local work,
transactional fan-out, outbox publication, retries, scheduling, and audited replay
share application-owned transactions. The built-in store uses WAL and full
synchronization on a local filesystem.

SQLite has one active writer. Keep handlers short and free of network effects;
use PostgreSQL when parallel writers or its saga-dispatch features are needed.

## Lightweight saga state

Apply `Store::migrate`, implement `SagaState` with a stable kind, and use the
existing `Worker::handle` API. A handler's `Scope::load_saga` and
`Scope::insert_saga` use the inbox claim's tenant and an explicit string ID:
loads return `None` for a missing row; inserts start at revision one and refuse
to overwrite an existing identity. `Scope::save_saga` requires the revision
that was loaded and refuses snapshots for another tenant. Saga writes,
outgoing messages staged on the same scope, and inbox completion share the
transaction. Discard snapshots from a failed or rolled-back scope.

`Store::load_saga` reads committed state for an application-authorized tenant.
This is single-file, row-scoped tenancy. The slice follows Wolverine 6.62.0's
[SQLite JSON and versioned update](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Wolverine.Sqlite/Internals/DatabaseSagaSchema.cs)
and [saga/outbox enlistment](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Wolverine.RDBMS/MessageDatabase.cs#L647-L659).
This API covers load, insert, and revision-checked update. It does not infer
saga IDs, run saga lifecycle conventions, or select tenant database files.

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

MIT licensed. Source versions are not evidence of a registry release.
