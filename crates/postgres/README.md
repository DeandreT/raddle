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

## Cross-stream event decisions

Use `Scope::append_tagged_events` to record explicit application tags. For a
cross-stream decision, call `Scope::load_boundary` with the trusted tenant and
any matching tags, fold the returned events in order, and append the decision
through `LoadedBoundary::append`. If a matching event committed since the
read, the append fails and the scope rolls back. Stage any outgoing messages
in the same scope. A boundary must fit its configured event limit; an
oversized result is rejected before the decision can proceed.

- [Transactions, workers, retention, and qualification](https://github.com/DeandreT/raddle/blob/main/docs/postgres.md)
- [Saga and conversation contracts](https://github.com/DeandreT/raddle/blob/main/docs/orchestration.md)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
