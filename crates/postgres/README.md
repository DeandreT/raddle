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

- [Transactions, workers, retention, and qualification](https://github.com/DeandreT/raddle/blob/main/docs/postgres.md)
- [Saga and conversation contracts](https://github.com/DeandreT/raddle/blob/main/docs/orchestration.md)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

## Native queue transport

`native_queue::Queue` addresses a queue by **database, transport schema and
queue name**. Applications can share a transport schema without sharing their
application tables: configure each application's pool with its own envelope
schema in `search_path`. Use `Queue::provision` on an administrative connection.
The queue tables are separate from the ordinary job, inbox and outbox tables.

- `send` and `schedule` write the transport directly. `publisher` plugs into
  `OutboxWorker`; publication can repeat after an uncertain commit.
- `poll_into` promotes due transport rows and transfers a bounded batch into
  the receiving application's inbox in one transaction. The receiver selects
  its source, tenant and handler alias. It must use the queue's database.
- `poll_buffered` removes the batch before handing it to the caller, with no
  durable inbox. `purge` removes only the named queue's transport rows.

Use `deterministic().provision(...)` to add sequence tie-breakers in place. Old
ties cannot be reconstructed, but valid backlog survives with distinct values.
Choose the same ordering setting on all consumers of a queue. Ordering is for
the rows visible and available to one poll, not global transaction commit or
concurrent handler order.

Poll on a bounded interval whether notifications are enabled or not.
`notify_on_ready` sends a hint on commit for sends and due promotions.
`listen` adds one long-lived backend session per active `Wakeup`, separate from
the work pool. It requires a direct connection or a session-mode pooler.
Transaction/statement pooling and multiplexing are unsupported; declare that
mode with `NotificationSession::Multiplexed` to reject it at configuration.
SQLx itself does not use Npgsql multiplexing. Poll immediately on a hint, on
every timeout, and after a listener error. Repeated calls to `Wakeup::wait`
reconnect and resubscribe after a lost session. A sender without notifications
still delivers on the next regular poll, as does scheduling while no listener
is connected.

### Optional partitioned inbox

Open `partitioned_inbox::Inbox` in the receiving application's schema to use
separate incoming, scheduled and handled partitions. Configure `IdOnly` or
`IdAndDestination` consistently; the schema refuses a different mode after
provisioning. `Queue::poll_into_partitioned` admits transport messages to this
inbox. Poll due retries with `Inbox::promote` and process a destination with
`Inbox::handle_once`. Existing ordinary inbox jobs remain on the original
worker when switching modes.

Uniqueness is enforced within each status. A redelivery can coexist with a
parked retry; the incoming copy can supersede it without inheriting its
attempts. Retained handled rows suppress ordinary admission and due promotion.
An admission concurrent with a handled transition can miss that row and
execute again; its completion removes the duplicate without replacing the
retained handled copy. Use independent idempotency claims where execution
must be fenced across this gap.

MIT licensed. Source versions are not evidence of a registry release.
