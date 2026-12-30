# raddle-postgres

## One-off local bookings

`Scope::stage_scheduled` creates an explicit local booking in the application's
transaction. Regular delayed deliveries and retries are not bookings. Use the
authorized tenant with `Store::scheduled_messages` and
`summarize_scheduled_messages` to inspect pending bookings, or use the scoped
cancellation and rescheduling APIs to change them. Cancellation retains
terminal custody and records the actor and reason. Repeating the original
booking preserves its identity and any operator decision. An ordinary worker
claims a due booking and retains its original envelope through execution.

SQLx PostgreSQL persistence for raddle: transactional inbox/outbox, independently
retried subscribers, scheduling, fenced claims, audited replay, versioned sagas,
and durable request/reply. Application writes and messaging effects share the
same actual SQLx transaction.

Workers and migrations are explicit. Confirmed remote publication remains
at-least-once: a crash after broker acceptance can cause republishing, so consumers
must be idempotent. PostgreSQL 14 or later is the supported database baseline.

### Outgoing sender circuits

`OutboxWorker::with_sending_policies` applies matching sending rules before
the fallback circuit. A fixed schedule uses its configured delay. Unmatched
transient failures use `RetryPolicy` (doubling backoff with deterministic
job-ID jitter, capped at the configured maximum).

Each registered destination has its own gate within that worker. A paused
destination returns unsent claims to PostgreSQL without charging an attempt.
Other destinations can progress. When the pause expires, the next eligible
send acts as the probe. A counted failure starts another pause; success
resumes sending. Wolverine's sender watcher uses a separate connectivity
ping. Raddle persists job deadlines, while circuit state stays local to
the worker. Unpartitioned retries can change order; the original failed
message need not be the probe.

`DurabilityPass` is an explicit trigger for a store without ordinary pollers
running against the same jobs. Register inbox handlers and run a bounded pass
to recover outgoing and incoming work, including jobs that have become due.
Optional tenant retention and application extension stages share the same
transaction-scoped pass lock. A skipped lock, deadline, or stage error leaves
the result open to a later pass; none confirms that the store was drained.

For an application with multiple stores, `run_durability_stores` applies one
shared deadline to explicitly named registrations. A busy store does not
prevent later stores from running. Reports identify stores left unattempted.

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

### Terminal faults from ordinary workers

Use `Worker::handle_with_faults` to opt a typed handler into sending a
`HandlerFault` to a configured remote alias. The worker rolls back the handler
and commits the terminal dead-letter decision before trying to stage the
notification. A nonterminal retry or lost terminal claim stages nothing. If
staging fails, the original stays dead-lettered for operator inspection. Route
faults only to consumers authorized to see the decoded application message.
The notification carries the Rust error type, with no error text or stack trace.

`OutboxWorker::track_auto_faults` observes confirmed external sends for one tenant
and original envelope. A confirmation can be observed even if PostgreSQL
outbox completion loses its claim; recovery can publish the same bytes again.

### Opt-in dead-letter diagnostics

After migration, claim owners can call `Store::fail_with_diagnostic` with a
`DeadLetterDiagnostic`. Choose stable category and site names and, optionally,
an operator-approved message (up to 512 bytes, no controls). PostgreSQL retains
that text verbatim with the terminal failure. Never pass raw errors, credentials
or payloads. Scheduled retries retain no diagnostic.

`Store::summarize_dead_letters_with_diagnostics` combines the existing tenant,
archive and selection filters with `DiagnosticFilter`. Use
`diagnostic.fingerprint()` to match the category and site across changing
messages. `DiagnosticText::Exact` and `Contains` compare literal, case-sensitive
text on the latest failure; `%` and `_` are ordinary characters. Summary keys
use `fingerprint:` or, for failures without diagnostics, `code:`. The original
`failure_group` filter still takes a terminal code.

Follow `next_after` through empty pages and sum `matched` for a live scan.
Each page reads at most ten candidates. A replay or discard requires separate
authorization and a narrowed preview of the same failure episode. Summaries
and ordinary history never expose the diagnostic text.

### Logical deduplication for local handlers

Logical deduplication is opt-in for the store and for each registered handler.
Use hash or PostgreSQL string comparison, with a shared store namespace or an
explicit namespace per handler chain. The claim, handler's database writes and
inbox completion share one transaction. See
[configuration and retention](https://github.com/DeandreT/raddle/blob/main/docs/postgres.md#logical-deduplication)
for the namespace and mode-switch rules.

### Store selection by tenant and module

Use `tenancy::Registry` when independently configured stores serve different
tenants or application modules. Its master database holds logical assignments.
Resolve from the authenticated tenant and application module before enrolling a
transaction. New bindings become visible without restarting the caller. An
existing binding cannot be pointed at another store through this API.

### Cross-stream event decisions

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

All queue names and numbered shards in a transport schema share one ready and
scheduled table pair. By default, `provision` creates each missing table with
a `queue_order` identity and an ordered index. It leaves existing tables alone.
Pollers check each table independently, so repairing a missing table also works
beside a legacy table. Equal due times promote in identity order on an ordered
table; promoted rows receive fresh ready identities.

Use `legacy_ordering()` for timestamp-only creation and polling. It removes
nothing. Use `deterministic().provision(...)` to explicitly upgrade the whole
schema in place. Old ties cannot be reconstructed, but valid backlog survives
with distinct values. Choose the same setting on all consumers. Ordering is for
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

Use a trusted tenant and destination with legacy-dispatch envelopes. The
identity covers the tenant and message ID, plus the destination in
`IdAndDestination` mode. A different envelope for a pending or retained
identity rejects the entire poll, preserving transport custody. An identical
duplicate counts as drained. The handler shares the application transaction:
retry rolls back its writes, and a failed staging operation makes the whole
transaction rollback-only, leaving the incoming delivery pending.

Uniqueness is enforced within each status. A redelivery can coexist with a
parked retry; the incoming copy can supersede it without inheriting its
attempts. Retained handled rows suppress ordinary admission and due promotion.
An admission concurrent with a handled transition can miss that row and
execute again; its completion removes the duplicate without replacing the
retained handled copy. Use independent idempotency claims where execution
must be fenced across this gap.

### Assigned queue shards

`native_queue::QueueShards` declares numbered queue bindings (`orders1`,
`orders2`, …) over the native transport tables. Its send-only `publisher`
uses a configured grouping rule, the trusted tenant and Raddle's stable slot
selection. This send-only publisher always uses the physical queue. Use disjoint bindings for independently
configured topologies and drain before changing a shard count.

Register `QueueShard::agent_spec` with the usual PostgreSQL cluster and pass
the issued lease to `QueueShard::activate`. A caller may report readiness only
after acquiring the provider session. `AssignedShard::poll` atomically moves
transport rows into the assigned exclusive inbox and uses its ordinary
worker. An older unfinished job can hold back its slot's followers. These
bindings require direct or session-affine connections and enough pool
capacity for the dedicated slot and worker connections.

For a durable receiver, `topology.assigned_publisher(&receiver, group)` uses
the receiver's tenant, pool and live provider session. It checks the assignment
again inside the transaction before admitting a message directly to that
slot's exclusive inbox. The original ID, source and predecessor key match
ordinary queue intake. The handler still runs during `poll`.

Other slots, closed or stale assignments, and slots with ready or due transport
work use the physical queue. Earlier unfinished inbox jobs keep their place.
Concurrent producers have no total ordering guarantee. Publication confirms
custody; if a local commit fails or its outcome is unknown, the publisher
returns an error without sending a second copy. Reconcile by original ID
before retrying. This shortcut applies only to PostgreSQL durable inboxes.

Stop scheduling polls on shutdown, join the accepted poll, then await
`AssignedShard::close` before allowing the existing placement path to
transfer the assignment. This lifecycle can be driven directly by the
application without a Host adapter. Hard loss uses PostgreSQL transaction/session
release and ordinary expiry-based claim recovery. Keep handler effects in
the supplied transaction. Provider-owned transactions fence the exact
assignment and member incarnation through settlement, so a held handler does
not block another slot via the cluster namespace fence. Coordinated inboxes
and caller-owned cluster scopes still use the namespace fence. Application
data shared across slots can still contend. This is Raddle's native layout
and slot hash, independent of Wolverine's table format.

MIT licensed. Source versions are not evidence of a registry release.
`Store::enable_logical_claim_recovery` adds an optional envelope owner to the
selected logical claim table. Existing store-wide claims still block repeats.
Use `reserve_logical_claim` with the original trusted envelope ID to renew a
reservation after recovery. Handler-chain claims continue to use their
existing transaction and namespace.
