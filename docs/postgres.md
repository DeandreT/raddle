# PostgreSQL durable execution

The application supplies a SQLx `PgPool` to `raddle_postgres::Store`. Explicitly
call `migrate` during a controlled migration step. The checksummed schema is not
changed implicitly by worker startup. PostgreSQL 14 or later is the supported
baseline; qualification must include the deployed version.

## Transaction ownership

`Store::begin` opens a transaction. `Scope::enroll` instead takes ownership of an
application's existing SQLx transaction. All repository queries use
`scope.connection()`. `stage` inserts resolved local/remote deliveries into the
same transaction. `commit` commits everything; dropping or rolling back the
scope commits nothing. A staging failure makes the scope rollback-only.
Once staging starts, dropping its borrowed future also makes the scope rollback-only.
SQLx may still drain an already queued statement when its connection is reused; that does
not restore permission to commit partially staged keys, jobs or skipped admission
checks. Start a fresh transaction when retrying interrupted staging.

Application-owned Read Committed, Repeatable Read, and Serializable transactions
are supported. Admission writes the tenant's quota row before counting pending
jobs, so an older fixed snapshot cannot admit work using a stale count. Under
Repeatable Read or Serializable, a concurrent admission can therefore return
PostgreSQL serialization failure (`40001`) through `Error::Database`. Roll back
and retry the entire application transaction, including its business reads and
writes; retrying only staging inside the same transaction is not safe.

Do not issue manual transaction-control SQL through the borrowed connection.
Propagate application failures or call `mark_rollback_only`; swallowing an error
does not make its surrounding operation successful. PostgreSQL transactions do
not make external network side effects atomic.

Custody calls use a trusted source namespace and tenant, separate from the wire
envelope. These values must come from authentication/configuration, never
untrusted message headers. Reuse the same envelope and resolved delivery data
on duplicate custody; changing immutable content under an existing identity is
an error. Independent subscribers receive independent job records.

## Worker behavior

`Worker::handle` registers a contract and subscription with a borrowed SQLx
scope. Its closure returns `Box::pin(async move { ... })`; boxing is limited to
the heterogeneous registry boundary. The handler reports `Retry` or `Reject`;
formatted domain errors are never persisted. A successful result commits the
business transaction and inbox completion together.

If a handler returns success after failed or cancelled staging poisoned its
scope, `Scope::commit` rolls back and returns `RollbackOnly`. The worker records
a bounded retry for that delivery and continues polling unrelated work. Raw
`Scope::commit` still reports the error; a rollback or failure-settlement database
error still propagates. Managed policy endpoints instead pass the confirmed abort
as `Failure::Database(Error::RollbackOnly)` to their configured policies, including
discard or dead-letter rules. They do not treat it as an uncertain commit or
override replay authorization. A staging-time `RollbackOnly` alone is not proof
of rollback: strict execution must finish rollback before applying those policies.

A worker claims and expires work only for destinations registered through
`handle`, `handle_deduplicated`, `handle_deduplicated_in_scope`, or `handle_saga`.
An empty registry does not consume unrelated queues.
Multiple workers sharing one destination must register its complete contract set;
an unknown contract within an owned queue is still quarantined. Destination
filtering happens in the claim transaction, before taking a lease or incrementing
attempts, so legacy workers and managed durable endpoints can share one store.

Claims are bounded to 256 rows and use `SKIP LOCKED`. Expired claims get a new
generation. Before business writes, execution locks and validates the original
claim. That database lock fences recovery even when the lease time passes.
An execution waiting for a pool connection holds no row lock and can lose its
lease to recovery. `Worker` and `OutboxWorker` treat a per-claim `StaleClaim` as
local ownership loss: they join healthy siblings and return normally so polling
can continue, without completing, failing, or changing the successor's claim.
Other errors, including database failures, still propagate after the current
batch joins. Batch return counts are observed claims, not successful business
executions or publications.
Workers apply a database statement timeout as well as a Rust future timeout.
Execution timeouts range from one millisecond through one hour; positive
sub-millisecond timeouts are rejected rather than disabling PostgreSQL's deadline
by truncating them to zero milliseconds.
Leases range from one millisecond through two hours. Claim and retry timestamps
outside the representable clock range return a typed error before changing
durable state; a terminal rejection does not require a future retry timestamp.

Retries use bounded exponential backoff with deterministic per-message jitter.
Abandoned attempts count toward exhaustion. Expired/exhausted work becomes dead
and can be inspected without retrieving its payload. Replay requires a tenant,
actor, and reason and retains an audit record; already expired work is not replayed.
Candidate selection independently excludes exhausted work, even if a locked row
was skipped by the preceding dead-letter sweep and unlocks before selection.

An authorized operator can use `Store::edit_and_replay_dead_letter` to correct
the JSON body of one readable, ungrouped local dead letter, including a recovered
broker original. The body, requeue, and replay audit commit together. The job
keeps its tenant, destination, and wire metadata. Worker dispatch sees the
corrected body; duplicate admission still compares against the original message.
The ordinary handler validates the corrected body on dispatch.

An optional partition key serializes unfinished visible work for that tenant,
destination, and delivery kind. It does not establish a global ordering between
uncommitted producers. Dead-lettering releases the key; replaying an older dead
item later is an intentional operator action, not strict historical FIFO.

For a durable queue in the same PostgreSQL store, stage a delivery with
`DeliveryKind::SameStoreQueue` and name the local worker's subscription as its
destination. This is trusted route configuration, persisted as a separate
outgoing kind when `Scope::commit` succeeds. Older outbox workers leave that
kind pending for an upgraded worker. The ordinary `OutboxWorker` reuses the store
that claimed the row, admitting the original envelope to that subscription and
completing the outgoing job in one transaction. The original outgoing row
remains as a deduplication record. The transfer creates a ready inbox job; the
receiving worker runs separately and commits the handler's effects. A failed transfer keeps
the outgoing job retryable within its attempt budget. A conflicting local
identity dead-letters the outgoing job instead of substituting different work.

`DeliveryKind::Remote` uses the configured transport, even if its alias
matches a local subscription. No envelope header, server name, or other store
selects the same-store path. `OutboxWorker` publishes remote work outside database
transactions and marks completion only after broker acceptance. A crash after
acceptance but before completion causes republishing with the same message
identity. Consumers must be idempotent.
Lease loss after publication has the same redelivery possibility; an accepted
publication is not proof that this owner completed the outbox record.
After its batch futures finish, `outbox.into_transport()` returns the owned
publisher so the application can close it explicitly before closing its broker
connection. Consuming the worker does not abandon a hidden background task.

For an externally triggered, single-store outbox drain, call
`OutboxWorker::run_recovery_pass(batch_size, max_duration)` with a pool of at
least two connections. It uses the ordinary outbox claim and retry rules.
`report.has_more_work()` is true if the pass observes eligible work left,
hits its batch-start deadline, or skips a store another pass is working on.
A skipped pass never claims any rows. A locked job can leave work remaining
even if no claims were made. Backed-off retries beyond the pass's initial
cutoff wait for a later pass. Cap repeated passes, and use this entry point
instead of a background outbox worker for the same store.

Each tenant defaults to a finite 100,000 pending jobs; `set_capacity` changes that
budget. Admission serializes quota checks within each tenant's transaction.
Duplicate custody remains acceptable even when the budget is full. A completing
inbox record releases its slot atomically with its successors.

Completed records remain as deduplication tombstones. `prune_completed` removes
a bounded tenant-scoped page older than an explicitly supplied cutoff, excluding
records with retained replay audit. Deleting tombstones also ends their
duplicate-detection window; select retention according to broker retry horizons.

For elapsed retention, call `Store::prune_completed_older_than` or
`Store::prune_idempotency_older_than` with a tenant, positive whole-microsecond
`Duration` and page limit. PostgreSQL subtracts the interval from
`statement_timestamp()` in the delete statement. Equality survives. These
methods measure age from the stored completion or creation time; they cannot
correct a timestamp written with a skewed clock. `PassRetention` and the
absolute pruning methods still use the supplied administrative instants.

`Store::recover_stale_inbox` checks ordinary leases against PostgreSQL time;
an expired lease is eligible at equality. `Cluster::prune_node_events_older_than`
applies a strict database age in addition to the namespace's retained event
count. A zero count disables cleanup. `prune_old_node_events` remains count-only.

## Logical deduplication

`Store::enable_logical_deduplication` provisions the selected claim table in the
store schema. Call it once during controlled setup, before starting workers.
`Store::new` selects hash comparison; use
`Store::with_logical_deduplication_mode(LogicalDeduplicationMode::CompareByString)`
to select string comparison. Store creation and normal migrations provision
neither table. A handler opts in separately with `Worker::handle_deduplicated`
and a positive retention window. Ordinary `Worker::handle` registrations,
physical inbox UUIDs and producer idempotency are unchanged.

The key comes from the envelope's `deduplication-id` header. A missing, blank
or NUL-containing ID rejects the job; string mode also rejects IDs longer than
250 characters. Hash mode compares SHA-256 of the exact UTF-8 key and retains
the readable ID. String mode compares a `varchar(250)` under PostgreSQL's
default column collation, as in [Wolverine V6.62.0][pg-string]. Case and accent
variants are distinct with PostgreSQL's ordinary deterministic default collation.

The default namespace is shared across tenants and destinations in the same
store schema. To let independently registered chains process the same ID, use
`Worker::handle_deduplicated_in_scope` with
`LogicalDeduplicationScope::HandlerChain`. Like [Wolverine's separated
handlers][pg-separated], each chain claims independently. Raddle uses an explicit,
stable `(subscription, contract)` identity and does not scope single-chain
registrations automatically. Chain scope is shared by all replicas of that
registration and still spans tenants. Include a trusted tenant identifier in the
logical ID if tenant isolation is needed. Changing scope leaves existing claims
in their original namespace.

The claim, handler writes through `Scope` and inbox completion commit in one
PostgreSQL transaction. A retained claim completes the physical job without
calling the handler. Rejection or rollback leaves a newly claimed key available
to a later delivery. External effects are outside this transaction.

Expiry alone does not free a key. `Store::delete_expired_logical_claims` explicitly
removes a bounded page for the selected mode, skipping locked rows. Coordinate a
mode change across all workers using the schema: stop them, provision the newly
selected table, and restart with that mode. The old table and its claims are
untouched. The new mode does not consult them, so a previously processed ID can
run again. Returning to the old mode consults its retained claims, including
expired rows that have not been cleaned up.

[pg-string]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Wolverine.Postgresql/Schema/DeduplicationTable.cs#L20-L28
[pg-separated]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/PostgresqlTests/deduplication_with_separated_handlers.cs#L24-L35

## Solo exclusive inbox

For a durable endpoint fed through PostgreSQL custody, register its typed
handlers on a `Worker`, then bind it to a configured tenant and destination
with `into_exclusive_inbox`. Stage incoming work using
`DeliveryKind::ExclusiveInbox` with the same tenant and destination. Ordinary
local workers never select this delivery kind, even if they share the alias.

Call `ExclusiveInbox::run_once` to recover one due, unowned Ready row into the
same handler transaction used by ordinary inbox execution. Its PostgreSQL
endpoint lock spans claim and handler execution. `set_accepting(false)` latches
the instance between polls without claiming or changing any inbox rows.
Use a direct or session-affine PostgreSQL pool; transaction pooling cannot
carry the session lock from claim to handler.

An interrupted handler rolls back its transaction, but its committed claim
remains Active. An accepting listener can call `release_abandoned(limit)` to
return an expired page for its own binding to Ready. The endpoint lock protects
a running listener; row locks also protect ongoing execution. Release leaves
attempts and the claim generation intact. `run_once` then claims dormant work
with a new generation or applies the normal expiry and attempt limits.

This is the explicit, broker-free Solo route, with one store per listener.
It does not assign listeners to cluster nodes or pin them to a leader.

## Local qualification

The PostgreSQL tests are opt-in and allocate isolated test databases. Point
`DATABASE_URL` only at a disposable local server with database-create permission:

```sh
cargo test -p raddle-postgres -- --ignored
```

The suite exercises atomic business writes, duplicate conflicts, fencing,
lease loss, independent subscribers, delayed delivery, retries, replay,
fixed-snapshot admission, coordinated exhaustion/lookup races, and real
subprocess exits before commit and after a simulated durable broker acceptance.
It does not substitute the simulated sink for real transport qualification.
