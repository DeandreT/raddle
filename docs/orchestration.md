# Sagas and request/reply

## PostgreSQL sagas

Implement `SagaState` with a stable lowercase name and positive schema version.
Use a SQLx `Scope` to load/create the state under a tenant and business
correlation key. Loading locks the row, so competing transitions see committed
state rather than losing updates. `save_saga` additionally verifies its revision.
Keep transitions short; do not call external services while holding their locks.

State, emitted messages, timeout jobs, and inbox completion share the same
transaction. Dropping the scope rolls all of them back. `finish` marks the saga
for completion on save. Later messages cannot modify or restart the tombstone.

`Saga::last_modified` reports PostgreSQL time at insertion or the latest
business save. Each save advances the revision, including a timeout save
followed by the worker's final save in the same transaction. Use the revision
for concurrency: two saves can share a clock tick. `Saga::completed_at` records
the same instant as the finishing save. Neither timestamp comes from the
application's JSON, an inbox job or the time passed to `Scope::commit`.
Discard staged snapshots after rollback.

An upgrade leaves historical timestamps unknown. An older open saga gets a
modification time on its next save. Use `is_completed` to distinguish an open
saga from a historical completion with no known date. State schema migrations
preserve both timestamps. Tombstones remain retained by default.

### Explicit PostgreSQL retention

`Worker::prune_completed_sagas::<S>(tenant, before, limit)` removes one batch
of 1–1000 eligible rows for a saga type registered on that worker. Authorize the
tenant independently. The persisted type name and schema version must match
`S`. Only known completion times strictly before the cutoff qualify. Locked
rows are skipped, so a short batch can leave work for a later call. No
background task invokes this operation.

Upgrade every writer and timer consumer before pruning. Older binaries cannot
check incarnation tokens. Ordinary business messages contain no incarnation;
an old start or update can still target a reused business key. Keep tombstones
where that would be unsafe, or route those messages with a distinct business
identity for each lifetime.

Pruning retains the tenant, type, correlation and highest allocated timeout
number in `raddle_saga_retired_keys`. Preserve these records with the saga and
job tables. This is state cleanup, not erasure of identifiers. New rows receive
a fresh incarnation even if their revision starts at zero again. For a reused
key, load the old schema's current snapshot and pass it to
`Scope::migrate_current_saga::<NewState>`; version-only `migrate_saga` refuses
reused keys. A stale snapshot cannot save or migrate its replacement.

Under Repeatable Read or Serializable, a transaction may predate a retirement
even when it sees no live saga. If creation reports PostgreSQL `40001`, retry
the entire application transaction with a fresh snapshot so the next timer
uses the committed generation range.

The v1 timeout generation continues above the retired numbers even when the
local count restarts. Workers lock the matching open row before dispatching
the reserved timer contract. Missing or superseded timers settle without
invoking a handler or saving a replacement row. Only route these timers to
their original trusted tenant, saga type and correlation.

`schedule_saga_timeout` persists a new generation and due time. A timeout handler
loads the state and checks `accepts_timeout` with the current time before acting.
Superseded, cancelled, early, or completed-state timeouts are no-ops. Route this
reserved timeout contract only from trusted internal custody. Generation checks
are not a replacement for ingress authentication.

State schema mismatches fail closed. `migrate_saga` accepts the exact old version
and an explicit transformation into the new state type. It locks and upgrades
the record in a transaction; it does not replay application code or run business
transitions. Migration code is trusted application code and must preserve its
business invariants.

## Redis sagas

[`SagaStore`](../crates/redis/README.md#typed-saga-persistence) explicitly maps
a saga type to application-defined Redis identities. It saves and deletes state
using revision checks. These operations commit independently of message delivery
and do not participate in the PostgreSQL transaction described above.

## Durable conversations

`Scope::request` takes `RequestOptions` with configured destination/reply aliases,
an expected authenticated responder, reply contract, and absolute deadline. It
stores the pending conversation and outgoing request atomically. Register the
remote handler normally; its database effects and `Scope::reply` can commit
together. `reply` accepts only the explicitly supplied reply endpoint allowlist.
Never construct that allowlist from inbound message headers.

Adding correlation with `Envelope::correlated` returns `Result` because the
complete encoded envelope, including correlation metadata, must fit its byte
limit. Propagate that error just as for `with_header`; transactional reply
creation marks the scope rollback-only if the completed envelope cannot fit.

The reply listener passes its authenticated source to `accept_reply`. The first
matching reply before the deadline wins. Unknown, late, duplicate, or already
terminal replies do not overwrite state. A reply from the wrong responder or
contract is rejected. Querying a conversation reconciles deadline expiry and
returns its durable result, so a caller can reconnect after a process restart.
The lookup locks the row it actually observes and reconciles that row's deadline
before returning. It cannot return an expired pending result merely because a
concurrent insertion became visible between statements. An insertion not yet
visible to the lookup may still yield no conversation; callers can query again
after its transaction commits.

`cancel_request` commits local cancellation and a best-effort cancellation
command atomically. Applications that support remote cancellation must handle
`raddle.cancel` cooperatively. Cancellation does not undo a committed remote
operation, and timeout means no reply was observed, not proof of remote failure.

## Ephemeral callers

`raddle::conversation::ReplyHub` provides bounded in-memory waiters when caller
recovery is not needed. Register before publishing, then deliver replies with an
independently authenticated source. Waiters have explicit timeouts; dropping a
waiter releases its slot. The hub does not spawn tasks or retry messages.
Request IDs must not be reused while late replies may still exist. For
restart-safe correlation and results, use the persisted conversation API.
