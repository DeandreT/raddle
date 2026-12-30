# raddle-sqlite

Single-node durable messaging for raddle using SQLx and SQLite. Local work,
transactional fan-out, outbox publication, retries, scheduling, and audited replay
share application-owned transactions. The built-in store uses WAL and full
synchronization on a local filesystem.

Tagged event boundaries read across streams in one trusted tenant. An
append against a loaded boundary refuses newer matching events and rolls
back the surrounding scope on a conflict. Load directly on the worker
scope to include earlier, uncommitted writes in that transaction.

SQLite has one active writer. Keep handlers short and free of network effects;
use PostgreSQL when parallel writers or its saga-dispatch features are needed.

## Editing documents across transactions

Run `Store::migrate` before using `Documents::load_revisioned`. It returns
an optional `(value, revision, write_token)`. Edit the value and keep both
version fields together. In a later scope, call `update_revisioned` or pass
the tuple in `StorageAction::Update` or `Store` to `apply_revisioned`.
`Nothing` leaves both the document and its version unchanged.

Each existing document starts at revision one without re-encoding its bytes.
Ordinary `Documents::apply` writes also advance the version. Deleting and
recreating a key gives it a fresh token. A stale or deleted version returns
`Error::DocumentConflict` and makes the entire scope rollback-only. Reload
after commit before editing again. Independent files generate their own
tokens; a byte-for-byte copy carries its source's versions with it.

## Opt-in local grouping

Migrate the file and upgrade **all** claimers before enabling grouped
admission; old claimers do not exclude grouped rows. Bind a `LocalSender`
and its ordinary `Worker` to the same `grouping::Grouping`. For
transactional staging, use `Grouping::prepare` with
resolved dispatch metadata and pass it to `Scope::stage_grouped`. The caller
supplies the trusted tenant and the exemption decision. Drain pending legacy
jobs before enrolling a subscription. Enrollment and slot counts do not change
on reopen, replay or worker replacement.

An available slot is required before claiming an ordinary grouped job. The
lease fences that slot across subscriptions and connections in the same file.
Distinct slots can hold claims concurrently; SQLite still serializes handler
writes. An expired grouped job cannot start after a writer wait. An already
admitted handler still completes under the ordinary generation and lease rules.
Legacy dead letters at an enrolled subscription remain visible but cannot
replay into the new grouping domain.

## Replayable response claims

`Store::enable_response_claims` explicitly provisions response claims in the
configured file. Opening or migrating the message store does not enable them.
Use an application-authorized key and a fresh attempt UUID. One concurrent
claim wins; only that attempt can answer or release an unanswered claim.
Answers are immutable and survive reopening the file. `delete_expired` removes
one bounded batch per call, preserving live claims.

These operations commit independently of handler and inbox transactions.

## Lightweight saga state

Apply `Store::migrate`, implement `SagaState` with a stable kind, and register
the typed handler with `Worker::handle`. `Scope::load_saga` and
`Scope::insert_saga` use the inbox claim's tenant and an explicit string ID.
Inserts start at revision one and refuse to overwrite an existing identity.
`Scope::save_saga` checks the loaded revision and rejects a snapshot from
another tenant. Saga writes, outgoing messages staged on the scope, and inbox
completion share the transaction. Discard snapshots from rolled-back scopes.

`Saga::last_modified` reports SQLite's UTC clock at insert or save, including
registered transitions. The timestamp is separate from the JSON state. Rows
created before the clock migration return `None` until their next save.
Writes in one millisecond can share a timestamp. Use the revision and
instance token for concurrency checks; the host clock can move backwards.

`Store::load_saga` reads committed state for an application-authorized tenant.
Use `Worker::handle_saga_start` for create-only commands with an explicit
identity selector, `handle_existing_saga` for existing state, or
`handle_saga_start_or_handle` to initialize a valid identity if absent.
The transition selectors fall back to the incoming `saga-id` only when
they return `None`. The inbox supplies the tenant; message headers cannot
select it. Missing identities reject without running the transition.

By default `Saga::mark_completed` removes the loaded instance on successful settlement.
The removal, inbox completion and outgoing work share the writer transaction.
Recreation uses a fresh instance token; an old snapshot cannot update it even
if its revision matches. Outgoing work in the handler inherits `saga-id` unless
it specifies a nonempty value, and must remain in the inbox tenant.

Set `SagaState::RETAIN_COMPLETED` to `true` to save the final state and advance
the revision on completion. SQLite stamps `last_modified` and `completed_at`
together. `load_saga` reads open rows. Use `load_saga_including_completed`
or opt into completed rows in `list_sagas` for an authorized tenant and kind.
Use `is_completed` even when the completion time is unknown.

A retained key rejects registered business messages, duplicate starts and
start-or-handle transitions before the callback, including registrations using
the default policy. Register timers with `handle_saga_timeout` to acknowledge
them silently for a closed lifetime. An ordinary missing saga still rejects
existing-only messages. A valid missing key can still start a new saga.

`prune_completed_sagas` removes one bounded page of dated completions strictly
before the cutoff. It keeps one small sequence record per retired tenant,
kind and ID. That record fences local jobs admitted through retirement,
including scheduled deliveries, abandoned claims and operator replays, even
after key reuse. New admissions can use the key immediately. If an external
producer, broker or another queue can first deliver old work after pruning,
use a distinct ID per lifetime or drain those sources before retiring the key.
Physical delete-on-finish does not install this fence.

## Transactional event streams

Apply `Store::migrate`, then use `events::EventStream` with a tenant, UUID, stable
aggregate contract, and epoch. In a registered `Worker::handle` handler, use
the tenant from `Scope::tenant()` and call `Scope::append_messages` with
`ExpectedRevision::NoStream` to start a stream or `ExpectedRevision::Exact(n)`
when the stream head must still be `n`. The first event is revision 1, and
each event advances the revision by one. Use `Scope::append_events` with
canonical envelopes to preserve caller-supplied event UUIDs and wire versions.
Envelopes must fit the default wire limits. Event identities are unique within
a tenant; reusing an event UUID is a conflict.

Successful appends, `Scope::stage` outgoing work, and inbox completion commit
on the worker's one SQLite connection. The returned revision is provisional
until commit. A stale revision or other failed or cancelled append makes the
scope rollback-only, even if the handler catches the error. This commits outbox
custody; it does not publish to a broker from inside the transaction.

`Scope::rehydrate` folds a typed aggregate up to an explicit event limit.
`Scope::decide` applies a pure decision and appends its returned events at the
observed revision in the same transaction as handler writes and outgoing
messages. Register upcasters for older event versions.

After commit, `Store::load_events` returns the stream head and a bounded ordered
page after an exclusive revision. The read uses an application-authorized
tenant and does not upcast the original envelopes.

The [durable example](https://github.com/DeandreT/raddle/blob/main/crates/sqlite/examples/sqlite_durable.rs)
commits a credit, closes and reopens the database, then applies the credit once.
Run it against a dedicated example file from the repository checkout:

```sh
cargo run -p raddle-sqlite --example sqlite_durable -- /path/to/example.sqlite
```

Repeat the command with the same file: the balance remains 25 and the second run
reports `processed=false`. The example's fixed message identity and routing
snapshot deliberately model redelivery; do not reuse them for different input.

`external_tables::Listener` transfers rows from a configured application table
in the same SQLite file. Register a default message type or exact per-row aliases,
then call `poll_once`; inbox staging and source deletion commit together. A
malformed or unregistered row stays in the source and can be passed using the
page cursor. Handler failures after transfer use ordinary inbox replay.

To book one-off work, call `Scope::stage_scheduled` with each delivery's due
time. The booking commits with the application's writes. `Store::schedule`
lists, summarizes, cancels and reschedules bookings within one trusted tenant,
destination and delivery kind. Ordinary delayed jobs and retries stay outside
booking management. The existing worker claims due work; the initial claim
identifies the delivery as promoted from a booking.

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

For independent reservations, call `Store::enable_logical_claim_recovery`
after enabling the selected logical table. This explicit upgrade adds a
nullable envelope UUID to that table only. Opening the file and applying
messaging migrations leave logical tables unchanged. Existing claims and
reservations made before the upgrade remain ownerless.

`reserve_logical_claim` uses the exact file-wide key. Only the same envelope
can extend an owned reservation. `logical_claim_exists` leaves expiry intact.
`release_logical_claim` requires the matching UUID; `None` explicitly removes
an ownerless claim, including one protecting a completed effect. Keep physical
delivery exclusive even when renewing a reservation.

Until reaped or explicitly released, even an expired reservation blocks
other envelopes. The original envelope can still recover it after restart
or replay. Its file-wide handler commits the effect, clears the owner and
keeps the later of the existing expiry and a fresh window. The completed
key then blocks even the original. Rollback restores the reservation.
Physical job leases and generations still fence execution independently.
Chain-scoped handlers claim only their suffixed keys.

- [Backend guarantees and qualification](https://github.com/DeandreT/raddle/blob/main/docs/adapters.md)
- [Staging, destination admission and lease boundaries](https://github.com/DeandreT/raddle/blob/main/docs/sqlite-custody.md)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

## Transactional documents

`Documents` loads typed documents by tenant and collection within an existing
SQLite scope. Apply `raddle::storage::StorageAction` decisions to commit document
changes with business writes, outgoing messages, and inbox completion. A worker
scope enforces its custody tenant. `StorageAction::Store` updates an existing
document; use `Upsert` to allow insertion.

`Worker::handle_document` opts a typed subscription into one lookup per
attempt. Supply `DocumentLoad::Required` or `DocumentLoad::Optional` with the
collection and a separate message-to-ID selector. The worker uses its own
SQLite file and the inbox tenant. Required absence completes the delivery
without callbacks; optional absence passes `None`. SQLite uses an explicit
synchronous `before` callback instead of discovering handler attributes.
`ControlFlow::Break(())` stops processing successfully. On continuation the
async handler receives the same value and the borrowed transaction. Persist
changes explicitly with `Documents::apply`; the worker rolls back on failure.

## Durable model callouts

Enable the `model-callouts` feature to queue one-shot model calls. Build a
`callouts::ModelCallout::ask::<Answer>(prompt)` for a structured answer
(`WireMessage + schemars::JsonSchema`), or `ModelCallout::ask_text(prompt)` for
a `ModelTextResult`. `with_context(&snapshot)` serializes context immediately.
Encode the callout as an ordinary `Envelope` and stage it with
`Scope::stage` and `ModelCallout::delivery(now)`. The delivery uses the durable
local `llm-callouts` queue. A producer can stage the callout in the same commit
as its own application changes.

At worker startup, use `CalloutHandler::new(provider, defaults)`, configure
`route::<Answer>("answer-subscription")` and/or `route_text("text-subscription")`,
then `register(&mut worker)`. Registration associates the exact answer contract
and version with a schema and a local destination. Results go to
ordinary registered handlers on those destinations. There is no reply waiter.

The callout body retains the prompt, JSON context, tag, per-call options, and
expected answer contract/version. Provider, default model/instructions, schema,
and answer destinations come from worker configuration at execution. A model ID
override stays on the same provider. The result uses the callout's trusted job
tenant and correlation (or the callout ID if absent), with the callout ID as its
cause. Text results also include the original callout body.

`with_prompt_limit` bounds the composed user prompt, including serialized
context, in UTF-16 code units. Oversized prompts fail before calling the model.
`with_provider_timeout` bounds the call itself (two minutes by default); the
worker deadline still bounds the entire delivery.

Share a `TokenBudget` across handlers to count provider-reported usage in a
process-local window. Reported tokens count even if the answer cannot be
bound. Missing usage is excluded; requests already in flight do not reserve
tokens.

With `model-callout-metrics`, `with_usage_metrics` records reported input,
output and total token counters on an application-owned OpenTelemetry meter.
Use metric-safe callout tags. Counters label the actual response model and
omit prompt and answer contents. An absent count is not inferred.

The worker commits the result delivery and completes the callout together.
`with_provider_retry_cooldown` sets a fixed delay for errors returned by the
provider. Delivery attempt and expiry limits still apply. Without a cooldown,
provider errors use the existing SQLite backoff; provider timeouts, worker
timeouts and storage errors always use that backoff. An unregistered response
type or malformed structured answer dead-letters without a result. A provider request is an
external effect: if execution times out or fails before commit, a retry can
call the provider again. The
producer's transaction has already committed, but the worker holds SQLite's
single writer while it awaits the provider. Configure a bounded worker timeout
and use a provider that yields cooperatively and does not re-enter that store.
`callouts::testing::ScriptedProvider` supplies FIFO answers or failures for
tests without replacing the worker or store.

For concurrent model I/O, configure a separate
`CalloutHandler::hosted(store, concurrency, idle)` and drive
`CalloutReceiver::run(context.cancelled())` as a host service. Register result
handlers on ordinary workers. Each hosted lane claims one request, releases
the SQLite writer during the provider call, and reacquires a fenced execution
transaction to write the answer and settle that claim together. Other durable
work can proceed during provider I/O. Work beyond the receiver's concurrency
limit remains on the durable queue. Use only one receiver for a process-wide
limit; multiple receivers and the ordinary callout registration have independent
admission. Shutdown can leave claims awaiting lease recovery. A new owner may
invoke the provider again, but a stale completion cannot commit an answer.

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

## Completed delivery retention

`Store::prune_completed_older_than` subtracts a positive whole-millisecond
duration from SQLite's UTC clock in the delete statement. It measures from
the stored completion timestamp and keeps records exactly at the cutoff.
Use `prune_completed` for an absolute administrative instant. Both preserve
the tenant, page limit and replay audit checks. SQLite uses the host clock;
this does not compensate for an incorrect host clock or stored timestamp.

MIT licensed. Source versions are not evidence of a registry release.
