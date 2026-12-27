# PostgreSQL event streams

`raddle_postgres::events` stores immutable versioned wire `Envelope` values in
tenant-scoped streams. Run the normal explicit `Store::migrate` step first. A
stream has a non-nil UUID and an immutable aggregate contract and positive epoch.
Tenants come from trusted application context, never event headers. Aggregate
epochs are separate from event wire schema versions.

## Append and rehydrate

Create `EventStream::for_aggregate::<A>(tenant, id)` or validate an explicit
contract with `EventStream::new`. `Scope::append_events` accepts 1–256 envelopes
and either `ExpectedRevision::NoStream` or `ExpectedRevision::Exact(revision)`.
There is no unconditional append. Reusing an event UUID anywhere in the same
tenant conflicts even when its contents match: append is not a deduplication API.
For retries retain the original envelopes and reconcile stream revisions and
identities after an uncertain commit.

`append_messages` encodes typed `WireMessage` values and allocates new UUIDs. Use
`Envelope::with_identity` and `append_events` when the application needs stable
identities across retries. Append validation, serialization, concurrency, and
database failures make the entire scope rollback-only. Business queries use
`scope.connection()`; outbox delivery uses the existing `scope.stage` API. All
three effects commit together, including when `Scope::enroll` owns an existing
application SQLx transaction. No network side effect belongs in this transaction.
Cancelling a polled event operation also makes a borrowed scope rollback-only;
the caller cannot accidentally commit partially executed SQL after dropping that
future. Dropping an owned `Store::project_stream` future rolls back its scope.
Use PostgreSQL statement/lock timeouts alongside Rust deadlines: dropping a
future does not promise immediate cancellation of an in-flight server query.

`load_events` reads an exclusive stream revision in pages of 1–256. Each record
contains its exact stream revision, tenant position, and original envelope.
`Aggregate` defines a default initial state and a pure, fallible `apply` method.
Its `Event` is a versioned `WireMessage`; a tagged enum can express several event
variants under one stable contract. `rehydrate` folds a fixed observed stream head
in bounded pages and returns state with its exact revision. Register explicit
one-version upcasters in `Codecs`. An unknown contract, unsupported schema,
missing upcaster, failed application, or revision gap fails the load; none is
silently treated as a processed event.

## Ordering and transaction isolation

Stream revisions are contiguous and ordered within their tenant/stream. A
separate **transactional tenant counter row** serializes all appends for one
tenant until commit or rollback. Tenant positions are allocated by updating that
row inside the same transaction. A producer cannot commit a higher position
while an earlier position is uncommitted. Rolled-back allocations roll back too.
This avoids the lost-event gap of sequence/`BIGSERIAL` high-water cursors, whose
values can be allocated before another producer commits.

`tenant_events` offers bounded, commit-ordered pages for **one tenant**. There is
no global cross-tenant cursor or ordering promise. Hosts iterate their configured
tenants independently. A tenant position must never be used as another tenant's
cursor. Keep transactions short: a slow append intentionally holds back later
appends in that tenant. Applications that write several tenants in one transaction
must acquire their tenant locks in a consistent order. The counter tuple is
written, not merely locked, so concurrent writes against an old Repeatable Read
or Serializable snapshot fail with a database serialization error instead of
accepting stale stream state. Retry the whole business transaction with a fresh
snapshot, never just the append call.
Use a consistent lock order across event append, outbox admission, projection
checkpoints, and application rows too; a database deadlock requires a whole
transaction retry.

## Durable projections and failure isolation

`Store::project_stream(name, stream, limit, callback)` applies one bounded page
and commits it. `Scope::project_events` provides the same operation inside an
application-owned scope. Its callback receives the recorded event and the same
mutable SQLx scope; projection business writes, staged outgoing messages, and
checkpoint updates share one transaction. The checkpoint key is
**projection name + tenant + stream UUID**, not just an event sequence.
Concurrent projectors serialize on that checkpoint, preventing double
application of a committed page. A callback that returns success after explicitly
marking rollback-only still cannot commit its checkpoint.

A failed callback rolls back the entire current page and retains the previous
successful checkpoint. Retrying starts from that checkpoint. Events later in the
same stream cannot bypass a failed predecessor; no implicit poison-event skip
policy exists. The host calls other streams in **separate scopes**, records the
failed stream's error, and continues unrelated streams and tenants. Do not put
independent streams into one application transaction when failure isolation is
required. The host owns stream discovery, scheduling, retry policy, deadlines,
and shutdown; this API starts no background worker.

`Store::rebuild_stream_projection` can replace derived state through an existing
checkpoint in one transaction. Its reset and replay callbacks receive the SQL
connection for view writes rather than the messaging scope. Events beyond that
checkpoint remain pending for ordinary projection, and failed rebuilds leave
the current view intact. Use a new explicit projection name and separate view
state for a versioned rollout or a history beyond the bounded rebuild API.

## Registered event relay

Register a named relay for one trusted `EventStream`, one selected `WireMessage`
event type, and one configured remote outbox alias:

```rust,ignore
let relay = store.register_event_relay(
    "order-notices",
    stream,
    Codecs::default(),
    "orders-out",
    |event: OrderPlaced| Ok(OrderNotice { order_id: event.order_id }),
)?;
let progress = relay.run_once(128).await?;
```

`run_once` scans a bounded page in stream revision order. A nonmatching event
is not mapped or forwarded, and the checkpoint advances past it on success,
even when the whole page is filtered out. `progress.applied` counts all events
scanned in the page. A matching event uses the configured `Codecs`; a conversion,
mapping, or staging error rolls back the entire page and its checkpoint.

The relay name is the outgoing source and, together with tenant and stream UUID,
the checkpoint key. Reserve that key for this relay. Re-register the same name,
tenant and stream after restart to resume. Each mapped message gets its own
envelope UUID; the original event UUID is its causation ID, and the original
correlation ID is retained (or defaults to the event UUID). The configured
stream supplies the tenant. The normal outbox publishes the committed message
and retains its outgoing identity on transport retries.

The host calls `run_once` and decides when to retry. Registration does not
start a hosted service, elect an owner, or provide rebuild and rewind behavior.
This is the single-stream analogue of the selected forwarding and transactional
checkpoint behavior in Wolverine V6.62.0's [`PublishEventsToWolverine`][relay].

[relay]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Wolverine.Marten/WolverineOptionsMartenExtensions.cs#L533-L551
