# raddle-redis

Redis Streams publishing, fenced receipt settlement and explicit scheduling.
XADD acceptance does not imply replica acknowledgement, disk fsync or completed
business handling. Startup durability checks enforce the selected broker policy.

Native settlement checks consumer identity and delivery generation atomically.
Invalid messages retain their receipts; applications must handle or quarantine
them before acknowledging custody. Delayed scheduling and release are caller-owned
passes, not hidden background workers. Redis scripts do not roll back earlier
writes when a later command fails, so partial-state and corrected retries matter.

With `host-native-ack`, use `Broker::native_ack(...).attach(...)` to register
an external Streams service on a Host. Supply a caller-opened dedicated read
connection. `Host::suppress_external_startup()` skips the service, including
group setup. The service renews queued and running entries in bounded,
process-local lanes. It acknowledges `Complete` only if the pending generation
still belongs to it; `Retry` leaves the original pending for reclaim. Shutdown
drains admitted work. Use one active registration per stream/group if logical
groups must never run concurrently across hosts.

## Assigned streams

With `postgres-shards`, build `shards::Streams::new::<M>` from a trusted
source and fixed slot count. Give each tenant a separate database-zero
broker or unique stream names. Use `routes()` for both publishers and
dedicated reader connections. All participants must agree on the base,
count, contract and tenant. Drain before changing them. For a shared jobs
table and tenant, keep `global-<stream>` destinations disjoint even across
brokers and cluster namespaces.

Register one `AgentSpec::exclusive_inbox` per binding. In the Host's
assigned service, pass the current lease and a worker for the companion
destination to `listen`. Provision `wolverine` before publishing with
`GroupStart::New`; choose `Beginning` for retained history. Existing
offsets survive transfer. Use `publisher` as a scoped transport: the
resolved group selects `<base>1`, `<base>2`, etc. The canonical plaintext
envelope retains its native partition key.

Alternate bounded `intake` and `dispatch` per slot. Intake reclaims idle
pending entries and commits custody before generation-fenced XACK. Dispatch
recovers expired SQL claims independently. The assignment owner renews
the lease and joins outstanding calls before release. Retry contention
outside handlers. A Redis disconnect alone cannot transfer execution.

`admit_local` uses the same identity and assignment as intake. Retry the
original after an uncertain commit; there is no automatic broker fallback.
Execution follows SQL admission order. Local sends and newly read entries
can precede an older entry still pending in Redis. Keep streams and pending
bodies available through recovery; do not mix other readers into this group.

See the repository's [streaming transport guide](../../docs/native-streams.md)
for durability, scheduling format, ownership, lease and interoperability limits.

## Wolverine Streams

With `wolverine-interop`, register `wolverine::WolverinePublisher` as a remote
MessageBus endpoint to publish through a configured broker alias with the
Wolverine codec. This one-way publisher preserves correlation and parent IDs
but rejects native RPC headers before encoding. `WolverineRedisPeer::receive_batch` returns unsettled entries.
Dispatch the decoded envelope through a bound inline ingress and await the
registered handler before calling `complete()` on its held entry.

The `phase2_wolverine_redis_peer` example's `--mode application` uses independent
originals on distinct loopback streams. It checks the exact pending ID, owner
and delivery generation before and after handling, then checks that the ID
has left the group's pending list after fenced `XACK`. Retained stream data
is independent of acknowledgement.

### Temporary invocation replies

For an individual typed request, create `wolverine::TemporaryReply::new(prefix,
db, ttl)` and call `allow_exact` on the trusted request and responder
`ReplyUriAllowlist` configurations before freezing their codecs. Use a fresh
plan and scope the grants to that invocation. Never authorize a URI learned
from a message. The prefix controls key placement for ACLs; it grants no
wildcard access. A normal `allow_exact` destination remains application-owned.

Set `reply_requested` to the wire response alias and leave `reply_uri` unset.
`start` consumes the plan, provisions a fresh stream and sends through the
configured request alias. Preserve the received metadata for
`send_allowlisted_reply`. Only configured temporary destinations require the
invocation marker and a live owner entry. The response append neither creates
nor renews a mailbox. Application streams keep their ordinary XADD behavior.
Treat raw wire metadata and Redis keys as private; do not log them.

`PendingReply::try_receive` examines one entry per call. A matching response
must have the expected alias, conversation UUID and correlation string. It
closes the stream on success. `close` abandons it explicitly. A dropped
handle, cancelled send or lost process needs no cleanup worker: Redis expires
the stream after the original 1 ms–30 minute deadline. Size that deadline for
the round trip. Commands can have uncertain outcomes; do not replay a request
automatically. This requires Redis 7+ scripting and command permissions for
the stream, including expiry. A failure to create the mailbox stops dispatch.

This adapts Wolverine 7.4.4's prefixed reply stream (GH-6797) to one
invocation. It does not start a per-node listener, renew a lease or recreate
an expired stream. Both peers must use the managed reply contract; an
external writer issuing an unconditional XADD can create a new persistent key.

## Checking typed stores at startup

`DocumentStore::from_connection` and `SagaStore::from_connection` still
construct unchecked mappings. Before exposing either store to handlers, call
`store.check_durability(Durability::FsyncAlways).await?` to require
`noeviction`, AOF and `appendfsync always`. `AppendOnly` also requires
`noeviction` and AOF but permits other fsync policies. A `Mismatch` includes
the requested level and observed settings.

For diagnostics without enforcement, use `Durability::Volatile` and inspect
`can_evict_unexpiring_keys()` and `persistence_configured()`. `allkeys-*`
can evict live sagas. `volatile-*` can still evict documents with an expiry.
Scheduled RDB snapshots count as persistence but do not meet either AOF
requirement. The probe reads `CONFIG GET` on the mapping's own multiplexer
under its operation timeout, without opening a broker or changing settings.
If Redis denies the command or the result is incomplete, `Unavailable` lets
the application decide whether to warn or stop. Check again after changing
servers. These settings cannot guarantee survival of a crash or failover.

## Mapped documents

Use `DocumentStore<D, Id>::from_connection` to map one Serde document type to
Redis string keys. Supply an application-owned `MultiplexedConnection` already
on the desired Redis database, an identity extractor for `D`, and a key function
that takes the ID and an optional trusted tenant. `None` is unscoped. Choose a
key layout that separates your document types and tenant scopes, and use the
same database and layout on every client that shares the mapping. Keep document
and saga keys distinct.

`load` returns `None` for a missing key. `store` serializes the document as JSON
and replaces the value at its key. `delete` extracts the document's ID;
`delete_by_id` uses the supplied ID. Deleting a missing key succeeds. `with_expiry`
sets a TTL that resets on each store; loading a document leaves its TTL alone.
The default is no TTL.

Each successful write is visible to other clients on the same Redis server
and database without a `save` step. Documents are last-write-wins; saga saves
check the loaded revision and instance. A Redis reply of uncertain outcome can
follow an applied write. Document operations do not enlist Redis Streams
settlement or the application's inbox/outbox.

## Typed saga persistence

Use `SagaStore::<State, Id>::from_connection` to explicitly select Redis for
one serializable state type. Provide an application-owned multiplexer and a
stable key function for the optional trusted tenant and business identity. The
key layout must distinguish the mapped types and tenant scopes you want isolated.
Use the same layout and selected Redis database on all clients sharing state.

`create` starts a saga at revision 1 and refuses an existing identity. `load`
returns the typed state and revision in a single snapshot, or `None` when absent.
Edit the loaded state with `state_mut` and commit it with `save`. A save updates
only the matching revision. `complete` deletes only the matching snapshot and
succeeds if the saga is already absent. Neither operation can recreate a
deleted saga. If the application explicitly creates that identity again, an
old handle cannot modify the replacement. Reload before retrying a transition
after a revision conflict or a Redis reply of uncertain outcome. Timing out or
dropping the future does not cancel a write Redis has already received.

The application configures Redis persistence and eviction and owns the JSON
state schema. The saga API has no expiry, query, or transaction support.
Saving or completing a saga does not acknowledge a Redis Streams delivery or
commit an inbox, outbox or external effect.
