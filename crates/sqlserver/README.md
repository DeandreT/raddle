# raddle-sqlserver

`RateLimitStore` is an application-constructed SQL Server store for shared
fixed-window counts. Provision the table with a DDL-authorized connection before
using it. Workers sharing a quota use the same store, key, window and limit
policy. A denied acquisition still counts its requested quantity in that window.

Each operation uses an owned Tiberius connection supplied by the application.
Use a connection with no active transaction. Treat database errors and timeouts
as an unknown result: no permit is returned, and blindly retrying can count
the quantity again. The store is a persistence API for callers that coordinate
their own dispatch and scheduling.
`logical_claims::Claims` uses an explicitly selected SQL Server schema and
comparison mode. Provision that mode once. Logical reservations can be
looked up, renewed by the same original envelope, released by their owner,
or reaped after the retention deadline.

## Native storage

`storage::Store` uses a fresh, exclusively owned Tiberius client for each
transaction. It checks the configured database and the absence of an ambient
transaction before beginning. Provision explicitly, then select the tenant
from trusted application configuration for `Store::transaction`.

`Scope` stages wire envelopes into an inbox, outbox or separately addressed
native queue. It can settle a due delivery, retry it at an explicit UTC
instant, or retain a dead letter for episode-fenced replay. The callback uses
the same connection for business writes, string saga changes, documents,
events and outgoing work. `queue_publisher` implements Raddle's confirmed
transport contract for an authorized destination. Call `publish_scoped` with
the configured tenant; unscoped and mismatched sends are rejected before
opening a connection. There is no implicit worker
or cluster topology.

Sequential layout is an explicit, checksummed additive migration over the
legacy table. It retains backlog and orders visible timestamp ties by the
existing identity sequence. It does not define global commit order.

The portable event/document APIs use validated JSON text, exact stream
revisions and per-stream checkpoints. They do not claim a native SQL Server
2025 JSON storage profile or Polecat interoperability.

Offline tests check configuration, wire/parameter mapping and connection
failure. The ignored `storage` fixture requires an independently approved
SQL Server loopback installation and disposable `raddle_native_storage_test`
database. Compiling that fixture does not qualify SQL execution, recovery or
the live upgrade.

## Grouped queue routing

`store.into_sharded_queue_publisher("north", "sender", "orders", 4)` owns
the store. Register it with `BusBuilder::remote` under `orders` for explicit
scoped sends. Configure the same trusted tenant, base and count on every
publisher. Reserve `orders1` through `orders4` as distinct `Lane::Queue`
destinations in the existing shared custody table. Keep these names disjoint
from other routes and drain outstanding work before changing the mapping.

`queues()` lists the numbered destinations. `queue_for` selects one offline
using Raddle's `SlotSet`, the configured tenant and the resolved logical
group. A matched empty group is valid. A separate partition key travels in
the original envelope without changing the selection. The publisher rejects
unscoped sends, other tenants and aliases, protected payloads and missing or
unresolved groups before requesting a connection.

`ShardedQueueReceiver::new("north", "orders", 4, 0)` binds zero-based slot
zero to `orders1`. Use the same base and count as the publisher. Inside
`Store::transaction` for `north`, call the receiver's `process_one` with the
active scope, layout, time and callback. The transaction has already opened
a connection. A tenant mismatch fails before polling. The receiver polls
`Lane::Queue` at the exact numbered name, with no companion inbox.

The receiver checks the stored envelope before calling application code.
Protected envelopes, missing or unresolved groups and groups mapped to a
different slot cause an error and make the transaction rollback-only.
Propagate the error. The row stays pending and can be refused repeatedly;
the receiver neither reroutes it nor moves it to a dead letter. Investigate
the stored work and mapping before resuming polling.

The transaction locks one row. `READPAST` can skip a locked predecessor,
so concurrent pollers can process different rows in the same slot. This
binding provides no shard exclusion, assignment, failover or ordering
guarantee. Offline checks cover mapping and callback admission only.
They do not establish SQL execution or cross-runtime slot compatibility.

## External tables

`storage::external_tables::ExternalTableListener` reads an existing user table
in the same database as its configured inbox. The application owns source DDL,
grants `SELECT` and `DELETE`, and configures the trusted tenant, source and inbox
destination. The source needs a `uniqueidentifier` single-column primary key,
a `varbinary` JSON body, a UTC `datetime2` input time, and optionally an
`nvarchar` alias. Register the allowed typed aliases explicitly.

Each accepted row is locked, admitted to the inbox, and deleted in one
transaction. Malformed or conflicting rows remain with the source owner.
Polling is bounded by page size, body size and a deadline; the listener's
in-memory cursor lets subsequent rounds pass retained rows and wrap back.
Provision the native inbox separately. Host applications can register
`raddle_host::sqlserver_external_table` with the `sqlserver-external-tables`
feature, or drive `poll_once` themselves.
