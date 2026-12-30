# raddle-nats

Use `JetStream::send_native` for caller-encoded bytes and application headers
on a configured route. Only the structured publish options can request broker
conditions or scoped deduplication in this mode. A raw publish without an
explicit deduplication ID does not get an automatic identity.

Explicit Core NATS and JetStream messaging. Core socket flushing is unconfirmed;
JetStream publishing waits for the broker's correlated PubAck. Neither attests
business completion or application database custody.

With `wolverine-interop`, call `wolverine::CoreReplyMode::Managed { service:
"orders", prefix: Some("app.acme") }.open(core, codec)` once on the Core
connection selected for that tenant. Allow `app.acme.wolverine.response.`
in the codec's NATS reply allowlist and restrict broker permissions to the
tenant namespace. `None` as the prefix starts the subject at `wolverine.response`.
The requester subscribes to a private service/node subject and its `.>` wildcard.
Each request advertises the base in `reply-uri` and appends the envelope ID
to the wire reply subject. Use a fresh ID per call and set `reply_requested`
to the expected wire alias or request an empty acknowledgement. A remote
`FailureAck` is a correlated failure, never a successful application response.

Share the requester across concurrent calls up to `Bounds::prefetch`.
Cancellation and timeout release the waiter; the remote operation may still
complete. Await `shutdown()` to withdraw both subscriptions and join the
listener without draining the connection. Subscription permission errors
can arrive asynchronously through the client's event callback.
`CoreReplyMode::Disabled` (the default) opens no subscriptions and returns
`None`. Keep using `WolverineNatsPeer::send_core` with your own reply listener
in that mode. No application listener is selected implicitly.

With `wolverine-interop`, register `wolverine::WolverinePublisher::new(js, codec)`
as a remote MessageBus destination for confirmed Wolverine-framed JetStream
sends. This one-way adapter rejects native RPC headers and carries envelope
correlation and causation as `correlation-id` and `parent-id`.
The `phase2_wolverine_nats_peer` example's `application` mode also
dispatches the opposite original through a bound inline ingress before
double-acknowledging its pull delivery.

For direct `WolverineNatsPeer::send_jetstream` calls, the default broker key is
the envelope UUID. To override it, set `Nats-Msg-Id` in trusted outbound
`WolverineMetadata::foreign_headers` (1–256 bytes, no surrounding whitespace
or ASCII controls). This raw key is not namespaced. Other `Nats-` controls
and spelling variants are rejected. NATS decoding leaves the broker key on
the original delivery, out of forwarded metadata. Scheduled publications
use their own control subjects and do not accept this override.

Configure trusted client/tenant namespaces separately from envelope headers.
Subject prefixes provide soft isolation within a shared account. They organize
routes but do not restrict who can publish or subscribe. For broker-enforced
tenant isolation, use separate NATS accounts with their own credentials and
bind each tenant to its authorized connection.
Broker deduplication is scoped and opt-in, with the broker's finite window.
Consumers retain native receipts across decoding failures and require explicit
settlement after handling or inbox commit. For caller-polled consumers, the
application owns lease renewal and the receiving lifecycle.

### Assigned durable JetStream shards (`postgres`)

`shards::Shards::new` binds one typed contract, a trusted `Source`, a count
and a deterministic group accessor. The source endpoint doubles as the
publisher alias. For `shop.orders` and two slots, provision `shop.orders1`
and `shop.orders2` on separate `SHOP_ORDERS1` and `SHOP_ORDERS2` WorkQueue
streams. Each stream has one exact-filter, deliver-all durable named after
the stream. Use disjoint subject and stream names between topologies and
tenants. Give independent topologies disjoint companion destinations even
across accounts or namespaces when they share a tenant and jobs table.
All nodes must agree on the group rule; drain before changing it
or the count. The scoped publisher checks the configured tenant and expected
stream. Every publisher send goes through JetStream. The typed accessor
path rejects native dispatch metadata. Both profiles require plaintext.

Use `Shards::resolved::<M>` on **all** participants for canonical envelopes
with a resolved group (including an empty group). The original transport
partition key is preserved independently of group routing. The stream
metadata rejects mixed profiles. Only this profile supports direct
`Listener::admit_local` on the assigned slot. It checks the live lease and
uses the same durable identity as broker intake. It never republishes on
failure. Retry the original envelope after an uncertain outcome. The slot
orders admitted jobs; direct admission can precede messages still in the
broker. Use only the publisher when broker backlog must take precedence.

For each `Shard::destination()` (for example `global-shop.orders1`), register
`AgentSpec::exclusive_inbox` and a matching worker handler. Pass the same
application database, cluster and issued Host agent lease to `Shards::listen`.
Alternate bounded `Listener::intake` and `Listener::dispatch` calls per slot.
Retry admission contention outside the handler: a same-slot handler holds
the assignment lock and the admission probe fails fast. Dispatch can
continue between pulls even if the broker is unavailable.
Intake commits the exclusive inbox job before confirming the broker ACK.
After a lost ACK, redelivery can repeat admission under the same identity.
Dispatch recovers expired claims and fences handler transactions under that
same assignment. An unfinished predecessor delays the whole slot. A false
dispatch result does not establish ownership. Malformed or misrouted work
stays unsettled and can block its durable until an operator intervenes.

The caller maintains membership and renews the lease. On withdrawal, stop
starting calls and join admitted work before releasing the assignment.
After process death, allow the assignment and abandoned claims to expire;
reattach to the existing durable and resume dispatch. A broker disconnect
alone does not transfer the assignment. Keep effects in the handler's SQL
transaction. The fence cannot undo external effects or guarantee arbitrary
code has stopped after losing its database connection. This is separate from
the process-local `NativeAck` listener and does not support Core NATS.

### Hosted NativeAck listeners

`NativeAck::attach` always uses the configured `Source`. For a shared application
endpoint whose publishers are authorized for **every** mapped tenant, opt into
`attach_with_tenants` with explicit `(tenant-id value, application tenant)` pairs.
Both use the same name rules as `Source`. Use the handler's second argument for
application tenancy, never the original envelope's `tenant` or `tenant-id` data.
The native header name is matched ASCII case-insensitively across all values;
values match exactly after the NATS client trims surrounding whitespace.
An absent header falls back to the source tenant. Unknown, empty or repeated
claims skip the handler and take the configured DLQ path, including its existing
failed-copy retry. Supply a separate DLQ stream in the same account. At startup
the listener verifies both streams, refusing a worker stream with sources or a
mirror and a DLQ stream that mirrors or republishes. Keep that topology in place
while the listener runs. Each copy requires the named DLQ stream at the broker,
so a subject rewrite into the worker stream fails the copy and keeps the original
eligible for retry. The receiving connection, source, lane identity and
settlement stay fixed. A mapping grants no access to another broker account.

Unlike Wolverine's default `TrustTenantIdHeader`, this is an endpoint opt-in
for hosted JetStream pull only, with no automatic subject-prefix extraction or
arbitrary tenant selection. Keep dedicated single-tenant listeners on `attach`.

With `host-native-ack`, use `JetStream::native_ack(...).attach(...)` to register
an external pull service on a Host using a caller-opened connection.
`Host::suppress_external_startup()` skips the service, including pull consumer
setup. The service bounds admitted work, renews queued and running receipts,
checks ownership before running the handler, and drains admitted work on
shutdown. Groups are serialized within this registration; JetStream does not
assign a group to one host. A failed dead-letter publish leaves the original
eligible for retry. Without a configured dead-letter route, the service warns
and terminates the delivery without a copy.

See the repository's [streaming transport guide](../../docs/native-streams.md)
for provisioning, scheduling, lease limits, security and interoperability bounds.

## PostgreSQL scheduled-send fallback

With the `postgres` feature, create a `PostgresScheduler` using a migrated
`raddle_postgres::Store` and the application's trusted source and tenant.
Create a `PostgresRoute` binding the configured JetStream destination alias to
its expected stream. Call `schedule` with that route, the original envelope,
and the due time. The native adapter decides eligibility:

- `ScheduledSend::Native` carries the PubAck for the native scheduling entry.
- `ScheduledSend::Postgres` carries a committed remote job ID. JetStream
  definitely did not publish a control message on this call, and the bound
  stream was verified to capture the target subject.
- A native error, including `Error::Uncertain`, is returned without opening a
  fallback transaction. Reconcile ambiguous custody before changing paths;
  retrying after a routing or eligibility change can otherwise duplicate delivery.

Run `raddle_postgres::OutboxWorker` with the matching `PostgresRoute` transport
and call `run_once_for` with the route's alias. Keep the alias, subject, stream,
and deduplication scope consistent across restarts. In a shared store, use
distinct aliases for different broker or tenant routes. When due, the worker
sends the original envelope and requires a PubAck from the expected stream
before completing the durable job.
Publication and PostgreSQL settlement are separate operations: a crash or an
uncertain reply can lead to another publication attempt. Scoped JetStream
deduplication is limited to the broker's configured window.
