# raddle-nats

Use `JetStream::send_native` for caller-encoded bytes and application headers
on a configured route. Only the structured publish options can request broker
conditions or scoped deduplication in this mode. A raw publish without an
explicit deduplication ID does not get an automatic identity.

Explicit Core NATS and JetStream messaging. Core socket flushing is unconfirmed;
JetStream publishing waits for the broker's correlated PubAck. Neither attests
business completion or application database custody.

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
Broker deduplication is scoped and opt-in, with the broker's finite window.
Consumers retain native receipts across decoding failures and require explicit
settlement after handling or inbox commit. For caller-polled consumers, the
application owns lease renewal and the receiving lifecycle.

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
