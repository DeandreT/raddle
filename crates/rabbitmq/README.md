# raddle-rabbitmq

RabbitMQ AMQP 0-9-1 transport for raddle. Configured route aliases use publisher
confirms and mandatory routing. Receivers use bounded prefetch and explicit
acknowledgment or rejection.

With `wolverine-interop`, register `wolverine::WolverinePublisher::new(publisher,
codec)` as a remote MessageBus destination to send an ordinary typed message
with Wolverine framing and mandatory confirms. This one-way adapter rejects
native RPC headers and carries envelope correlation and causation as
`correlation-id` and `parent-id`. On receipt, dispatch the
decoded envelope through a bound inline ingress before calling
`delivery.held.complete()`. The `raddle-messaging` example
`phase2_wolverine_rabbitmq_application` shows both directions on independent
queues with the `rabbitmq-wolverine-interop` feature.

Commit durable custody before acknowledging an incoming message. An interrupted
send confirmation is uncertain, so retries retain the original envelope identity.
Durability also depends on the application's exchanges, bindings, and queue
configuration. Use `declare_topology` to set up a validated owned plan explicitly.

`BrokerRegistry::new([("east", &east), ("west", &west)])` freezes names for
application-owned connections. Declare the same topology on each selected broker.
Call `registry.topic_publisher(scope, &topology, route)` for each remote alias.
`BrokerScope::Named("east")` always uses east. For tenant routing use
`BrokerScope::Tenants { bindings: &[("A", "east"), ("B", "west")], default: None }`.
The bus checks the exact trusted tenant before ordinary fanout. Headers and
payload claims have no authority. `Some("west")` explicitly shares west with
missing and unknown tenants; a failed send never switches brokers. Publishers
retain their channels after registry drop. Closing a connection affects every
publisher sharing it. Bind receiving endpoints to trusted ingress separately.

By default ordinary sends use the route's fixed key. Before `BusBuilder::remote`,
call `publisher.with_topic::<Order>(order_topic)` with a deterministic
`fn(&Order) -> Topic` to choose a concrete key inside that exchange. Register
both local and remote routes for `Order` to publish to both. Each branch keeps
its own completion semantics; a later failure cannot undo earlier effects.
`broadcast_to_topic` uses its explicit key and expiration on the remote endpoint
alone. Ordinary expiring sends lack a trusted tenant argument in `Transport`
and are unsupported by `BrokerPublisher`.

For a `ServerlessWithOutbox` application whose queues may appear after the
request, register `publisher.retry_missing_queues()` with `BusBuilder::remote`.
A mandatory `NO_ROUTE` return on the default exchange then leaves the original
eligible for a later explicit pass under the store's retry policy. By default
the publisher treats a returned message as a rejection.

Use `Connection::with_identifier_prefix("dev-john")` to apply the same naming
rule to topology declarations, publishing, consumption, and idle removal.
For example, the logical queue `orders` becomes `dev-john-orders`. Binding
keys and route aliases stay unchanged. The default exchange routes by queue
name, so its routing key is prefixed; when using it for dead-letter routing,
supply an explicit target queue. External topology references remain literal
and unmanaged. Use the unprefixed connection to address external endpoints
directly. Choose nonoverlapping prefixes per virtual host; prefixes are naming
conventions and do not replace broker permissions.

`Receiver::health()` samples local intake state, physical queue, live prefetch
and deliveries returned by `receive` (including redeliveries, not settlements).
`last_queue_activity_at` starts at consumer registration (zero deliveries) and
records the last delivery returned to the caller. Health reads, timeouts and
pause/restart leave that timestamp alone. Broker cancellation becomes visible
when the stream ends. Prefetch is finite (1–256); zero is not accepted as
unlimited. Inactive consumers report no live limit (`None`, JSON `null` on
mounted readiness), not zero. Sample the connection
and sender separately with `Connection::health()` and `Publisher::health(alias)`.

Use `pause_too_busy()` for explicit backpressure or `stop()` for a deliberate
shutdown. Both cancel this consumer and close its channel. Drain handlers first:
unsettled work may be redelivered on retained queues, and auto-deleting queues
can lose their contents. Call `start()` on the returned registration to resume
on a fresh channel. No automatic threshold or restart is implied.

Call `system_receiver(SystemQueue::Reply, prefetch)` to open a unique reply
queue, or `system_receiver(SystemQueue::Control(node), prefetch)` for an
explicit node's control queue. These opt-in classic queues are durable and
auto-delete after the last consumer leaves. An unused reply queue expires
after 30 minutes, and a control queue after 3 minutes. Use `logical_name`
with the same prefixed connection or `queue_name` to configure an independent
AMQP route. Ordinary topology does not create system queues.

`HeldMessage::decode_with` maps bounded foreign bytes and AMQP properties without
settling the delivery. `Publisher::publish_native` sends mapped bytes and
properties to a configured route with the same confirmation rules as canonical
envelopes. Authorize tenant and destination from application bindings.

Use `Publisher::dead_letter` for a confirmed diagnostic copy to a dedicated
queue on the same connection. Keep the DLQ route from binding back to the
source. The copy carries source identity, body, content type, correlation,
custom headers, and a `raddle-failure` diagnostic table. It does not reuse the
producer's reply address, expiration or user assertion. A refused copy leaves
the original unsettled. The returned report separates successful copy
confirmation from source acknowledgment; repeating the same handoff on the
held delivery attempts only acknowledgment. A process loss between those
operations can produce a duplicate on reopening. This mode bypasses broker DLX;
use `reject(Requeue::No)` to apply a configured broker DLX policy instead.

`Connection::dead_letter_recovery` attaches a single-prefetch consumer to an
explicit recovery queue. Return success from the sink only once custody is
committed. A refused or timed-out sink keeps the delivery pending; reopening
can redeliver it. Keep the sink idempotent within the configured tenant and
stable source identity. The archive, its retention, and authorization to replay
are owned by the caller.

## PostgreSQL dead-letter recovery

With the opt-in `postgres-recovery` feature, `Connection::postgres_dead_letter_recovery`
binds an existing RabbitMQ dead-letter queue to a migrated PostgreSQL `Store`, a
trusted tenant and a configured ordinary local replay destination. Drive it with
`recover_one`: it commits the original as dead work before submitting the DLQ
receipt ACK. The same binding and original can be retried if the commit or ACK is
uncertain. The normal store APIs search, replay or discard the record; native
failure diagnostics are available through `Store::recovered_dead_letter_diagnostics`.

This path expects a canonical Raddle envelope and uses an explicitly provisioned
queue. Use a distinct configured ingress source and keep the tenant and replay
destination stable when reopening. Source-listener copy/ACK and recovery-consumer
store/ACK are separate operations; a restart may leave physical native copies.

Production connections require TLS. Plaintext is limited to numeric loopback
fixtures. RabbitMQ does not provide the Service Bus session/lock-renewal contract.

## Native-acknowledgment shards

`NativeAckShards::new("orders-", 3)` configures `orders-1` through `orders-3`.
Declare the durable classic single-active queues explicitly, or use compatible
existing queues. Publishers and receivers must agree on the shard set. Bind the
sharded publisher with `for_tenant` and use the shard base name as the bus alias.
The trusted tenant and logical group select a queue.

With `raddle-messaging/rabbitmq-native-ack`, bind each broker slot to an inline
endpoint with `MessageBus::rabbit_shard` and attach it to a `Host` using an
application-owned connection. A group runs on one sequential lane, and prefetch
is twice the lane count. Success ACKs the original delivery; malformed,
misrouted, or failed work is rejected without requeue. Cooperative shutdown
drains admitted work before closing the consumer. Connection loss can redeliver
unsettled work while former application code is still running.

- [Setup and backend-specific guarantees](https://github.com/DeandreT/raddle/blob/main/docs/adapters.md)
- [Real-broker durable request/reply example test](https://github.com/DeandreT/raddle/blob/main/crates/rabbitmq/tests/conversation.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
