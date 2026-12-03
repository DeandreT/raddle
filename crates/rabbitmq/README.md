# raddle-rabbitmq

RabbitMQ AMQP 0-9-1 transport for raddle. Configured route aliases use publisher
confirms and mandatory routing. Receivers use bounded prefetch and explicit
acknowledgment or rejection.

Commit durable custody before acknowledging an incoming message. An interrupted
send confirmation is uncertain, so retries retain the original envelope identity.
Applications can use existing resources or explicitly declare a `Topology`.

`NativeAckShards::new("orders-", 3)` configures `orders-1` through `orders-3`.
Call `declare` explicitly to create durable classic queues with RabbitMQ single-active
consumption; redeclaring compatible queues preserves their messages. Open a sharded
`publisher` and use a consistent tenant and logical group when publishing. A shard
`receiver` takes a zero-based slot and keeps one delivery unacknowledged at a time.
Run the handler before ACK. The broker gates active deliveries per queue; the
application owns the handler lifecycle and may see redelivery after a disconnect.
Use matching topology configuration on each client.

For registered handlers, enable `raddle-messaging/rabbitmq-native-ack`. Bind the
`ShardedPublisher` with `for_tenant`, register it with `BusBuilder::remote`
using the shard base name as the alias, and use `MessageBus::send_with_options`
with a logical group.
The configured tenant and group select the broker queue; an arbitrary
transport partition key is not accepted. Use a shard set for one configured
tenant and keep its topology consistent on publishers and receivers.

Register typed handlers with `BusBuilder::handle` on an inline endpoint.
`MessageBus::rabbit_shard` binds that endpoint and its trusted origin to a
broker slot. Attach the returned listener to a `Host` with the configured
connection. Each group selects one sequential lane within the broker slot;
groups on different lanes or shards can run in parallel. Groups that collide
in both serialize. Broker prefetch is twice the configured lane count, and
single-active consumption selects the one consumer for each broker queue.

The listener ACKs a successful handler on the delivery channel. Malformed,
misrouted, unhandled or failed work is rejected without requeue; dead-lettering
depends on the broker policy. On cooperative shutdown it stops pulling work,
drains admitted handlers and settlements, and closes the consumer. Until that
point the old consumer retains broker ownership. Unsettled work can be
redelivered on channel or process loss. There is no database inbox, atomic
transaction with handler effects, or guarantee of exclusivity against former
application work after a broken connection.

Production connections require TLS. Plaintext is limited to numeric loopback
fixtures. RabbitMQ does not provide the Service Bus session/lock-renewal contract.

- [Setup and backend-specific guarantees](https://github.com/DeandreT/raddle/blob/main/docs/adapters.md)
- [Real-broker durable request/reply example test](https://github.com/DeandreT/raddle/blob/main/crates/rabbitmq/tests/conversation.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
