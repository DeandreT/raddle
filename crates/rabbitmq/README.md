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

Production connections require TLS. Plaintext is limited to numeric loopback
fixtures. RabbitMQ does not provide the Service Bus session/lock-renewal contract.

- [Setup and backend-specific guarantees](https://github.com/DeandreT/raddle/blob/main/docs/adapters.md)
- [Real-broker durable request/reply example test](https://github.com/DeandreT/raddle/blob/main/crates/rabbitmq/tests/conversation.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
