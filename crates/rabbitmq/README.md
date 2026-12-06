# raddle-rabbitmq

RabbitMQ AMQP 0-9-1 transport for raddle. Configured route aliases use publisher
confirms and mandatory routing. Receivers use bounded prefetch and explicit
acknowledgment or rejection.

Commit durable custody before acknowledging an incoming message. An interrupted
send confirmation is uncertain, so retries retain the original envelope identity.
Durability also depends on the application's exchanges, bindings, and queue
configuration. Use `declare_topology` to set up a validated owned plan explicitly.

Use `Connection::with_identifier_prefix("dev-john")` to apply the same naming
rule to topology declarations, publishing, consumption, and idle removal.
For example, the logical queue `orders` becomes `dev-john-orders`. Binding
keys and route aliases stay unchanged. The default exchange routes by queue
name, so its routing key is prefixed; when using it for dead-letter routing,
supply an explicit target queue. External topology references remain literal
and unmanaged. Use the unprefixed connection to address external endpoints
directly. Choose nonoverlapping prefixes per virtual host; prefixes are naming
conventions and do not replace broker permissions.

Call `system_receiver(SystemQueue::Reply, prefetch)` to open a unique reply
queue, or `system_receiver(SystemQueue::Control(node), prefetch)` for an
explicit node's control queue. These opt-in classic queues are durable and
auto-delete after the last consumer leaves. An unused reply queue expires
after 30 minutes, and a control queue after 3 minutes. Use `logical_name`
with the same prefixed connection or `queue_name` to configure an independent
AMQP route. Ordinary topology does not create system queues.

Production connections require TLS. Plaintext is limited to numeric loopback
fixtures. RabbitMQ does not provide the Service Bus session/lock-renewal contract.

- [Setup and backend-specific guarantees](https://github.com/DeandreT/raddle/blob/main/docs/adapters.md)
- [Real-broker durable request/reply example test](https://github.com/DeandreT/raddle/blob/main/crates/rabbitmq/tests/conversation.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
