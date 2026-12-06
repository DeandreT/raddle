# raddle-rabbitmq

RabbitMQ AMQP 0-9-1 transport for raddle. Configured route aliases use publisher
confirms and mandatory routing. Receivers use bounded prefetch and explicit
acknowledgment or rejection.

Commit durable custody before acknowledging an incoming message. An interrupted
send confirmation is uncertain, so retries retain the original envelope identity.
Durability also depends on exchanges, bindings, and queue configuration. Use
explicit topology declarations for adapter-owned resources.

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

Production connections require TLS. Plaintext is limited to numeric loopback
fixtures. RabbitMQ does not provide the Service Bus session/lock-renewal contract.

- [Setup and backend-specific guarantees](https://github.com/DeandreT/raddle/blob/main/docs/adapters.md)
- [Real-broker durable request/reply example test](https://github.com/DeandreT/raddle/blob/main/crates/rabbitmq/tests/conversation.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
