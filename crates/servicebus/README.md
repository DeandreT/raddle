# raddle-servicebus

AMQP 1.0 Service Bus transport for raddle: authenticated TLS or secure WebSockets,
configured publishers, bounded peek-lock receivers, explicit settlement and lock
renewal, named and next-available sessions, bounded parallel native acknowledgments,
broker-native scheduling, opt-in scheduled retries, subscription rules, and
durable sink handoff from native dead-letter subqueues. AMQP uses existing
queues, topics, and subscriptions. Applications can explicitly opt into
[startup topology over Atom HTTPS](https://github.com/DeandreT/raddle/blob/main/docs/servicebus.md#explicit-startup-topology).

With `atom-topology`, use `SystemQueuePrefix` to resolve the physical names
of application-owned response, retry, control, and dead-letter queues.
Use the resolved names in both topology definitions and AMQP routes. An
empty prefix preserves established names; explicit queue overrides keep
their full names. Application queues and topics keep their existing names.

`Definition::PartitionedQueue` and `Definition::PartitionedTopic` request
`EnablePartitioning=true` at creation. They accept the same optional duplicate
history as ordinary queues and topics. Startup reads the stored definition
after creation, on conflict and on reuse. A missing, ambiguous or non-true
value stops startup without modifying or deleting the entity. Ordinary and
system queues and ordinary topics leave partitioning unspecified and accept
either mode. `ExternalTopic` checks only name and kind. The scripted Atom
fixture checks the wire contract; Switchyard coverage does not establish
broker support for partitioning.

Commit durable custody before completing an incoming delivery. Publisher success
means broker acceptance, not business completion. Retries must retain stable
message identities.

With `wolverine-interop`, register `WolverinePublisher::new(publisher, binding)`
as the remote transport for a typed route to an ordinary queue. It uses the same
one-way JSON send as `Publisher::publish_wolverine`: native message and correlation
IDs, the bound subject alias, and `parent-id` from typed causation when present.
Both paths reject native reply markers, sessions and dispatch metadata.

**Registry publication is disabled.** This package needs the narrowly patched
vendored `azservicebus` source. Git dependencies retain that source; packaging an
archive is not permission to replace it with the unpatched registry dependency.

- [Connection, settlement, sessions, and conformance](https://github.com/DeandreT/raddle/blob/main/docs/servicebus.md)
- [Vendored-source provenance and publication restriction](https://github.com/DeandreT/raddle/blob/main/THIRD_PARTY.md)
- [Independent Switchyard harness](https://github.com/DeandreT/raddle/tree/main/conformance)
- [Official Microsoft emulator fixture](https://github.com/DeandreT/raddle/tree/main/conformance/microsoft)
- [Source repository](https://github.com/DeandreT/raddle)

Switchyard results do not establish live Azure compatibility. MIT licensed.
