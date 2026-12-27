# raddle-cosmos

Bind `Store` to an existing Cosmos DB for NoSQL database and container using
`/partitionKey`. Give each application a separate container. The Rust document
wrapper always writes the required lowercase `id`, independently of the
application payload's field names.

The default inbox mode uses a partition per message within the trusted tenant,
and rejects repeated message IDs across destinations. Destination mode scopes
that identity to a destination. Exact reads can explicitly select the old
destination placement; Cosmos does not enforce duplicates across partitions.
Saga policy chooses the legacy undefined partition or a partition per string
identity. Switching the policy does not implicitly migrate a saga.

Point custody and saga changes are conditional on the observed ETag. Application
documents and explicit outbox records can join a transactional batch only in the
same container and logical partition. Mixed partitions are refused before
sending a batch. A failed or uncertain HTTP operation never confirms custody.
Discover due inbox or outbox work through bounded pages scoped to the
authorized tenant and route. Discovery can cross partitions; each settlement
still belongs to the discovered item's original partition. Container-local
locks use conditional creation, expiry takeover and ETag-fenced renew/release.
They do not make work in another partition atomic.

Enable the `host` feature and register a `ScheduledQueue` with a Solo or Balanced
Host. The returned `ScheduleHandle` commits bookings for that tenant and local
route. At the due time, the handler can write to the original delivery partition
in the same conditional batch that settles the delivery.

The local HTTP conformance fixture covers protocol behavior. Real emulator,
managed credentials, throttling, failover and lifecycle remain separate gates.
