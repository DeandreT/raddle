# raddle-raven

Use `Store` with an existing RavenDB database, an application name and an
application-authorized tenant. `Session` stages ordinary documents, string-keyed
sagas and message custody in one RavenDB `bulk_docs` transaction. Dropping a
session drops uncommitted operations. The default is a single-node transaction
in an unsharded database; replication, failover and sharded topologies require
separate qualification.

Saga creates require absence; updates and completion compare the observed
change vector. Message settlement uses the same optimistic transaction and can
commit the durable inbox outcome, documents and outgoing work together. External
publication is a separate operation; retry a lost response only after checking
the retained state. Discover due deliveries in bounded route-specific Raven
queries, then settle the exact change vectors. Index visibility may lag a
committed write.

Enable the `host` feature and register a `ScheduledQueue` with a Solo or Balanced
Host. The returned `ScheduleHandle` commits bookings for that tenant and local
route. At the due time, the registered handler's session writes and delivery
settlement commit together against the observed change vector.

In a Balanced Host, bind a `ControlNode` to a trusted node ID to register an
addressed listener and an application-scoped compare-exchange leadership lease.
Sending confirms durable document custody. The destination commits its handler
writes with conditional removal of the control document. Leadership renewal and
release use the compare-exchange index from that service's lease.

Loopback HTTP is available for local fixtures. Use TLS and a configured client
certificate for authenticated deployments. The HTTP conformance fixture is
independent of RavenDB engine qualification.
