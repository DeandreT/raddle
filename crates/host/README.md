# raddle-host

Explicit Tokio application supervision for raddle. Register named service
factories, choose finite restart and shutdown policies, and await `Host::run`.
Services report readiness only after their own dependency checks. PostgreSQL
worker and confirmed outbox helpers use the existing durable execution APIs.

The host starts no task until its run future is polled. A normally returning run
has joined every owned task, including deadline-aborted tasks. Dropping run
aborts tasks but cannot asynchronously join them; always await it for graceful
shutdown. Service code must yield and must not detach its own work.

See [application hosting](https://github.com/DeandreT/raddle/blob/main/docs/hosting.md) and the
[PostgreSQL example](examples/postgres_host.rs). MIT licensed.

## Runtime modes

`Host::new` defaults to `RuntimeMode::Balanced`. Use `Host::with_mode` to
choose another policy. `Solo` admits managed messaging without cluster
services. `MediatorOnly` and both serverless modes refuse managed messaging
and cluster services. Application services registered through `Host::service`
can run in any mode.

`HostHandle::run_durability_pass` is available in `ServerlessWithOutbox`.
It runs the explicitly supplied PostgreSQL stores within one shared time
budget without starting a listener or background worker.

## Application modules

`ApplicationBuilder` configures a `RuntimeBuilder` and `Host` together. An
optional static `ApplicationModule` manifest runs before the main configuration;
explicit synchronous extensions then run in registration order, followed by
asynchronous extensions. The first enabled registration for a module name
wins. `ExtensionDiscovery::ManualOnly` skips the static manifest.

`build` awaits every configuration step before freezing handlers. Services
remain unstarted until the application polls `Host::run`.

## Hosted PostgreSQL exclusive inbox

Configure `AgentSpec::exclusive_inbox(destination, role)` in a shared `Cluster`
namespace, and register an eligible `Node` for each host. Use the same database,
schema and namespace for all hosts of the endpoint. Register ordinary typed
handlers on a PostgreSQL `Worker`, bind it with `into_exclusive_inbox(tenant,
destination).coordinated(cluster, node)`, and register
`postgres_exclusive_inbox` with `Host::cluster_service` in Balanced mode. Stage this work as
`DeliveryKind::ExclusiveInbox`. The host polls and renews from PostgreSQL's
clock. It reports standby as not ready and holds the endpoint assignment
between polls. The tenant limits inbox custody; ownership uses the transport
and endpoint within the cluster namespace. Use one configured tenant/binding
per service and do not mix coordinated and Solo inbox polling for the endpoint.

Only the live assignment can dispatch that inbox. Its lease epoch is checked
before claiming, inside the handler transaction, and again before recording
failure after a rollback. A failure overtaken by departure or reassignment
leaves the claim for normal expiry and recovery. Graceful service
shutdown drains the current poll and releases the assignment; the caller
owns process membership and can separately call `Cluster::leave`. A host that
loses its membership cannot resume under the old incarnation. Expired job
claims can be returned to Ready by bounded later polls, independently of
endpoint assignment.

This is PostgreSQL-backed listener-side execution of durable inbox rows.
It does not start a broker consumer or fence network effects. Wolverine
V6.62.0 uses a [transport/endpoint agent identity][exclusive-agent] and a
[listener-local recovery loop][exclusive-poll]. This integration uses a
PostgreSQL singleton lease rather than Wolverine's leader-driven placement.

[exclusive-agent]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Runtime/Agents/ExclusiveListenerFamily.cs#L14-L41
[exclusive-poll]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/docs/guide/messaging/exclusive-node-processing.md#inbox-recovery-ownership

## PostgreSQL outgoing recovery

`postgres_outbox` is the continuous polling helper. When an application needs
bounded, reportable recovery instead, register one `Host::service` per store
and have each service call its own `OutboxWorker::run_recovery_pass` on the
application's schedule. Give each worker a pool for its store and a sender
that reports acceptance for the requested destination. Acknowledgement settles
the claim in the store that made it.

The pass only recovers ordinary remote deliveries. A skipped store has not
been scanned; a row locked inside a scanned store may still count as remaining.
A full batch does not by itself mean a later pass has work. An admitted batch
settles before the pass returns, even if the batch-start deadline has elapsed.
Do not run the continuous worker and reportable recovery together against the
same store.
