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

## Pausing a locally hosted PostgreSQL agent

After acquiring a named PostgreSQL agent lease, register its service with
`Host::postgres_agent`. The service receives the lease for
`Scope::enforce_agent`; it should observe `ServiceContext::cancelled` and finish
its own cleanup before returning. The application manages membership,
renewals, and subsequent acquisitions.

`Host::postgres_agent` returns the local `PostgresAgentHandle` for that one
registration. The caller must hold that handle (or a clone) and supply current
leadership to `pause`. It persists the hold for that assignment epoch before
signaling cooperative stop. Success means the host joined a successful task
exit. A lease error gives no stop confirmation; confirmation timeout or task
failure leaves the hold persisted. The handle cannot forward a request to
another process or acknowledge work detached from the service task.

Resume only after the prior task has stopped. `Cluster::resume_agent` permits
an eligible node to acquire the named agent at a higher epoch. Running it
requires a fresh service registration for that lease; the old handle neither
restarts the previous task nor controls the new one.

### Starting an explicitly registered agent

`Host::postgres_startable_agent` registers one idle factory for a named
ordinary agent and a registered local node. The application chooses a route
and calls `PostgresAgentStart::request` with its current leadership lease.
PostgreSQL checks leadership, destination eligibility, holds, and current
ownership in the acquisition transaction. Replaying a command from a former
leader cannot issue a lease. A successful request queues the one-shot factory;
readiness is reported by the task after it starts. The host revalidates the
agent lease before invoking the factory.

The route is a local capability for application wiring. It does not discover
factories, transport commands to remote processes, rebalance existing work,
or renew leases. A committed assignment can outlive a lost start delivery;
its lease is still subject to expiry. Register a fresh factory for another
run after the original registration exits.

### Evaluating named placements over gRPC

With `postgres-agent-grpc`, put the named factory handles for one member in
`PostgresStartEndpoint` and register `StartPostgresAgent` on the existing
`GrpcBuilder` with a dedicated permission. Bind verified principals to the
cluster namespace and the authenticating member's incarnation UUID. Configure
authenticated channels to known endpoint incarnations. The request can address
only a name registered there; PostgreSQL checks the authenticated leader and
its epoch in the same transaction as the destination claim.

Poll `PostgresAgentPlacement::tick` on the application's cadence from eligible
members. The evaluator heartbeats and acquires or renews leadership. The leader
reads configured assignments and live members from PostgreSQL. For each unheld,
unplaced name with configured routes, it chooses an eligible endpoint with the
fewest live assignments, using route order to break ties. A live assignment
counts even if its task is still starting. An unconfirmed RPC is reconsidered
from the database on a later pass. This fills vacancies without moving live
assignments; the application still owns the factory lifecycle, membership
leave after joined shutdown, and renewal of application leases.

Register a rollout member with `Cluster::register_with_mode` and
`MemberMode::Warmup` to keep it visible in membership without ordinary work
or leadership. Its roles and endpoint registrations still describe what it
could run after joining as a fresh serving incarnation. The scheduled
evaluator excludes warm-up nodes before comparing load; the database also
rejects attempts to grant them an ordinary or leadership lease. A serving
worker without the leadership role can still run assigned work. This applies
to vacancies for ordinary named agents; there is no projection-only
placement or live rebalance in this evaluator.

For related work that benefits from sharing a node, configure
`PostgresAgentPlacement::prefer_companion` with the two registered agent
names. When filling the target's vacancy, the evaluator prefers its
companion's observed live owner over a less-loaded candidate, provided that
owner still has an eligible route. If the companion has no live owner or
the preferred owner cannot take the work, the usual load order applies.
Existing live assignments and holds are left in place. The application
supplies the same relationship to each candidate evaluator.

For store-level vacancy affinity, register the configured projection agent
names with `register_projection_store`, then register the durability name
with `prefer_projection_store`. Use the same stable identity for the same
physical store on all candidate evaluators. The application binds those
names to its normal factories; the registration does not create a projection
or name a member. The evaluator counts live leases for that store's declared
projection names by member, then prefers the highest-count member if it
has an eligible route. Ties use registration order, with UUID as the final
tie-break. Without an eligible preference, placement uses the usual load
order. Store affinity takes precedence over a companion preference on the
same target.

The count comes from committed live leases at the start of the pass,
including leases whose tasks have not reached readiness. It does not count
an uncommitted assignment planned by another family in that pass. This
preference fills vacancies; it does not move a healthy durability owner.

### Moving an explicitly opted-in store agent

Call `relocate_for_projection_store` on an existing store-affinity
registration to allow moves when another eligible member has a strictly
higher matching projection count. Equal counts leave the current owner
alone. Configure authenticated routes to both members and an unused
one-shot start registration on the destination. Register
`RelinquishPostgresAgent` with `PostgresStartEndpoint::register_relinquish`
and grant its distinct gRPC permission to authorized callers.

A scheduled pass checks destination availability, asks the source to stop
its exact live generation, and waits for the host's successful join and
conditional release. Neither relinquish nor destination start changes an
operator hold. An acknowledged release lets the pass try to acquire that
exact unowned generation on the destination, under current leadership.
The new run gets a fresh epoch. A timeout, failed join, or changed authority
does not authorize the destination start in that pass. A later pass reads
the database again; an acknowledged release and a destination start are
separate operations. Availability is a preflight, not a reservation.
Factories must stop cooperatively, and the application must keep live
leases renewed through drain. Vacant work can still use ordinary placement
and expiry recovery.

### Commands for the current owner

Use `PostgresAgentPlacement::forward_command` to address an application command
to the incarnation currently running a named agent. Bind the receiver with
`PostgresStartEndpoint::register_commands` and give the command contract its own
gRPC permission. The receiver checks the authenticated sender's live membership
and fences the exact assignment in the same scope as the handler's SQL effects.
An acknowledgment confirms commit. A call with an unconfirmed result is never
redirected or retried automatically.
