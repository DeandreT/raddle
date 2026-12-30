# raddle-host

Explicit Tokio application supervision for raddle. Register named service
factories, choose finite restart and shutdown policies, and await `Host::run`.
Services report readiness only after their own dependency checks. PostgreSQL
worker and confirmed outbox helpers use the existing durable execution APIs.

The host starts no task until its run future is polled. A normally returning run
has joined every owned task, including deadline-aborted tasks. Dropping run
aborts tasks but cannot asynchronously join them; always await it for graceful
shutdown. Service code must yield and must not detach its own work.

With `mysql-response-cleanup`, explicitly enroll one migrated MariaDB store
using `MySqlResponseCleanup::new(store, interval, batch_size)` and
`host.service("prune-replies", RestartPolicy::NEVER, move |ctx| cleanup.clone().run(ctx))`.
Each interval removes at most one batch of expired separate claims and replies
across that store's tenants. Size the interval and batch for the expiry rate.
The service reports ready after its first successful delete, including zero
rows. It never enrolls other stores or removes indefinite atomic responses.

For a foreground process, enable the `signals` feature and await
`Host::run_until_signal` at the entry point. Ctrl+C, and SIGTERM on Unix,
request the same bounded shutdown and the call returns after all owned tasks
join. The adapter installs process-wide signal handlers; application setup and
service registration remain explicit.

Use `Host::cron_timer_skip_while_running` for a local timer without a message
store. It waits for the invocation to finish and picks the next cron instant
afterward. Missed ticks are not queued or replayed after restart. The callback
can invoke a typed runtime handler directly and owns its error policy.

`HostHandle::cron_timers()` reports each registered local timer's name,
execution path, owner and cumulative skipped occurrences. Ownership starts
when the task runs and ends when it exits. While an automatic callback runs,
the timer counts each elapsed cron instant, including ticks crossed during
a late wake. It never queues those ticks. Paused time, manual triggers and
time before startup do not add to the count. If the timer observes a change
in pause state, it excludes the interval since its previous observation,
including when a pause and resume happened during one delayed wake.
A direct callback can log a handler error and return to continue on the
next future tick.

`Host::cron_timer_occurrences` passes a `LocalCronOccurrence` to the publisher.
It carries the schedule name, UTC grid or request time, and a manual flag.
Use `deduplication_id()` when forwarding the occurrence. Automatic attempts
share the same ID. Each manual trigger gets a fresh UUID after `:manual:`,
even when two requests have the same timestamp. Clones retain that ID.
The callback owns mapping these values to outgoing application metadata.

`LocalCronRetry::Never` advances after a failed publication, as the date-only
API does. `BeforeNext { retries }` allows that many additional attempts, one
second apart, strictly before the following grid instant. A pause, shutdown
or exhausted calendar ends the retry wait. A manual trigger publishes once
independently and returns its own result. `LocalCronControl::is_paused()` and
`next_due()` report pause state and the next future automatic grid instant;
paused, stopped and exhausted timers have no next firing.

`Host::postgres_startable_cron_timer` registers a Balanced agent on the
ordinary START route. Its callback runs in the same PostgreSQL transaction as
the assignment fence. Loss of that assignment ends the timer; the successor
starts at its next future occurrence. The application supplies the
coordination store and manages membership, renewals, and placement.

To move an existing PostgreSQL `RecurringSchedule::cron(...).prescheduled()`
to a timer, migrate the store and register
`Host::postgres_startable_recurring_timer(cluster, member, agent, key, store, callback)`.
Use a dedicated Balanced agent and the coordinator's pool. Its first successful
START binds the schedule to that namespace and agent. The callback receives
the original occurrence envelope and a fenced SQL scope. Commit happens on
success; a rejected tick rolls back and the loop skips to the next future tick.
External actions are outside the transaction.

The transition withdraws a future booking only while its routes are untouched.
Due or started deliveries remain in ordinary worker custody. If a due booking
needs repair, let the scheduler restore it before requesting START again.
The timer waits on PostgreSQL time and retries brief namespace lock conflicts
before invoking the callback. Keep the ordinary
scheduler running for manual triggers, or use `stage_manual_cron_occurrence`.
Pauses, queued manual IDs and the schedule incarnation survive adoption.
`Store::recurring_state` reports the execution path and next grid instant.
To return to the scheduled path, explicitly replace the definition with
`Scope::update_recurring`; this starts a new incarnation.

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

Use `Host::external_service` for a managed listener or transport whose factory
opens external resources. It follows the same mode and supervision rules as
managed messaging. Before `Host::run`, `suppress_external_startup` excludes
these factories from startup and readiness while ordinary local services still
run. A handle created during wiring can observe that choice through
`external_startup_suppressed`; it does not close application-owned connections.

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

### Hosted PostgreSQL leader-pinned inbox

Configure `AgentSpec::leader(role)` and register the nodes. For a binding that
must run on the elected leader, use `into_exclusive_inbox(tenant, destination)`
followed by `coordinated_at_leader(cluster, node, leadership).await` and register
the same `postgres_exclusive_inbox` service. Stage its deliveries as
`DeliveryKind::LeaderPinnedInbox`. All hosts of the binding must use the same
database, schema and cluster namespace. The store records the namespace for
that tenant and destination.

The application acquires and renews leadership and heartbeats membership.
Give each service a Tokio watch receiver of `Option<Lease>`: publish that
node's actual `_leader` lease to enable it, and publish `None` to put it on
standby. The service checks the lease in PostgreSQL before recovery and again
inside the handler transaction and failure disposition. It does not elect,
observe or remove members, renew the lease, or release it on shutdown. To
transfer leadership, drain or stop the old service as needed and use the
normal cluster APIs to release and acquire leadership. Election and inbox
completion are separate: a newly elected node stays on standby until its
service receives the lease and successfully polls.

Wolverine V6.62.0's [`ListenOnlyAtLeader()`][leader-option] uses a separate
[agent family][leader-agent] assigned to the elected leader. Raddle's
leader-pinned service uses PostgreSQL custody only.

[exclusive-agent]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Runtime/Agents/ExclusiveListenerFamily.cs#L14-L41
[exclusive-poll]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/docs/guide/messaging/exclusive-node-processing.md#inbox-recovery-ownership
[leader-option]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Configuration/ListenerConfiguration.cs#L206-L218
[leader-agent]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Runtime/Agents/LeaderPinnedAgentFamily.cs#L85-L124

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

`PostgresAgentPlacement` evaluates vacancies for a set of these in-process
routes. Schedule `tick` from the application; the elected member places
vacancies. By default it skips held and live assignments, including factories that are
still starting, and prefers eligible members with fewer live assignments.
After the incumbent Host shuts down and its member leaves, the next elected
pass can fill its vacancies through the same fenced START path.

Use `balance_live_agent` on each evaluator to opt an ordinary agent into
joined transfers when a member joins. Register the new route with
`register_route`. A move requires a load difference of at least two, so a
one-unit transfer reduces the imbalance. Pins and capacity admission still
apply. Group, companion and store bindings exclude that agent from ordinary
balancing. The source must join before the destination receives a new fence.

### Moving one listener between live processes

Apply the additive `listener_moves` migration before opting in. On each
participating member, register `Host::postgres_startable_listener`, give
its route to the local `PostgresAgentPlacement`, and call
`enable_listener_handoff(agent)`. Keep running the Host and ticking placement
on both members. Other evaluators need no configuration change.

The elected evaluator can call `direct_listener(&assignment, &destination, ttl)`
with current `Cluster::assignments` and `Cluster::members` observations.
The caller selects the destination. The evaluator offers only an unpinned
ordinary listener whose owner has at least two more live units of work than
the destination, using the same group weights as local balancing. While a
move is pending, another offer from the same source or to the same destination
must wait for a fresh placement decision. Other dispatch continues. A monitored
leader requires a local route to measure that destination; missing readings
block admission. A monitored destination also checks its own capacity.
Allow time for multiple passes and the drain within the database-clock TTL.

The offer reserves no lease. The destination reserves its one-shot START
mailbox, then the source signals only that listener and continues ticking.
Continue renewing the source through admitted work and provider withdrawal.
Only a successful task join permits the destination to consume the plan
and transfer the exact live epoch under the original leadership. The
destination's `relocated` count records a joined transfer and enqueue.
Check service readiness separately: attachment needs an independent
provider grant and a fresh lease check.

Changing a pin revokes the plan even if the pin is later removed. An offer
or reservation for a departed destination can be redirected immediately;
a joined result cannot be redirected this way. Expired plans can be replaced.
Ticks discard obsolete reservations. If a
participant exits, the leader changes, or withdrawal fails, never treat
expiry as a join. A stop already requested cannot be undone. Stop renewing
an exited task; use normal vacancy recovery and a fresh registration after
a consumed START or failed attachment. A closed mailbox releases an undelivered
lease when possible. A lost delivery can leave a lease until expiry. On hard
loss, require independent provider exclusion before intake even after SQL
reassignment. Host service failures retain the normal sibling shutdown policy.

Warm-up members keep their advertised roles and heartbeat, but the evaluator
does not use them for ordinary vacancies or leadership. PostgreSQL also
refuses claims for a warm-up incarnation independently of the evaluator.

Use `PostgresAgentPlacement::prefer_companion` to prefer the live owner of
related work for a vacancy. That owner must still have an eligible START route;
otherwise the evaluator uses the usual load order. Live assignments and holds
stay in place. Configure the same preference on each candidate evaluator.

Register projection names with `register_projection_store` and opt a durability
vacancy in with `prefer_projection_store`. The evaluator counts live leases for
that store, including a factory that has not reported ready. A preferred owner
still needs an eligible START route. Use a stable application-wide store key.

If your projection planner runs first, pass its complete desired assignments to
`tick_with_projection_plan(&[("orders-view", &target)])` instead of `tick`.
Only listed projections count toward store affinity for that pass. This does
not transfer projection leases or change measured load. The next ordinary
`tick` uses live leases again.

Opt a durability agent into live moves with `relocate_for_projection_store`.
Equal affinity leaves the current owner in place. The evaluator reserves an
eligible destination's START route, validates leadership and the current
assignment, then waits for the source Host to join. Only a confirmed join can
transfer the assignment to a new epoch. If the join times out, the source
keeps its assignment and the destination is never queued. Factories are
single-use; register a fresh route when the application needs another move.

`monitor_capacity` adds a load gate to START selection. At the block threshold
a destination stops accepting new assignments until its load reaches the lower
resume threshold. A missing reading is ineligible. The pass reports whether a
vacancy lacks a capable member, measurements, or available capacity. The load
gate does not revoke existing assignments.

Use `shed_overloaded` to opt into bounded joined transfers as well. An
overloaded owner keeps its work unless another eligible route reports load at
or below the resume threshold. The per-owner limit applies on each pass, and a
successor starts only after the previous factory has joined.

For a multi-database event store, use `DatabaseAgentGroup` with the stable
store, physical database and compatible deployment partition. Define one
`AgentSpec::database_group` per partition, then register a normal START factory
on each host capable of running the whole group. The factory owns and joins
all its workers under the one lease; individual workers are not separately
placed. `register_database_group` places larger groups first and counts their
workers when comparing destinations. A measured but overloaded capable node
remains a fallback for a vacant group. The lease fences database work only in
its own database.

For a projection-only rollout, register the member as `MemberMode::Warmup`
and use `Host` in `RuntimeMode::ProjectionWarmup`. Register each view version
with `AgentSpec::projection_view` and advertise its `agent_capability` only on
hosts that run that version. The serving evaluator will queue a warm-up view
only when no live serving member advertises it. Use the normal
`postgres_startable_projection_view` route and the assigned view's fenced
projection API, which advances the version's existing checkpoint without a
messaging scope. Keep membership and the assignment renewed while the work is
active. This mode admits no ordinary hosted messaging, recurring agents or
leadership. Custom application services and direct SQL still follow the
application's own rollout rules.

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

## Run one serverless pass

An application can parse `storage flush` with `StorageFlush::parse` and pass
its own registered `DurabilityStore` slice to `StorageFlush::run`. This calls
`HostHandle::run_durability_pass` once in `ServerlessWithOutbox` mode.
`--max-duration` (`-d`) takes whole seconds, 1–3600, default 30.
`--batch-size` (`-b`) takes items per claim, 1–256, default 100. A pass can
claim multiple batches. Direct callers can use `StorageFlush::default()` or
`StorageFlush::new` with a duration down to one millisecond.

The `storage_flush` example owns a local orders handler and an indexing step.
It requires `RADDLE_ORDERS_MODE=serverless-with-outbox` and
`RADDLE_ORDERS_DATABASE_URL` pointing to a dedicated disposable PostgreSQL
Unix socket database with the store migrations, `fulfilled(id integer primary
key, note text not null)` and `order_index(id integer primary key)` installed.
Use only local `orders` deliveries there. It does not discover handlers or
provision tables.

```text
cargo run -p raddle-host --example storage_flush -- storage flush -d 30 -b 100
```

The command joins the host and closes the pool before printing its ordered
report. Exit 2 means invalid arguments; exit 1 means startup, mode, pass,
deadline or shutdown failure. Skips and remaining work alone are successful.
Processed counts are not delivery confirmations. A later stage failure does
not undo committed jobs, and a timeout does not establish rollback.
