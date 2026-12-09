# PostgreSQL cluster membership and singleton agents

`raddle_postgres::cluster` coordinates explicitly registered process incarnations
and bounded, named singleton assignments. It owns no threads, tasks, heartbeat
loops or shutdown signals. Apply the crate's migrations explicitly before
connecting. All participants must use the same PostgreSQL database and namespace.

```rust,no_run
use std::time::Duration;
use raddle_postgres::{Scope, cluster::{AgentSpec, Cluster, ClusterOptions}};

# async fn example(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
let policy = ClusterOptions::new(
    "orders.production",
    &["worker", "observer"],
    vec![
        AgentSpec::new("cleanup", "worker")?,
        AgentSpec::leader("worker")?,
    ],
)?
.with_max_members(64)?
.with_timing(
    Duration::from_secs(60), // membership deadline
    Duration::from_secs(15), // assignment deadline
    Duration::from_secs(5),  // operation/query budget
)?;
let cluster = Cluster::connect(pool.clone(), policy).await?;
let node = cluster.register("orders-node-a", &["worker"]).await?;
cluster.heartbeat(&node).await?;

if let Some(lease) = cluster.acquire(&node, "cleanup").await? {
    let mut scope = Scope::enroll(pool.begin().await?);
    scope.enforce_agent(&cluster, &lease).await?;
    // Application SQL MUST use scope.connection(), not a separate pool connection.
    // Stage messaging effects in this scope too, when needed.
    scope.commit(chrono::Utc::now()).await?;
    cluster.release(&lease).await?;
}

// Call explicitly after joining/draining this process's application work.
cluster.leave(&node).await?;
# Ok(())
# }
```

## Identity, policy and bounds

Each `register` generates a fresh random UUID, returned by `Node::instance()`.
The display label is not identity: restarting with the same label creates a new
incarnation and cannot reuse the prior process's claims. Node and lease handles
have private fields, no public string-based constructors and no deserialization.
Membership/assignment diagnostics cannot be used as ownership capabilities.
These handles are an API misuse boundary, not database authorization: code with
direct SQL write access can bypass coordination. Use trusted application code
and appropriate database privileges.

Members register in serving mode by default. The additive warm-up migration
keeps existing members serving. `register_with_mode` can create a warm-up
incarnation that heartbeats and advertises its configured roles but cannot
own a named assignment, including leadership. Mode is fixed for that
incarnation. Stop and leave before registering as serving for cutover.

Namespaces, roles and ordinary agent names are lowercase ASCII identifiers,
1–64 bytes, starting with a letter and otherwise using letters, digits, `_`, `-`
and `.`. Labels are 1–128 bytes without control characters. Policy has 1–32
allowlisted roles, 1–256 distinct agents and 1–1024 live members (default 128).
Members need at least one allowed role, and only the configured agent role may
acquire that agent. Namespace policy is persisted and conflicting role, agent,
capacity or TTL configuration is rejected, not silently overwritten. Changing
policy requires a coordinated application/database migration; this API does not
provide online policy editing.

Membership and assignment TTLs are integral milliseconds from 1 ms to two hours.
The operation budget is 1 ms–30 s and may differ between processes. Choose TTLs
comfortably above expected scheduling, network and database delays; millisecond
values are validation bounds, not a real-time performance guarantee.

`members(limit)`, `assignments(limit)` and `expire_dead(limit)` are bounded reads
or maintenance calls, not an unbounded cluster scan. Membership pages allow at
most 1024 rows, assignment pages at most 256. By default, registration removes
expired membership rows before checking capacity. Assignment rows are bounded
by the configured set and are never pruned or recreated by this API.

## Database clock, heartbeats and recovery

Membership and lease expiry use PostgreSQL `clock_timestamp()`, including after
waiting for locks. No method accepts a caller wall clock for cluster validity.
Heartbeat updates only an unexpired member; an expired incarnation must register
again. A paused process cannot revive its old node or lease after the deadline.
Unless an agent is paused, either an expired lease or an expired/missing owning
member makes it eligible for takeover. Membership cleanup is not a prerequisite
for takeover.

Every acquisition increments a persisted `bigint` epoch. Release and graceful
leave clear ownership without deleting the agent row or resetting its epoch.
After overflow PostgreSQL rejects the operation rather than wrapping the fence.
Renewal and release require the matching namespace, owner UUID, epoch, live
membership and still-unexpired lease. Renewal does not heartbeat membership;
applications schedule both calls explicitly. A live assignment is not reissued
even to its current owner: retain the lease handle and renew it instead.

`acquire_leadership` acquires the reserved `_leader` named agent defined by
`AgentSpec::leader`. This is database-backed singleton leadership, not a separate
consensus election or a claim of availability without the database.

## Node event history

`Cluster::register` and `Cluster::leave` commit a `Registered` or `Departed`
event with the membership change. `recent_node_events(limit)` returns up to
1,024 events for this coordinator's namespace, newest insertion first.
Each event carries the incarnation UUID, display label, transition, and
PostgreSQL timestamp. The records remain after a membership row is removed.

`Departed` means the application called `leave`; it does not attest that
the process exited. Heartbeats and removal of expired membership do not
write events. The migration does not infer history for existing members.
During a rolling upgrade, older cluster clients still manage membership
but do not write these records. Reads are bounded; this API does not prune
retained history.

## Pausing and resuming a named PostgreSQL agent lease

Use `cluster.pause_agent(&leadership, "cleanup").await?` with the current
leadership lease to pause one configured ordinary agent. The pause is persisted
in the namespace and revokes the current lease without resetting its epoch.
It survives departure, reconnect, and leadership succession. `_leader` cannot
be paused. Other agents remain eligible under their usual rules.

Pause uses the same namespace lock as `Scope::enforce_agent`. It returns
successfully after transactions already holding that fence have finished and
the hold is persisted. The revoked lease cannot fence new transactions, and
eligible nodes receive `None` when they try to acquire the paused agent.
Pause does not stop or await application tasks or external work. Apply the
migrations before using the pause API; older workers that attempt to claim a
paused row receive a PostgreSQL constraint error. Updated workers return `None`.

Use `is_agent_paused` to inspect the persisted state, including after an
ambiguous timeout. `cluster.resume_agent(&leadership, "cleanup").await?` removes
the pause. Normal acquisition issues a new, higher epoch; resume does not start
the agent or restore its previous lease.

## Opt-in stale-node health checks

For a new namespace, add `with_stale_node_policy(stale_after)` to its options.
Every participant must agree on the persisted setting. `stale_after` must be
shorter than the membership TTL, so a slow but still live member can renew.
Create one `cluster.stale_node_observer(&node)?` for each observing node and
retain it across scheduled `observer.tick().await?` calls. The application
schedules those calls and keeps its heartbeat and leadership renewal/acquisition
on their own cadence. The observer must have live membership; it can be a
follower. Drop or restart loses its observations.

A tick uses the PostgreSQL clock to sample up to 1024 stale peers, earliest
membership expiry first. One observation never removes a row. A peer is
eligible for removal only when it is also past its membership deadline and the
same observer saw the same stale heartbeat on its preceding successful tick.
A live observation or changed heartbeat breaks the streak. A peer omitted from
the sample starts over when next observed. Registration still counts only live
members against the capacity budget, but leaves expired rows alone, so a new
process can register even when cleanup is behind. `expire_dead` is unavailable
in these namespaces. Voluntary `leave` continues to remove only its own member.

The namespace transaction that samples and deletes peers also fences
heartbeats, releases, and takeovers. An expired row still recorded as `_leader`
is protected from cleanup, even if its lease is no longer live. Only normal
leadership acquisition by a live, role-eligible node can replace that owner
after failure; ordinary voluntary release or leave may clear a live owner.
Once takeover is committed, the old owner is an ordinary peer, and the existing
streak can qualify it on a later tick. `release` clears the recorded owner and
deadline in the same transaction and retains its epoch. It leaves membership
intact; once that member expires, the observer can remove it without a new
election. Cleanup never rewrites an assignment or its epoch. Leadership
eligibility and takeover timing are unchanged.

### Reference behavior and provider boundary

In Wolverine V6.62.0, the [shared node controller][stale-controller] filters
stale peers out of the assignment grid immediately and applies consecutive
observations (default two) before deleting their rows. A live observation clears
the streak. For a stale peer marked as leader in the snapshot, the controller
checks whether the **observer** holds the provider's leadership lock. Losing or
releasing that lock does not by itself clear the recorded assignment, so a
follower still cannot delete the recorded leader in the gap before election.
On the normal [takeover path][leader-transition], the lock is acquired first
and the recorded assignment is then moved to the new holder. The runtime
schedules health checks and heartbeats separately. [Oracle node
persistence][oracle-nodes] supplies the heartbeat, lock and deletion
primitives and attempts to release the deleted node's inbox and outbox
ownership.

Raddle uses the actual PostgreSQL `_leader` assignment as its deletion guard.
The same assignment row holds the recorded owner, epoch and lease deadline.
Application fencing requires both live membership and an unexpired lease;
cleanup protects the recorded owner even when that fence has lapsed. Raddle
has no separate advisory lock and assignment to reconcile: acquisition moves
the recorded owner and advances the fence in one transaction, and explicit
release clears the owner in one transaction. An early stale observation has
no routing effect. The observer only deletes membership rows. It does not
recover inbox messages, and its PostgreSQL identities are not bound to Oracle
inbox members. Oracle's caller-driven expiry scan and later binding recovery
remain separate.

[stale-controller]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Runtime/Agents/NodeAgentController.HeartBeat.cs#L583-L648
[leader-transition]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Runtime/Agents/NodeAgentController.HeartBeat.cs#L274-L437
[oracle-nodes]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/OracleNodePersistence.cs

## Transaction-held fences

`Scope::enforce_agent` and its alias `validate_lease` verify the capability before
business work and retain database locks until **that same scope** commits or
rolls back. An old owner cannot validate after takeover. A successful validation
can finish its database transaction even if the wall-clock lease expires during
the transaction: takeover waits until the protected transaction ends. This
serializes the database effects before the next epoch's effects; it does not
promise that application code stops running at the deadline.

All membership and agent mutations lock their namespace root before member and
agent rows. A protected scope holds that root, deliberately serializing all its
namespace's agents and temporarily delaying heartbeats. Keep protected work
short and do not call coordinator methods through another connection while
holding a scope's fence. Scoped validation uses `NOWAIT` on the root, so
contending scopes fail with SQLSTATE `55P03` instead of waiting with a reversed
agent or cross-namespace lock order. Namespace tuple-version writes ensure that
an old Repeatable Read/Serializable snapshot fails with `40001` rather than
validating pre-takeover data. Retry the **whole transaction**, never just a
failed statement.

SQLx may finish rolling back a rejected coordinator transaction after its call
returns. Immediate validation can therefore correctly report `55P03` while that
cleanup still holds the namespace lock, even when the capability is also stale.
This remains a failed validation; never continue protected work in that scope.

Failed, timed-out or cancelled validation marks the scope rollback-only. As with
other scope APIs, propagate application errors or call `mark_rollback_only`.
An application must await successful validation before doing protected work.
Using a different SQLx transaction, bypassing the API with direct cluster-table
writes, or performing work before validation is outside this guarantee.

Database fencing does **not** protect arbitrary HTTP calls, file writes, broker
publication or other external actions. Use destination-supported fencing or
idempotency for those effects; a database lease alone cannot retract an action
from a paused old process.

## Deadlines, cancellation and shutdown

Every coordinator operation has a caller-side Tokio deadline, including pool
acquisition. Each transaction sets LOCAL statement, lock and idle-transaction
timeouts to the operation budget; server work remains bounded if the Rust future
is cancelled. Scoped validation leaves these LOCAL deadlines in effect for the
remainder of the protected application transaction. They are per-statement and
idle limits, not a total multi-statement business-transaction deadline; callers
must also bound their entire scope lifetime. Pool/connection startup follows
the application's SQLx pool configuration.

Dropping or cancelling a coordinator call or handle does not stop other members,
release all assignments or shut down application tasks. Dropped in-flight
transactions roll back through SQLx. Cancellation/connection failure around
commit can have an uncertain outcome: reconcile via bounded diagnostics and
retry safe ownership operations; do not assume an external side effect can be
repeated. If a timed-out acquisition committed without returning its handle,
the assignment is recovered through explicit node leave or normal expiry.

For graceful shutdown, stop scheduling this node's agent work, join or roll back
its outstanding scopes, release individual live leases if desired, then call
`leave`. `leave` removes only that node and releases its assignments, retaining
all fencing epochs. Unexpected process exit relies on database rollback plus
membership/lease expiry; it never requires a whole-cluster stop.

## Mode-aware broadcasts

With `raddle-grpc` features `postgres-agent` and `messaging`, an application can
call `raddle_grpc::postgres_agent::broadcast_to_nodes` with its host, message
bus and prepared message context. A Balanced host with explicit authenticated
node routes admits the event on self and live serving peers. A Balanced host
without node routes, Solo, and either serverless mode stay local. With a
matching ServerlessWithOutbox bus, configured local routes are booked in its
bound store for the explicit durability pass. The bus and host modes must match;
MediatorOnly and ProjectionWarmup refuse. Configured local routes use the
supplied trusted origin. Broadcast bypasses the ordinary remote publisher. A
peer's acknowledgment confirms volatile inbox admission, even if no subscriber
handles the event. An unconfirmed peer entry does not trigger an automatic resend.

A transactional `raddle-messaging` handler can prepare a broadcast envelope
in its scoped resources and call `broadcast_to_nodes` from
`ScopedHandler::after_commit`. The hook runs after the root transaction and
confirmed outbox flush succeed. A post-commit error leaves the root committed,
and the root transaction does not replay the broadcast.

## Disposable-database checks

The opt-in `raddle-postgres` integration test target `cluster` uses SQLx-created
isolated databases under `DATABASE_URL`. Run against a disposable PostgreSQL
server whose account may create test databases:

```sh
cargo test -p raddle-postgres --test cluster -- --include-ignored
```

The tests exercise independent connection pools, concurrent singleton and leader
claims, database-clock heartbeat/expiry, takeover, retained epochs, stale-owner
rejection, transaction commit/rollback, snapshot fencing and bounded contention.
The opt-in stale-node checks cover independent observation streaks and renewal.
The leadership lifecycle cases wait on real database-clock deadlines and use
the public APIs to distinguish a held fence, a lapsed but still-recorded owner,
and an owner cleared by explicit release.
An abrupt subprocess-exit check verifies rollback of fenced business work and
restart with a fresh incarnation and higher retained epoch.
Controlled test-only SQL expires rows in each test's own isolated database;
there is no caller-clock override in the production API.
