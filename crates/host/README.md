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

### Reconciling a surplus local copy

Create a reconciler with `PostgresAgentHandle::reconciler` and retain it across
application-scheduled ticks. It compares one actual local task against its
namespace's assignment. Three consecutive observations of the same live peer
epoch newer than the local lease request cooperative stop of the old local
copy. A different peer epoch starts a new streak at one. A missing or
nonmatching assignment, a failed read, or an inactive local task clears the
streak. The tick confirms the stop only after the host joins the task. If
confirmation times out, tick again to wait for the same stop.

The peer already owns the lease, so reconciliation stops only the old task
and leaves the peer's assignment intact. It needs no leadership lease and
does not persist an operator hold. This surplus check does not start tasks or
inspect or signal a remote supervisor. `is_running` samples the local
application future, independently of readiness and database ownership.

### Reconciling a missing local task

`Host::postgres_reconciled_agent` opts a registration into retaining its factory
after a successful task exit. Call `tick_missing` at the application's chosen
cadence. It starts from a missing task whose original local authority is still
live. Three consecutive observations queue one new run; the host validates
the lease again before calling the factory. A queued start is not a running or
ready task. Use `is_running` or the host's readiness to observe those states.

The same lease must still own the name. Pause, release, expiry, or peer
takeover prevents a restart under the old lease. Operator resume does not
restart it; acquire and register the fresh lease separately. Unlike the surplus
check (`tick`), which stops an old task after a peer takes ownership,
`tick_missing` starts a new run under the same local lease. Task errors and
panics still follow the host's ordinary failure policy; reconciliation does
not consume retry attempts or replace that policy. This check does not repair
a lost assignment row. One registration permits up to 255 runs.

### Repairing a lost placement

For an opt-in `Host::postgres_reconciled_agent`, schedule
`tick_lost_assignment` to check a still-running task whose placement row has
vanished. After three observations with the same current durable authority,
the supervisor asks that run to stop and waits for it to exit. It then
rechecks eligibility and conditionally restores the placement with a higher
epoch before starting the retained factory. A queued request does not confirm
repair or readiness. The old fence remains stale.

An existing placement, operator hold, or expired authority prevents repair.
Use `running_generation` to obtain a handle for the replacement if you need
to pause it and confirm its exit; a handle for the old lease cannot pause it.
