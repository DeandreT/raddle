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

### Owner-addressed stop over gRPC

With `postgres-agent-grpc`, the application can expose a single
`StopPausedPostgresAgent` contract on an existing authenticated `GrpcBuilder`.
On the owner, call `PostgresAgentHandle::register_stop_rpc` before building
the typed runtime, then expose that contract with a dedicated permission.
Map the verified principal's tenant to the PostgreSQL cluster namespace.
Each stop runtime binds one registration. Configure the caller's authenticated
gRPC channel explicitly for the observed assignment's node incarnation.
No control address is discovered from the database.

The initiator constructs `RemotePostgresAgent` from that assignment and
channel and calls `pause` with the current leadership lease for that
namespace. It persists the hold before sending the command. The owner's
authenticated handler requires its configured permission and checks the
namespace, target incarnation, agent name and held epoch. It replies
successfully only after its own supervisor joins the task's successful exit.
The caller rechecks that epoch before accepting success. The wire command
cannot create or lift a hold or control a different registration.

An unreachable endpoint, timed-out or lost response, or failed task is
unconfirmed. A persisted hold remains in effect. Retry with the original
assignment and route while that epoch remains held; resume separately once
the prior task has stopped. Endpoint authentication, credential provisioning,
listener lifecycle and route configuration belong to the application.

This is an application-configured native gRPC route. Wolverine's default
Balanced transport uses `dbcontrol://` node endpoints; this service does not
discover those endpoints or speak that protocol.
