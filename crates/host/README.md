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

### Runtime modes

`Host::new` defaults to `RuntimeMode::Balanced`. Use `Host::with_mode` to
choose another policy. `Solo` admits managed messaging without cluster
services. `MediatorOnly` and both serverless modes refuse managed messaging
and cluster services. Application services registered through `Host::service`
can run in any mode.

`HostHandle::run_durability_pass` is available in `ServerlessWithOutbox`.
It runs the explicitly supplied PostgreSQL stores within one shared time
budget without starting a listener or background worker.

### PostgreSQL outgoing recovery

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
