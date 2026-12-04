# raddle-host

Explicit Tokio application supervision for raddle. Register named service
factories, choose finite restart and shutdown policies, and await `Host::run`.
Services report readiness only after their own dependency checks. PostgreSQL
worker and confirmed outbox helpers use the existing durable execution APIs.

The host starts no task until its run future is polled. A normally returning run
has joined every owned task, including deadline-aborted tasks. Dropping run
aborts tasks but cannot asynchronously join them; always await it for graceful
shutdown. Service code must yield and must not detach its own work.

### MySQL HTTP response cleanup

With `mysql-response-cleanup` enabled, authorize a specific migrated MySQL
`Store` by registering `mysql_response_cleanup` as a named `Host::service`.
For example, after creating the store and applying its migrations:

```rust,ignore
let settings = raddle_host::MySqlResponseCleanup::default();
host.service("orders-response-cleanup", raddle_host::RestartPolicy::NEVER, move |context| {
    let store = store.clone();
    async move { raddle_host::mysql_response_cleanup(&store, settings, context).await }
})?;
```

The application starts `Host::run` and requests shutdown through its handle,
then awaits the run before closing the pool. Enroll each intended store
separately. Enrollment authorizes removal of expired answered and unanswered
HTTP response claims across that store's tenants. Rows with no deadline and
stores that were not enrolled are outside the service's scope.

The default cadence is five minutes, with up to 1,000 rows per transaction.
The first pass waits one interval. Each pass repeats independently committed
batches until a short batch, using database UTC for each batch. The next
interval starts after the pass finishes. Shutdown is checked between batches;
the host still enforces its configured grace period. Readiness follows a
successful batch. The endpoint's claim retention is configured separately.

See [application hosting](https://github.com/DeandreT/raddle/blob/main/docs/hosting.md) and the
[PostgreSQL example](examples/postgres_host.rs). MIT licensed.
