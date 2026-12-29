# raddle

Typed, bounded local execution for Rust messaging applications. Applications own
their handlers, state, tasks, and shutdown; raddle performs no runtime reflection
or automatic discovery. Requests have one typed result, while named event
subscribers have independent outcomes.

Typed async pipelines add ordered middleware and short-circuit validation.
Explicit cascading replies execute bounded command/event effects only after
parent admission is released. Owned retry decisions require an application
rollback or idempotency assertion; ordinary handlers are never silently replayed.
Typed route tables resolve stable wire contracts only to configured aliases.

Declared request and event families share one typed behavior across explicit
concrete variants, with atomic registration and ordinary bounded execution.
They use native enums/adapters, not reflection or inherited wire contracts.

With the `execution-metrics` feature, call `RuntimeBuilder::with_execution_metrics`
with your OpenTelemetry meter and a stable application name. Each completed
local request invocation records one `raddle.handler.execution.duration` sample
in milliseconds, including handler failures. A handler error also increments
`raddle.handler.execution.failures` once. Both instruments carry `source` and
`message.type` (the registered Rust request type); failures also carry
`exception.type` (the Rust error type). Admission wait, transport status, and
per-request identities do not enter these measurements. Raddle does not install
an exporter. The duration histogram suggests bucket boundaries of 1, 2, 5, 10,
25, 50, 100, 250, 500, 1,000, 2,500, 5,000, 10,000, 30,000 and 60,000 ms.

The local runtime is volatile. Durable execution belongs to the separate
PostgreSQL and SQLite adapters; it is not implied by invoking a local handler.
All crates are independently implemented and MIT licensed.

From the [repository](https://github.com/DeandreT/raddle), run:

```sh
cargo run -p raddle --example local
```

- [Runnable request/event example](https://github.com/DeandreT/raddle/blob/main/crates/core/examples/local.rs)
- [Runnable declared-family example](https://github.com/DeandreT/raddle/blob/main/crates/core/examples/families.rs)
- [Declared message-family contracts](https://github.com/DeandreT/raddle/blob/main/docs/message-families.md)
- [Architecture and execution guarantees](https://github.com/DeandreT/raddle/blob/main/docs/architecture.md)
- [Pipelines, cascades, retry policy, and typed routing](https://github.com/DeandreT/raddle/blob/main/docs/pipelines.md)
- [Durable orchestration](https://github.com/DeandreT/raddle/blob/main/docs/orchestration.md)
- [Workspace overview and contribution guidance](https://github.com/DeandreT/raddle)

Source consumers can select this package through a Git dependency. Pin a commit
when reproducibility matters; do not assume a source version is already released
to a registry.
