# raddle-testkit

Deterministic test support for raddle: an explicit manual clock, bounded scripted
transport outcomes, and shared durable-custody checks. It starts no background
tasks and retains acceptance identities rather than message bodies.

Transport scripts distinguish failure before broker acceptance from a lost
confirmation after acceptance. Exhausting a script rejects subsequent sends;
it never silently makes them successful. The shared custody contract checks
deduplication, tenant separation, and immutable-content conflicts.

Enable `host-fixtures` to run an application-owned host under a test deadline.
`host_fixture::with_host` waits for the caller's explicit readiness check, runs
the case, and joins host shutdown. `wait_for_state` observes a service's
readiness, connection or failure states through its own watch channel.

`host_fixture::DisposableHost` enrolls named, idempotent reset operations for
the disposable stores, tenants and queues a fresh test host owns. Clear them
before starting the fixture. If a provider fails or times out, the error names
the participant; retry with a fresh budget after correcting the failure.
Previously committed clears are not rolled back.

- [Qualification and fuzzing procedures](https://github.com/DeandreT/raddle/blob/main/docs/qualification.md)
- [Clock and fault-script examples](https://github.com/DeandreT/raddle/blob/main/crates/testkit/tests/faults.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
