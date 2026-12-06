# raddle-testkit

Deterministic test support for raddle: an explicit manual clock, bounded scripted
transport outcomes, and shared durable-custody checks. It starts no background
tasks and retains acceptance identities rather than message bodies.

Transport scripts distinguish failure before broker acceptance from a lost
confirmation after acceptance. Exhausting a script rejects subsequent sends;
it never silently makes them successful. The shared custody contract checks
deduplication, tenant separation, and immutable-content conflicts.

The opt-in `tracked-http` feature runs a caller-supplied HTTP request inside a
dedicated bus tracking session. `http::track_call` gives the request and local
delivery wait separate deadlines and reports the HTTP response, delivery
result, and bounded history together. The caller owns the HTTP client and
server, and can use an application correlation ID to identify its messages
in the history.

`http::track_call_with` retains the response and evaluates an explicit
completion condition on a caller-configured session. The condition can select
correlated handler results on enrolled buses and check committed application
state with its remaining time budget.

With the `event-model` feature, `event_model::reconcile` checks a Rust
specification manifest against declared slices and their expected specification
IDs. Use the returned issues to fail a test or serialize diagnostics for tooling.

With the `scenarios` feature, `scenario::run` applies one deadline to Given,
When, and Then. The application owns the fixture and assertions; independent
failed checks are returned together.
`projection::wait_for_checkpoints` can observe named, committed revisions
through application-supplied read-only probes. It reports checkpoints that did
not catch up and skips zero-revision targets.

- [Qualification and fuzzing procedures](https://github.com/DeandreT/raddle/blob/main/docs/qualification.md)
- [Clock and fault-script examples](https://github.com/DeandreT/raddle/blob/main/crates/testkit/tests/faults.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
