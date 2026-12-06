# raddle-testkit

With `event-model-monitor`, `event_model::monitor::publish` sends the native
JSON produced by `event_model::runtime::describe` to an explicit HTTP(S) URL
using PUT. The caller sets the timeout and receives a typed error on failure;
redirects are not followed. The report uses Raddle's native format.

The `inspect_event_model` example uses the same prepared runtime for
`describe [MODULE]` (JSON on stdout) and `publish URL [MODULE]` (explicit PUT).
A monitor rejection exits with status 1 without printing its response body.

With the `event-model` feature, `event_model::scaffold::write_missing` writes
Rust command, query, automation and aggregate skeletons into a selected
directory. Pass the IDs of slices that the application already implements, and
declare each remaining slice's shape explicitly. It reports unknown triggers
and duplicate IDs, and never replaces existing files. The generated functions
return `Unimplemented`; the application owns their behavior and registration.

`event_model::runtime::describe` compares declared slices with
`Registered::command`, `Registered::query`, and `Registered::subscriber`
observations of the actual local runtime. It keeps both views, exposes module
and contract differences as serializable results, and never executes handlers
or infers erased events.

Deterministic test support for raddle: an explicit manual clock, bounded scripted
transport outcomes, and shared durable-custody checks. It starts no background
tasks and retains acceptance identities rather than message bodies.

Transport scripts distinguish failure before broker acceptance from a lost
confirmation after acceptance. Exhausting a script rejects subsequent sends;
it never silently makes them successful. The shared custody contract checks
deduplication, tenant separation, and immutable-content conflicts.

With the `event-model` feature, `event_model::reconcile` checks a Rust
specification manifest against declared slices and their expected specification
IDs. Use the returned issues to fail a test or serialize diagnostics for tooling.

- [Qualification and fuzzing procedures](https://github.com/DeandreT/raddle/blob/main/docs/qualification.md)
- [Clock and fault-script examples](https://github.com/DeandreT/raddle/blob/main/crates/testkit/tests/faults.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
