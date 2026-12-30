# raddle-testkit

With `event-model-relays`, `event_model::runtime::relays::describe` compares
`Fold::of::<A>()` declarations with prepared PostgreSQL `EventRelay` instances
and a frozen `MessageBus`. Each row describes a registered decoder target and
its typed mapping result. Aggregate epochs and wire versions are independent.
The report omits tenant and stream IDs and retains rows that look identical
across scopes.

Use `BusBuilder::external_system` to name an existing remote publisher before
freezing the bus. The report includes that name only when the relay output's
exact contract and version have a direct publication route to the same alias.
A relay can stage an outbox delivery by alias without that route; `no_direct_route`
describes the publication plan only. Inspection never runs mappings or
handlers and makes no claim about event production or delivery. The report
is separate from slice JSON and monitor uploads.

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

For a partially implemented aggregate, call `Declaration::missing_aggregate_events`
with the event IDs the application already handles for that slice. For example,
if the aggregate declares `orders.placed` and `orders.paid` and the caller supplies
only `orders.placed`, the result is `["orders.paid"]`. This comparison reads no
files and makes no claim about runtime registration.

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

With `fault-checkpoints`, `withhold_replies` wraps a real peer's reply
publisher. The test can observe selected prepared replies and either release
or cancel them. Other replies go directly to the ordinary publisher.
`checkpoint` provides the same observe-and-release behavior at other
application fixture boundaries; the caller sets the deadline.

`inbox::inbox_control` uses a checkpoint to hold one configured inbox
identity at an application adapter. It can temporarily refuse access for that
identity before touching the store while letting other operations continue.

The opt-in `postgres-observations` feature provides `cluster::ClusterTrace`.
Use it with the test's existing `raddle_postgres::Cluster` to record bounded,
ordered leadership and assignment observations, including mismatches and
deadline failures. A test runner can attach `transcript()` to a failed case.
The test owns its PostgreSQL fixture and registers its named services through
the ordinary Host API.

Enable `host-fixtures` to run an application-owned host under a test deadline.
`host_fixture::with_host` waits for the caller's explicit readiness check, runs
the case, and joins host shutdown. `wait_for_state` observes a service's
readiness, connection or failure states through its own watch channel.

`host_fixture::DisposableHost` enrolls named, idempotent reset operations for
the disposable stores, tenants and queues a fresh test host owns. Clear them
before starting the fixture. If a provider fails or times out, the error names
the participant; retry with a fresh budget after correcting the failure.
Previously committed clears are not rolled back.

With `scripted-requests`, pass a `ScriptedTransport` to
`BusBuilder::stub_remote_publications` to keep direct publications at every
configured bus alias in-process. Use `ScriptedRequests` independently for
request/reply. The fixture still owns its listeners and durable senders.

Use `BusBuilder::remote_with` if a publication adapter opens a connection
during setup. It validates the alias before connecting and skips the factory
when a publication stub is installed.

With the `event-model` feature, `event_model::reconcile` checks a Rust
specification manifest against declared slices and their expected specification
IDs. Use the returned issues to fail a test or serialize diagnostics for tooling.
For an offline view that includes runtime roles, pass the complete model and
manifest to `event_model::runtime::describe_with_specifications`. Its module
filter selects runtime rows while diagnostics cover the full manifest. Each
row lists only unambiguous IDs bound to that exact slice. `describe` and the
monitor example retain their existing JSON format.

With the `scenarios` feature, `scenario::run` applies one deadline to Given,
When, and Then. The application owns the fixture and assertions; independent
failed checks are returned together. `Checks::keys` compares key counts and
`Checks::refused` can match a typed failure. Handlers can append structured
diagnostics to a `scenario::CaseEvents` collector owned by the current case.

`projection::wait_for_checkpoints` can observe named, committed revisions
through application-supplied read-only probes. It reports checkpoints that did
not catch up and skips zero-revision targets.

The opt-in `tracked-http` feature runs a caller-supplied HTTP request inside a
dedicated bus tracking session. `http::track_call` gives the request and local
delivery wait separate deadlines and reports the HTTP response, delivery
result, and bounded history together. The caller owns the HTTP client and
server, and can use an application correlation ID to identify its messages
in the history.

Use `http::track_call_with` with an explicit tracking session to wait for a
selected correlation and activity at an enrolled bus. The request and
condition share one deadline, and a returned HTTP response survives a
later condition failure. A direct publisher acknowledgement is evidence
of transport custody, independent of downstream handling.

`transaction::TransactionProbe` records application-owned test sessions and
their staged writes. It can confirm a commit, refuse it before applying writes,
or simulate an applied commit whose confirmation was lost. An uncommitted
session records rollback when dropped.

Use `fixture::HandlerSelection` to include or disable exact Rust message types
before building a test runtime or bus. `fixture::child_message` builds correlated
typed data to submit through the application's own entry points. Configure
`AttemptScript` per message or delivery identity to inject handler results and
compare observed attempts with native tracking and durable records.

- [Qualification and fuzzing procedures](https://github.com/DeandreT/raddle/blob/main/docs/qualification.md)
- [Clock and fault-script examples](https://github.com/DeandreT/raddle/blob/main/crates/testkit/tests/faults.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
