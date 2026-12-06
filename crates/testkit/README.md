# raddle-testkit

Deterministic test support for raddle: an explicit manual clock, bounded scripted
transport outcomes, and shared durable-custody checks. It starts no background
tasks and retains acceptance identities rather than message bodies.

Transport scripts distinguish failure before broker acceptance from a lost
confirmation after acceptance. Exhausting a script rejects subsequent sends;
it never silently makes them successful. The shared custody contract checks
deduplication, tenant separation, and immutable-content conflicts.

`withhold_replies` wraps a real peer's reply publisher. A test selects which
prepared replies to hold, observes their identities, and explicitly releases
or cancels them. Other replies use the ordinary publisher. This can exercise
the caller's timeout without substituting a response or losing a producer
confirmation. `checkpoint` is the same observation/release mechanism for
other application fixture boundaries.

`inbox::inbox_control` uses that checkpoint to hold one configured inbox
identity at an application adapter. It can temporarily refuse selected
accesses before touching the store while letting other operations continue.

- [Qualification and fuzzing procedures](https://github.com/DeandreT/raddle/blob/main/docs/qualification.md)
- [Clock and fault-script examples](https://github.com/DeandreT/raddle/blob/main/crates/testkit/tests/faults.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
