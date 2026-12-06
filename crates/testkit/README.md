# raddle-testkit

For connections that normally open during bus setup, register the adapter with
`BusBuilder::remote_with` and choose `stub_remote_publications` first in the
test profile. Setup then installs the replacement without running the
connection factory. Host listeners and durable outbox senders are configured
through their own APIs.

Deterministic test support for raddle: an explicit manual clock, bounded scripted
transport outcomes, and shared durable-custody checks. It starts no background
tasks and retains acceptance identities rather than message bodies.

Transport scripts distinguish failure before broker acceptance from a lost
confirmation after acceptance. Exhausting a script rejects subsequent sends;
it never silently makes them successful. The shared custody contract checks
deduplication, tenant separation, and immutable-content conflicts.

With `scripted-requests`, pass a `ScriptedTransport` to
`BusBuilder::stub_remote_publications` to keep direct publications at every
configured bus alias in-process. Use `ScriptedRequests` independently for
request/reply. The fixture still owns its listeners and durable senders.

- [Qualification and fuzzing procedures](https://github.com/DeandreT/raddle/blob/main/docs/qualification.md)
- [Clock and fault-script examples](https://github.com/DeandreT/raddle/blob/main/crates/testkit/tests/faults.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
