# raddle-sqlite

Single-node durable messaging for raddle using SQLx and SQLite. Local work,
transactional fan-out, outbox publication, retries, scheduling, and audited replay
share application-owned transactions. The built-in store uses WAL and full
synchronization on a local filesystem.

SQLite has one active writer. Keep general transactional handlers short and
free of network effects; use PostgreSQL when parallel writers or persisted
sagas/conversations are needed.

## Durable model callouts

Enable the `model-callouts` feature to queue one-shot model calls. Build a
`callouts::ModelCallout::ask::<Answer>(prompt)` for a structured answer
(`WireMessage + schemars::JsonSchema`), or `ModelCallout::ask_text(prompt)` for
a `ModelTextResult`. `with_context(&snapshot)` serializes context immediately.
Encode the callout as an ordinary `Envelope` and stage it with
`Scope::stage` and `ModelCallout::delivery(now)`. The delivery uses the durable
local `llm-callouts` queue. A producer can stage the callout in the same commit
as its own application changes.

At worker startup, use `CalloutHandler::new(provider, defaults)`, configure
`route::<Answer>("answer-subscription")` and/or `route_text("text-subscription")`,
then `register(&mut worker)`. Registration associates the exact answer contract
and version with a schema and a local destination. Results go to
ordinary registered handlers on those destinations. There is no reply waiter.

The callout body retains the prompt, JSON context, tag, per-call options, and
expected answer contract/version. Provider, default model/instructions, schema,
and answer destinations come from worker configuration at execution. A model ID
override stays on the same provider. The result uses the callout's trusted job
tenant and correlation (or the callout ID if absent), with the callout ID as its
cause. Text results also include the original callout body.

The worker commits the result delivery and completes the callout together.
The provider deadline defaults to two minutes and can be lowered or raised
with `with_provider_timeout`; the worker deadline still applies. An optional
`with_prompt_limit` rejects the composed user prompt before invoking the
provider. It counts UTF-16 code units including serialized context.
Providers that report usage can implement `complete_with_usage`. Supply the
same `TokenBudget` to this process's callout handlers to refuse new calls
after reported usage reaches its limit. Missing usage is not estimated, and
already-running calls can exceed the remaining allowance.
With the separate `model-callout-metrics` feature, pass a meter to
`with_usage_metrics` to export reported input, output, and total token
counters. They are labeled by callout tag and reported model ID, including
usage from replies that fail schema binding. Missing usage is not estimated.
Choose tags appropriate for a metric label.
Provider errors and timeouts follow the existing SQLite retry policy unless
`with_provider_retry_cooldown` supplies a fixed delay. Delivery attempt and
expiry limits still apply. An unregistered response type or malformed
structured answer dead-letters without a result. A provider request is an
external effect: if execution times out or fails before commit, a retry can
call the provider again. The
producer's transaction has already committed, but the worker holds SQLite's
single writer while it awaits the provider. Configure a bounded worker timeout
and use a provider that yields cooperatively and does not re-enter that store.
`callouts::testing::ScriptedProvider` supplies FIFO answers or failures for
tests without replacing the worker or store.

For concurrent model I/O, configure a separate
`CalloutHandler::hosted(store, concurrency, idle)` and drive
`CalloutReceiver::run(context.cancelled())` as a host service. Register result
handlers on ordinary workers. Each hosted lane claims one request, releases
the SQLite writer during the provider call, and reacquires a fenced execution
transaction to write the answer and settle that claim together. Other durable
work can proceed during provider I/O. Work beyond the receiver's concurrency
limit remains on the durable queue. Use only one receiver for a process-wide
limit; multiple receivers and the ordinary callout registration have independent
admission. Shutdown can leave claims awaiting lease recovery. A new owner may
invoke the provider again, but a stale completion cannot commit an answer.

## Durable messaging example

The [durable example](https://github.com/DeandreT/raddle/blob/main/crates/sqlite/examples/sqlite_durable.rs)
commits a credit, closes and reopens the database, then applies the credit once.
Run it against a dedicated example file from the repository checkout:

```sh
cargo run -p raddle-sqlite --example sqlite_durable -- /path/to/example.sqlite
```

Repeat the command with the same file: the balance remains 25 and the second run
reports `processed=false`. The example's fixed message identity and routing
snapshot deliberately model redelivery; do not reuse them for different input.

- [Backend guarantees and qualification](https://github.com/DeandreT/raddle/blob/main/docs/adapters.md)
- [Staging, destination admission and lease boundaries](https://github.com/DeandreT/raddle/blob/main/docs/sqlite-custody.md)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
