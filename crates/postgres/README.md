# raddle-postgres

## Terminal handler notifications

Register an ordinary local worker handler with
`Worker::handle_with_faults(subscription, codecs, fault_destination, handler)`
to opt into a native `HandlerFault`. Return a `FaultFailure` with an explicit
retry or rejection disposition. A rejection, or a typed retry that exhausts
the attempt budget, first follows ordinary rollback and dead-letter settlement.
The worker then attempts to stage one fault to the configured remote outbox
alias in a separate transaction. Use `OutboxWorker` with a confirmed transport
to deliver faults.

The fault carries the decoded original message, concrete Rust error type,
attempt count, original identity and contract, and persisted tenant and source.
The outgoing envelope correlates to the original and carries `fault-auto-published`.
Exception messages, stack traces and original headers are omitted. Only enable
this on routes authorized to receive the original application payload.

Fault staging is best-effort. A failure or unconfirmed commit is logged and
cannot undo the dead letter. Nonterminal retries, decoding and transport
failures, and handler timeouts do not generate a notification. The fault
contract itself cannot opt into fault publication.

SQLx PostgreSQL persistence for raddle: transactional inbox/outbox, independently
retried subscribers, scheduling, fenced claims, audited replay, versioned sagas,
and durable request/reply. Application writes and messaging effects share the
same actual SQLx transaction.

Workers and migrations are explicit. Confirmed remote publication remains
at-least-once: a crash after broker acceptance can cause republishing, so consumers
must be idempotent. PostgreSQL 14 or later is the supported database baseline.

The [durable example](https://github.com/DeandreT/raddle/blob/main/crates/postgres/examples/postgres_durable.rs)
stages a purchase, commits its business row and completed saga together, and
processes a durable receipt. Repeating it retains the original effects. It
requires an **isolated example database**, since workers claim from that database
and the example creates its own application table.

Set `DATABASE_URL` securely and `RADDLE_EXAMPLE_CONFIRM=isolated`, then run from
the repository checkout:

```sh
cargo run -p raddle-postgres --example postgres_durable
```

- [Transactions, workers, retention, and qualification](https://github.com/DeandreT/raddle/blob/main/docs/postgres.md)
- [Saga and conversation contracts](https://github.com/DeandreT/raddle/blob/main/docs/orchestration.md)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
