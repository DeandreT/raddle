# raddle-oracle

Oracle-backed native Raddle inbox and transactional outgoing custody. Build with
Rust 1.95 and a C compiler; at runtime `rust-oracle`/ODPI-C loads the compatible
Oracle Client libraries from the application environment. This crate does not
bundle OCI or use SQLx for Oracle.

1. Create a `Store` for an application schema using a bounded Oracle Net connect
   descriptor. Call `initialize` once in that fresh schema with table creation
   permission. Oracle DDL commits independently of application transactions.
2. Authorize the tenant and resolve the destination in application code. Use
   `DeliveryKey::new` with the native `Envelope::id`, then `Store::admit` and
   await durable custody before acknowledging an upstream delivery. `Duplicate`
   reports pending or handled custody; changed canonical bytes under the same
   key are an error.
3. Use `Store::handle` for one exact pending key. The synchronous handler runs on
   a bounded blocking executor. `Scope` offers business DML/queries with
   data-only `Bind` parameters and outgoing staging on that same session.
   Queries yield owned scalar or tuple values. Returning an error rolls back
   effects and leaves the incoming row pending. Callbacks must avoid external
   effects and autonomous transactions.
4. `Store::outgoing` reads staged bytes by exact key. To publish remotely, apply
   `Store::initialize_outbox` once to the initialized schema, then poll an
   `outbox::OutboxWorker` for each configured tenant and destination.

Keys scope the native UUID to tenant, destination and inbox/outbox lane. Tenant
and destination are binary UTF-8 keys; the UUID uses the native RFC byte order
in `RAW(16)`. BLOBs contain Raddle’s canonical envelope bytes; they are not the
Wolverine serializer or .NET `Guid` wire layout.

The store holds a blocking slot until the Oracle operation finishes, even if the
awaiting future is dropped. Configure connection deadlines and handle `Busy`,
`Locked`, and unknown commit outcomes at the application boundary. Use the same
incoming key to reconcile uncertain handler outcomes.

## Remote outgoing publication

Bind each worker to the tenant's configured `raddle::transport::Transport` and
the exact destination alias staged by the handler. A poll claims one eligible
row for that pair using an Oracle row lock and a database-clock lease, then
commits and releases the session before transport I/O. It uses the persisted
alias and unchanged envelope. The earliest eligible row is preferred within
the pair (readiness, stored time, then UUID), but retry delays and skipped locks
mean there is no strict FIFO guarantee.

Only a transport confirmation removes the row. A refusal (including an
unregistered alias) parks the row for inspection through `Store::outgoing`;
there is no automatic redrive for a refusal. A timeout or uncertain send keeps
the row and makes it eligible after the retry delay. Expired claims can be
reacquired. An old token or expired lease cannot settle a newer claim. If a
confirmation is lost or local settlement fails after acceptance, a later poll
may resend the same UUID. Delivery across Oracle and the remote transport is
not exactly-once.

The reference is Wolverine V6.62.0
([pinned Oracle store](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/OracleMessageStore.Outgoing.cs),
[recovery command](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Persistence/Durability/RecoverOutgoingMessagesCommand.cs),
[durable sending agent](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/Persistence/Durability/DurableSendingAgent.cs)).
Its ordinary recovery reads a destination batch of `AnyNode` rows with no
explicit sort, reassigns survivors to a node, and removes confirmed sends.
This worker uses scoped per-attempt leases in place of node assignment. It
does not implement Wolverine's expiration/discard, dead-letter move, or
background scheduling. Wolverine's
[Oracle queue sender](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/Transport/OracleQueueSender.cs)
can atomically move an outbox row into a queue or scheduled table in the same
database. That separate mode is outside this remote worker.
