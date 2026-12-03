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
4. `Store::outgoing` reads staged bytes by exact key. Publication and settlement
   of outgoing work are separate from staging.

Keys scope the native UUID to tenant, destination and inbox/outbox lane. Tenant
and destination are binary UTF-8 keys; the UUID uses the native RFC byte order
in `RAW(16)`. BLOBs contain Raddle’s canonical envelope bytes; they are not the
Wolverine serializer or .NET `Guid` wire layout.

The store holds a blocking slot until the Oracle operation finishes, even if the
awaiting future is dropped. Configure connection deadlines and handle `Busy`,
`Locked`, and unknown commit outcomes at the application boundary. Use the same
incoming key to reconcile uncertain outcomes. The store starts no background
workers.

## Same-schema Oracle queues

For explicit native delivery, call `Store::initialize_native_queue` after
`Store::initialize`, then bind a trusted tenant and destination using
`Store::native_queue`. Pass that handle to `Scope::stage_native_outgoing` in the
source handler. The handle must come from the same `Store` instance or a clone
and match the incoming tenant. Header values cannot route a delivery.

1. `NativeQueue::handoff_once` commits the transition from staged sender custody
   to ready queue custody. `NativeQueue::receive_once` cannot take a staged row.
2. `NativeQueue::receive_once` removes a ready row and durably admits the exact
   UUID and wire bytes to the receiver's inbox in one transaction. An identical
   existing inbox row satisfies delivery. A byte conflict retains both records,
   parks the queue row, and returns `ReceiveOutcome::Conflicted` with the exact
   key. Subsequent polls skip the parked row so later work in that binding can
   proceed. `NativeQueue::state` reports `Conflicted` and
   `NativeQueue::conflicted` reads the retained envelope for application
   reconciliation. There is no automatic redrive or overwrite.
3. The caller uses the key from `ReceiveOutcome::Admitted` with `Store::handle`
   in a separate transaction. If a move's commit outcome is unknown, inspect
   native queue and inbox custody by the original identity.

The two moves use Oracle `FOR UPDATE SKIP LOCKED` and process one row per call,
oldest unlocked first within the configured binding. Neither calls a remote
transport. The staged and ready phases share a native table; existing remote
outbox rows are never auto-adopted. The inbox is still Raddle's ordinary
durable inbox.

Oracle rolls back a uniqueness violation at the statement level. If a native
stager sees a duplicate but the ready row moves before the follow-up read, the
stager checks the exact inbox key and accepts only byte-identical custody.

This models the **ordinary durable Oracle queue** in Wolverine V6.62.0.
[`ToOracleQueue`/`ListenToOracleQueue`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/OracleConfigurationExtensions.cs)
register the Oracle transport, which requires an Oracle message store.
[`OracleQueueSender`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/Transport/OracleQueueSender.cs)
commits outgoing-to-queue together, and
[`OracleQueueListener.TryPopDurablyAsync`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Persistence/Oracle/Wolverine.Oracle/Transport/OracleQueueListener.cs)
has a second commit for queue-to-incoming. There is no single transaction
from original outbox to receiver inbox. The pinned listener deduplicates by
message ID and receiving address; the native queue also compares bytes and
parks conflicts so both records survive. This implementation covers immediate
staged delivery within one schema; scheduled queues, direct sends without
staging, buffered endpoints, and cross-database routing are separate paths.
