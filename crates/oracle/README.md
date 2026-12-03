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
incoming key to reconcile uncertain outcomes. This slice does not run polling,
retry, expiry, lease recovery, or outgoing transport workers.
