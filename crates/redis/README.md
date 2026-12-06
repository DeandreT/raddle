# raddle-redis

Redis Streams publishing, fenced receipt settlement and explicit scheduling.
XADD acceptance does not imply replica acknowledgement, disk fsync or completed
business handling. Startup durability checks enforce the selected broker policy.

Native settlement checks consumer identity and delivery generation atomically.
Invalid messages retain their receipts; applications must handle or quarantine
them before acknowledging custody. Delayed scheduling and release are caller-owned
passes, not hidden background workers. Redis scripts do not roll back earlier
writes when a later command fails, so partial-state and corrected retries matter.

See the repository's [streaming transport guide](../../docs/native-streams.md)
for durability, scheduling format, ownership, lease and interoperability limits.

## Typed saga persistence

Use `SagaStore::<State, Id>::from_connection` to explicitly select Redis for
one serializable state type. Provide an application-owned multiplexer and a
stable key function for the optional trusted tenant and business identity. The
key layout must distinguish the mapped types and tenant scopes you want isolated.
Use the same layout and selected Redis database on all clients sharing state.

`create` starts a saga at revision 1 and refuses an existing identity. `load`
returns the typed state and revision in a single snapshot, or `None` when absent.
Edit the loaded state with `state_mut` and commit it with `save`. A save updates
only the matching revision. `complete` deletes only the matching snapshot and
succeeds if the saga is already absent. Neither operation can recreate a
deleted saga. If the application explicitly creates that identity again, an
old handle cannot modify the replacement. Reload before retrying a transition
after a revision conflict or a Redis reply of uncertain outcome. Timing out or
dropping the future does not cancel a write Redis has already received.

The application configures Redis persistence and eviction and owns the JSON
state schema. This API covers saga state only: it has no generic document,
expiry, query, or transaction API. Saving or completing a saga does not
acknowledge a Redis Streams delivery or commit an inbox, outbox or external effect.
