# raddle-memory

Opt-in prototype storage for typed documents, event streams and sagas. At startup,
pass `Mode::Prototype`, a `PrototypePolicy` with the application's declared
`Deployment`, and a record capacity to `Store::open`. `Deployment::Production`
refuses by default. Call `PrototypePolicy::allow_volatile_in_production` only
when production policy explicitly accepts losing all state on exit.
`Mode::Disabled` refuses even with that permission. Register the provider only
after the store opens successfully.

Documents use `raddle::storage::StorageAction`; `Store` updates an existing row,
and `Upsert` explicitly allows insertion. Tenant, document type and document ID
form the key. Event appends use an expected stream revision, starting at zero;
the entire batch is accepted or refused under the same lock. Each stream has
one event contract, with ordinary `Codecs` upcasting on reads.

For handlers that only decide saga state, register the same application
functions with `register_saga_start` and `register_saga_handler` on the memory
store or the SQLite and PostgreSQL workers. A start takes a typed message and
returns `Result<State, SagaRejected>`; an update takes a typed message and
`&mut State` and returns `Result<SagaOutcome, SagaRejected>`. Select the business
key from the message; on memory, invoke `SagaRequest::new(authorized_tenant,
message)` through the local runtime. SQL workers use the inbox's tenant.
Keep external effects out of these state-only functions.

Each backend retains its own lifecycle: memory reports missing state, SQLite
rejects a missing saga command, and PostgreSQL acknowledges missing or completed
sagas without running the handler. Memory and SQLite remove completed state;
PostgreSQL retains a tombstone. A rejected transition does not save state.

For direct prototype operations, `Store::start_saga` and `Store::handle_saga`
accept the authorized tenant and business key. A conflicting write does not
commit. Saga state shares the document key space and record budget.

Clones share the same in-process state. Opening another instance starts empty.
This profile supplies no durable inbox/outbox, saga scheduling or distributed
transactions.

An application can register a prototype alongside real stores in
`raddle::storage::ProviderMap`. Resolve the document type and authorized tenant
before opening a unit of work. Exact tenant mappings take precedence over
shared mappings for the type; when multiple providers match, name one
explicitly. The selected backend owns its write boundaries: prototype calls
commit individually, and a read followed by a write does not lock the record
across both calls.
