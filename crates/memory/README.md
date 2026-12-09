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

Register saga commands with `raddle::RuntimeBuilder::handle` and capture a clone
of the opted-in store. The start handler calls `Store::start_saga` with the
authorized tenant, business correlation key and typed initial state. Subsequent
handlers call `Store::handle_saga` with the same tenant, key and state type.
The transition updates the state with `state_mut()` or removes it with
`finish()`. Missing state refuses the transition, and a failed decision or a
conflicting write does not commit. Saga state uses the document key space and
shares the record budget with documents and events.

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
