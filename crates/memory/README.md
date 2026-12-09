# raddle-memory

Opt-in prototype storage for typed documents and event streams. The disabled
mode refuses to start. Use `Mode::Prototype` and an explicit record capacity
only when process-local storage loss is acceptable.

Documents use `raddle::storage::StorageAction`; `Store` updates an existing row,
and `Upsert` explicitly allows insertion. Tenant, document type and document ID
form the key. Event appends use an expected stream revision, starting at zero;
the entire batch is accepted or refused under the same lock. Each stream has
one event contract, with ordinary `Codecs` upcasting on reads.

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
