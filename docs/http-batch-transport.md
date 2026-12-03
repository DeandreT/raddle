# Native HTTP batch transport

`raddle_axum::transport::BatchIngress` mounts
`POST /_raddle/batch/{queue}` for native Raddle peer delivery. Merge its router
into your application and configure each allowed queue with a PostgreSQL
`Store`, an application authorization rule, and typed contract registrations.
This is separate from application endpoints, streaming responses, and inline
request/reply.

```rust
let mut orders = BatchQueue::new(store, |principal| {
    principal.subject() == "verified-orders-publisher"
});
orders.allow::<OrderPlaced>()?;
let mut ingress = BatchIngress::new(authenticator);
ingress.queue("orders", orders)?;
let app = existing_router.merge(ingress.build()?);
```

The authenticator receives only a single bounded initial bearer header and must
verify it. The resulting principal must have `Permission::Invoke` and pass the
exact queue's authorization rule. PostgreSQL custody uses the verified tenant
and subject; caller headers and envelope metadata never override them. Use TLS
where the listener crosses a trust boundary. Register a durable receiver for
the same destination name so workers claim the accepted jobs.

## Wire and receipt contract

Use `Content-Type: application/vnd.raddle.envelope-batch` and `encode_batch`.
Do not send a `Content-Encoding` header.
The body is a sequence of unsigned 32-bit big-endian lengths followed by
canonical Raddle envelope JSON bytes. The original message identity and
envelope are retained for retries. A batch contains 1–64 members, at most 1 MiB
per accepted envelope and 4 MiB total. Bad framing refuses the whole body before
any custody. A well-framed member with an invalid envelope, unsupported
contract/version, invalid typed body, or conflicting identity is rejected
individually.

`BatchReceipts.members` returns exactly one entry per input member in the same
order. The receiver processes commits sequentially within a request. HTTP batch
intake does not order concurrent requests or promise business-handler execution
order.

The response also includes `message_ids` in the same order. A well-formed
envelope gets its original UUID; an unreadable envelope or an unread timeout
suffix has `null`. Existing clients can continue to read `members` alone.

- `accepted`: the member's PostgreSQL transaction committed, or identical
  custody already existed. This confirms custody, not business execution.
- `retry`: custody was not confirmed. Retry this member with the original
  envelope and identity; commit may have succeeded if the response was lost.
- `rejected`: the member failed permanent validation and should not be retried
  unchanged.

HTTP `200` means all members were accepted; `503` means at least one member
requires retry; `422` means at least one was rejected with no retryable members.
Inspect the JSON receipts on `503` and `422`; already accepted siblings do not
need replay. Authentication, permission, body and framing failures return the
ordinary bounded HTTP error body instead of member receipts. Cancellation or a
lost response never confirms an otherwise unreported member. Admission is
immediate and bounded; a whole-batch deadline includes body read and custody.

## Sending batches

Enable `raddle-axum/transport-client` and configure a `TransportClient` with
explicit aliases and `BatchEndpoint` values. An endpoint uses an HTTP(S) origin,
a registered queue and a bearer bound to an explicit tenant by the peer's
verifier. The client uses ordinary HTTP and refuses redirects.
`Transport::publish_scoped` requires that exact trusted tenant before any
network I/O. The `MessageBus` checks every remote binding before taking local
or remote custody; outbox workers use the tenant of the persisted row. Calls
through legacy `Transport::publish` have no tenant and are refused.

Use `send_batch(alias, &envelopes)` for finite batches with unique identity IDs.
This explicit application-owned API sends under the alias's configured
credential; authorize the chosen alias before calling it.
Each `BatchReport` entry retains the original envelope and validates the
receiver's receipt order and ID. Missing, mismatched, or unreadable receipts
never confirm custody. To retry, call `send_batch(alias, report.retryable())`
only when that iterator is nonempty. Confirmed and permanently rejected members
are excluded; this reuses the original envelopes and IDs. No implicit repeat is
performed by the HTTP client.

### Host-owned outgoing batches

For ordinary bus publications, opt in per alias with
`TransportClient::buffered(alias, BufferedBatchSettings { capacity, max_members, linger })`.
Register the returned transport with `BusBuilder::remote(alias, transport)` and
attach the returned runner to the application's `Host`. Concurrent sends to
that route can share one POST without the caller building an envelope list.
Each runner is bound to one alias and credential; the bus still checks the
trusted tenant before admission and the transport checks it again.

The bounded sender flushes when it reaches the configured member count, when
the collection window elapses, or before crossing the body limit or repeating
an identity in a request. Each send still waits for its own custody receipt;
the outgoing buffer does not acknowledge acceptance to the caller, and peer
custody does not wait for handler execution. A full or stopped buffer, an
uncertain receipt, or an expired client deadline returns a transient failure.
A caller that stops waiting after admission may still have its original
envelope delivered; retry uncertain sends with the same identity. The runner
does not retry automatically. Cooperative shutdown closes admission and drains
within the host's grace period; the outgoing buffer is not durable.

This implements the native durable batch-receive and acknowledgment behavior
from Wolverine **V6.62.0** (`3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e`).
Its binary encoding and legacy aggregate receipt are not Raddle's wire format.
The [inline invoke route](http-inline-invoke.md), interoperable encodings, and
arbitrary HTTP streaming have independent contracts.
