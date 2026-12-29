# raddle-pubsub

Pull typed JSON from an existing Google Pub/Sub subscription and acknowledge it
after PostgreSQL has accepted a local durable job. Enable the crate in the
consumer application and provision the existing `raddle_postgres::Store` schema.

```rust,ignore
let channel = Endpoint::from_static("https://pubsub.googleapis.com")
    .tls_config(ClientTlsConfig::new().with_webpki_roots())?
    .connect()
    .await?;
let mut subscriber = Subscriber::<OrderPlaced>::new(
    channel,
    "projects/order-project/subscriptions/fulfillment",
    "orders-tenant",
    "fulfillment",
    store,
)?;
let reports = subscriber.receive_once(Some(&authorization)).await?;
```

Call `receive_once` from the application's consumer loop. The operator supplies
the authenticated TLS channel and current `Bearer …` metadata value, and selects
the tenant authorized to consume the configured subscription. Use a separate
binding per tenant. `None` is for a trusted local endpoint without bearer
authentication. The crate never looks up credentials. The application owns
credential refresh, poll backoff and a normal
`raddle_postgres::Worker` registered for the destination.

- Each unary `Pull` requests up to eight messages. An empty response is valid
  and does not establish that the subscription is empty.
- Each delivery has its own SQL transaction and settlement. `Acknowledge` is
  sent only after the receipt and job commit, or matching committed custody is
  recognized. This is durable handoff, not business-handler completion.
- Invalid data, conflicting content and unconfirmed custody request retry with
  `ModifyAckDeadline(0)`. A failed settlement leaves settlement unconfirmed;
  the broker may redeliver. A failed acknowledgment never undoes local custody.
- The receipt is scoped to the exact subscription, trusted tenant and Pub/Sub
  message ID. The provider's acknowledgment handle and delivery-attempt count
   can change on redelivery. In the default JSON binding, publisher data and
   attributes cannot select the tenant, contract, local destination or message ID.
   Keep the existing PostgreSQL
  idempotency receipts through the broker's redelivery/replay window. Keep the
  destination binding stable for that window; matching duplicates retain their
  original custody and are not moved to a new destination.

The native profile covers the durable intake boundary of Wolverine V6.62.0's
[`ListenToPubsubSubscription`][listening] with `UseDurableInbox()`. Wolverine uses
the Google SDK's StreamingPull subscriber; Raddle also exposes a bounded native
`open_stream` on the [Subscriber API][api]. This profile is separate from HTTP push and uses its own receipt
namespace. The default JSON binding does not parse Wolverine envelope metadata.
Neither binding implements StreamingPull lease extension, managed broker
ordering guarantees, or managed authentication.
For this bounded poll the pull timeout is 15 seconds, each custody timeout is
5 seconds, and each settlement timeout is 3 seconds. Size the subscription's
ack deadline for custody and settlement; this adapter never extends it.

With `wolverine-interop`, opt in on a fresh subscription with
`Subscriber::with_wolverine_custody(codec)` to receive Wolverine Shape 1
messages on the same custody and settlement path. The codec validates a single
typed message and preserves the original Wolverine UUID. The local tenant,
destination and expected wire type remain fixed by the subscriber binding.
The broker message ID and immutable frame fingerprint fence retries; controls,
messages without an original UUID and Shape 2 batches do not enter this inbox.

For a dedicated Shape 2 subscription use `Subscriber::with_wolverine_batch_custody(codec)`.
Each `batched="1"` binary frame must contain distinct original UUIDs, all
decodable as the configured type. The subscriber stages one receipt and local
job per member in one PostgreSQL transaction before acknowledging the broker
message. Receipt keys use the provider ID and member position, with the whole
frame fingerprint guarding against changed content on redelivery. Worker
effects execute separately. `WolverinePubSubPeer` remains the wire helper for
caller-controlled settlement.

### Typed invocation with Wolverine 6.62.0

Enable `wolverine-invocation` and register the request and reply contracts in the
Wolverine codec. Provision a dedicated pull subscription on the return topic
before calling `WolverinePubSubInvoker::bind`. It verifies the subscription and
uses the configured topic URI as the return address. The topic and subscription
remain under application ownership across listener shutdown.

Register the typed pair with `invoker.register::<MyRequest>()`, route the
request to its configured `PubsubTransport` alias, and install the invoker with
`BusBuilder::remote_invoker`. Run and join the returned reply listener with
application shutdown. `MessageBus::invoke` and `invoke_context` use the normal
local-first routing and timeout/cancellation options. The adapter assigns a fresh
wire request ID on every attempt and matches a reply's Wolverine conversation
UUID to it, independently of the application correlation and Pub/Sub message ID.
Restrict return-topic publish permissions to the peers you trust for that tenant.

For incoming requests, register the handler with `raddle::RuntimeBuilder` and
enable its wire pair with `WolverinePubSubResponder::register`. Feed it decoded
requests from the application's pull loop. The responder validates the requested
reply type and allowlisted reply URI before calling the handler. Acknowledge the
delivery only after the responder confirms publishing the reply. There is no
inbox/outbox or exactly-once handler execution; a timeout does not undo work
already started on the peer.

See [`wolverine_pubsub_invoke`][typed-example] for both sides of the typed flow.

[typed-example]: examples/wolverine_pubsub_invoke.rs

### Publishing and topology

For outbound messages, bind `Publisher` to an existing topic, authenticated
channel, application-supplied bearer value and trusted tenant. `publish` and
`publish_batch` confirm only when Pub/Sub returns a valid ID for every original.
A lost reply can be ambiguous, so retries keep the original envelope IDs.
`PubsubTransport` maps configured MessageBus and outbox aliases to these
publishers and refuses missing or mismatched tenant context before broker I/O.

`Topology` can create owned project-scoped topics and pull subscriptions or
verify externally owned bindings without mutations. It refuses drift, cross-project
targets, and push or otherwise incompatible subscriptions; it never grants IAM
permissions or makes provider-managed DLQ guarantees.

`open_stream` processes responses on demand with unary settlement after custody.
Drop it to stop, or reopen the same `Subscriber` after EOF or disconnect with
current credentials. No background lease renewal or automatic stream reconnect
is performed.

Configure `Publisher::with_ordering_key_selector` to project the canonical
logical group, then the configured selector or caller fallback, to the native
ordering key. `Subscriber::with_ordered_custody` sequences a key within each
response and defers its followers after an unconfirmed predecessor. Other keys
can proceed. The subscription must also enable broker ordering for guarantees
across responses. Grouped PostgreSQL custody keeps its independent local
admission rules. Intake order is not worker execution order.

### Assigned numbered topics

`Topology::sharded_topics::<M>` binds one project and tenant to numbered
topics and shared, same-named ordered pull subscriptions. For example, with
prefix `orders` and base `letters`, the first owned pair uses `orders-letters1`.
External pairs use `letters1` verbatim. Register `TopicShards` under the base
name. All senders and listeners must agree on the base, count and tenant.
`SlotSet` selects the topic from the resolved logical group. An explicit
partition key overrides only the Pub/Sub ordering key.

Register `AgentSpec::exclusive_inbox` and a typed worker for each companion
destination (`global-letters1`, etc.). Independent topologies sharing a jobs
table and tenant must use disjoint destination names, even across projects
and cluster namespaces. The full subscription path scopes receipt identity;
workers claim by tenant and destination.

After acquiring the assignment, call `listen` on the shared `Arc<TopicShards<M>>`.
Renew membership and the lease externally. `intake` checks the grant before
pulling one message and fences the original again in the custody transaction.
Only confirmed custody permits ACK. `dispatch` polls the assigned inbox;
stop and join work before transferring ownership. A false result grants nothing.

`AssignedTopic::send` commits directly for its own assigned slot. Other slots
and ordinary transport sends use the broker. Local errors return to the caller
without a second publication. Retry the original unchanged. Delivery remains
at least once: ordering follows durable admission, and a direct send can
precede a message still in transit. These rules apply to durable canonical
envelopes. Inline processing has no companion shortcut.

The pre-pull probe releases its transaction before broker I/O. A handler
already executing on the same slot can prevent admission. Retry outside
that handler after its transaction ends.

`receive_inline_once` is an explicit separate binding without an inbox write.
The caller owns processing within the broker lease. If a terminal decision has
an explicitly configured separate publish target, the original is acknowledged
only after Pub/Sub returns a valid copy receipt. Refused or uncertain copies
request original redelivery; a lost reply can still cause duplicate copies.

[listening]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/docs/guide/messaging/transports/gcp-pubsub/listening.md
[api]: https://cloud.google.com/pubsub/docs/reference/rpc/google.pubsub.v1
