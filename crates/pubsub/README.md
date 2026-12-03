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
authentication. The crate never looks up credentials or provisions a topic or
subscription. The application owns credential refresh, poll backoff and a normal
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
  can change on redelivery. Publisher data and attributes cannot select the
  tenant, contract, local destination or message ID. Keep the existing PostgreSQL
  idempotency receipts through the broker's redelivery/replay window. Keep the
  destination binding stable for that window; matching duplicates retain their
  original custody and are not moved to a new destination.

### StreamingPull

Use the same configured subscriber for a long-lived session:

```rust,ignore
let mut stream = subscriber.open_stream(Some(&authorization)).await?;
while let Some(reports) = stream.receive_next().await? {
    // Observe each delivery's custody and settlement result.
}
```

The [Google StreamingPull RPC][api] supplies deliveries; settlement uses the
same unary `Acknowledge` and `ModifyAckDeadline(0)` RPCs as `receive_once`.
There is one active response in the adapter at a time, with up to eight
concurrent custody and settlement operations. The stream requests flow-control
thresholds of eight unacknowledged messages and 8 MiB of outstanding data, with
a fixed 30-second ack deadline. Both pull modes use the same subscription-scoped
receipts.

On EOF or a retryable stream error, drop the session, back off, and open a new
one on the same subscriber. This keeps the broker client ID stable and can
refresh the credential. To stop while idle, cancel the idle `receive_next`
and drop the session. For in-flight work, the application can let the current
response finish within the custody and settlement budgets or cancel and drop
the session. There are no detached processing tasks. Interrupted work is
unconfirmed; a matching redelivery can settle without creating another job.

This covers the durable intake boundary of Wolverine V6.62.0's
[`ListenToPubsubSubscription`][listening] with `UseDurableInbox()`: the
[listener][listener] starts the streaming subscriber, bases ACK/NACK on receipt
by the durable receiver, and bounds shutdown. Raddle exposes the stream
lifecycle to the application. Opening or pulling has a 15-second budget;
stream reads may wait while idle. Each custody attempt has five seconds and
each settlement attempt three seconds.

This profile uses a separate receipt namespace from HTTP push. It does not
implement SDK lease extension, broker ordering or exactly-once mode, Wolverine
envelopes or batches, managed authentication, publishing or provisioning.

[listening]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/docs/guide/messaging/transports/gcp-pubsub/listening.md
[listener]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/GCP/Wolverine.Pubsub/Internal/PubsubListener.cs
[api]: https://cloud.google.com/pubsub/docs/reference/rpc/google.pubsub.v1
