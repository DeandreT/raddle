# raddle-pubsub

## Publishing

Use `Publisher::new(channel, topic, tenant, authorization)` for an existing
topic. The application configures its TLS channel, the exact topic resource and
the credential for that tenant. Select the binding from trusted application
context and pass that context's tenant to `publish` or `publish_batch`:

```rust,ignore
let publisher = Publisher::new(
    channel,
    "projects/order-project/topics/orders",
    "orders-tenant",
    authorization,
)?;
let receipt = publisher.publish(trusted_tenant, &envelope, None).await?;
```

`data` contains the canonical native envelope, including its stable ID,
contract/version, timestamps, correlation, causation, headers and body.
The fixed attributes are `id`, `message-type`, `tenant-id` (from the binding)
and `content-type: application/vnd.raddle.envelope+json`. These attributes are
not a proof of tenant identity to consumers. Envelope headers never override
the configured topic, tenant or credential. The optional ordering key is
explicit application input, with one key shared by all entries in a request.
Broker `message_id` and `publish_time` are left unset when sending.

`publish_batch` sends one [Google `Publish` request][api] with up to eight native
messages, at most 8 MiB encoded. A complete response returns one broker ID per
entry in request order. An unavailable call, deadline or incomplete response
leaves the request unconfirmed. There are no per-entry failure statuses in the
response and the adapter performs no implicit retries. When the application
retries, preserve the exact envelopes and ordering key. Pub/Sub can assign new
broker IDs to a retried publication; the native envelope ID is stable for
downstream deduplication by a consumer that understands this envelope format.

Wolverine V6.62.0's [inline publisher][upstream-publisher] uses the tenant's
configured client and topic, and its [buffered publisher][upstream-batch] sends
one Wolverine batch carrier and reports the result at the batch boundary.
Raddle uses Google's repeated native message entries, with no Wolverine carrier
format, automatic grouping or ordered-publisher scheduler.

## Provisioning

`Topology` pins a project, application prefix and caller-owned credential.
Owned resource names use the prefix; external names are read as given in the
same project. Creating a pull subscription checks the configured topic, initial
acknowledgment deadline, ordering, filter, and optional dead-letter policy.
Existing resources are verified, and incompatible settings are reported as
drift without updates. Create source or dead-letter topics separately. Pub/Sub
IAM grants for native dead-letter forwarding are the operator's responsibility.

## Pulling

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
authentication. The crate does not look up credentials or provision resources
implicitly. The application owns credential refresh, poll backoff and a normal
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
  tenant, contract, local destination or message ID in this typed JSON mode. Keep
  the existing PostgreSQL
  idempotency receipts through the broker's redelivery/replay window. Keep the
  destination binding stable for that window; matching duplicates retain their
  original custody and are not moved to a new destination.

For a subscription fed by the Raddle publisher, use
`Subscriber::new(…)?.with_native_envelopes()`. This mode requires the native
content type and matching envelope ID and contract attributes. It retains the
envelope bytes and uses the original validated ID in a separate custody namespace,
so retries with different provider IDs still produce one job. Choose this mode
only for subscriptions whose authorized publishers control application identities.
The subscriber binding still owns tenant and local destination; changing a
subscription's intake mode does not migrate existing receipts.

The native profile covers the durable intake boundary of Wolverine V6.62.0's
[`ListenToPubsubSubscription`][listening] with `UseDurableInbox()`. Wolverine uses
the Google SDK's StreamingPull subscriber; Raddle uses the [unary Subscriber
RPCs][api]. This profile is separate from HTTP push and uses its own receipt
namespace. It does not implement StreamingPull lease extension, broker ordering,
Wolverine envelopes or batches, managed authentication or provisioning.
For this bounded poll the pull timeout is 15 seconds, each custody timeout is
5 seconds, and each settlement timeout is 3 seconds. Size the subscription's
ack deadline for custody and settlement; this adapter never extends it.

[listening]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/docs/guide/messaging/transports/gcp-pubsub/listening.md
[upstream-publisher]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/GCP/Wolverine.Pubsub/PubsubEndpoint.cs
[upstream-batch]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/GCP/Wolverine.Pubsub/Internal/PubsubSenderProtocol.cs
[api]: https://cloud.google.com/pubsub/docs/reference/rpc/google.pubsub.v1
