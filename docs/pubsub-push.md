# Wrapped Pub/Sub push

Enable `raddle-axum/pubsub-push` to mount `POST /_raddle/pubsub/push`
on an ordinary Axum router. Provision the existing PostgreSQL `Store` schema
and register a local durable worker for each configured destination.

```rust
let mut push = raddle_axum::pubsub::PubsubPush::new(store, authenticator);
push.subscribe::<OrderPlaced>(
    "projects/orders-project/subscriptions/orders-push",
    "orders-tenant",
    "verified-orders-push-service-account",
    "orders",
)?;
let app = existing_router.merge(push.build()?);
```

The supplied `Authenticator` receives only the initial bearer credential.
It must verify the credential independently and return a `Principal`
with `Permission::Invoke`. For managed authenticated push, validate the
Google-issued token's signature, issuer, audience, expiry and expected
service account before assigning a tenant. Give subscriptions for distinct
trust scopes distinct verified identities (or use separately verified
audiences and router instances). A Google push JWT does not attest the
subscription name in the payload. The adapter matches the full configured
project/subscription name **and** verified tenant and subject. A publisher's
attributes and HTTP headers never supply tenant, sender or queue authority.

Wrapped JSON uses the [provider fields][push], with base64 `message.data`,
an ID and publish time (camel-case or snake-case aliases must agree when both
are present), optional attributes and ordering key, and optional positive
`deliveryAttempt`. `subscribe` decodes one JSON wire message. Use
`subscribe_with` for another data encoding or attribute-based mapping of
one configured `WireMessage` type. The mapper must be side-effect-free and
its output deterministic; it receives immutable message fields. An ordering
key sets a subscription-scoped PostgreSQL partition for admitted jobs. This
does not implement managed Pub/Sub ordering or imply delivery in publish order.
The request limit is 2 MiB; the normal native envelope limit also applies.

- `204` acknowledges only a committed local job or a matching committed
  duplicate. The receiver records this disposition in the same SQL transaction
  as custody. It is not proof of business-handler completion.
- `503` asks for redelivery after an in-flight duplicate, unavailable store,
  failed commit or deadline. Redelivery keeps the source and logical ID.
- `400`, `401`, `403`, `409`, `413` and `415` are negative acknowledgments
  for invalid input, denied authentication or binding, identity conflict,
  or unsupported ingress. They do not discard a broker message. Managed
  retries and dead-letter handling follow the subscription's policies.

Receipts are scoped to the verified tenant, exact configured subscription
and provider message ID. Redelivery count is excluded: it belongs to the
broker, not the local worker's attempt budget. Keep acknowledgment records for
the full redelivery window. They become eligible for explicit
`Store::prune_http_responses` after 31 days; native jobs have their own retention.

The reference is Wolverine V6.62.0 [`WolverineFx.Pubsub.Http`][wolverine]
(HTTP-54, backed by HTTP-53). This local native profile hands custody to
PostgreSQL instead of using Wolverine's in-request handler and flush. It does
not decode Wolverine batches, unwrap pushes, seed receiver handler retries
from broker attempts, or include managed IAM, publish, pull or administration.

[push]: https://cloud.google.com/pubsub/docs/push
[wolverine]: https://github.com/JasperFx/wolverine/tree/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/GCP/Wolverine.Pubsub.Http
