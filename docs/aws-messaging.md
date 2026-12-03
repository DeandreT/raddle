# Amazon SQS and SNS

`raddle-sqs` publishes to and receives from SQS. `raddle-sns` publishes to SNS
topics; SNS deliveries are consumed from a subscribed SQS queue. Both
implement `raddle::transport::Transport`. Configure a publisher with named
aliases, and register those aliases via `BusBuilder::remote`. For outbox
delivery, pass the publisher as the `Transport` to the SQL worker.

## Endpoints and topology

Construct the AWS SDK client in the application. The region, credential
provider, endpoints, HTTP client and lifecycle remain application-owned. Bind
each account or tenant to its own client and endpoint aliases. Do not choose a
client from an untrusted message attribute. Use `sqs::Topology::resolve` and
`sns::Topology::resolve`, or supply a preprovisioned queue URL or topic ARN.
`declare` explicitly creates queues and topics and accepts native attributes.
Name prefixes and system/administrative queues are explicit application
topology. Publishers and receivers do not create or purge anything as a side
effect of use.

`sns::Topology::subscribe_sqs` supports raw delivery, attribute filtering, an
SNS redrive target and an optional SNS send grant on the queue. The grant is
constrained to the topic ARN and preserves unrelated queue policy statements.
Serialize writes to the same queue policy; SQS has no conditional policy update.
Pending subscription confirmation is an explicit result. If infrastructure
manages the policy separately, leave `grant_queue_send` disabled.

## Publication and ordering

Default bodies are Raddle canonical JSON. Use `Route::mapper` to configure
one-contract raw JSON, structured CloudEvents, or a custom projection that emits
AWS String, Number or Binary message attributes. Configure the receiving mapper
separately and use `ReceiveSettings::wrapped_sns_topic` for non-raw subscriptions.
The wrapper's inner body and message attributes go to the mapper, and the
notification ID supplies the fallback identity. Topic ARN and message metadata
are untrusted; application tenant/source come from trusted configuration.
Canonical messages retain their IDs; raw JSON fallback IDs are stable across
redelivery and scoped to the originating broker/queue.

Set the FIFO group explicitly in `DeliveryOptions` or as the route's default.
FIFO deduplication uses the stable envelope ID unless explicitly overridden.
A standard SQS route sends group IDs only if fair groups were enabled. It
acquires neither FIFO ordering nor deduplication by doing so. FIFO receivers
use serial inline processing and acquire one receipt at a time even if the
configured batch size is larger. This prevents a later same-group delivery
from being handed out while the original is still held. Native-ack parallel
processing is refused for FIFO queues.

Standard SQS supports native per-message delay through 900 seconds.
`Queue::schedule` separates immediate, representable native delay and durable
scheduling for later dates or FIFO. For `Schedule::Durable`, enqueue the
original envelope in the application's scheduled outbox with its intended due
time. SNS does not support native scheduled publication.

### Native dispatch on the application bus

`MessageBus::send_with_options` and `send_to_with_options` can send an explicitly
grouped canonical envelope through a registered AWS publisher. The bus
preflights the exact envelope on every destination before starting fan-out.
The contextual and wire-ingress bus entry points retain the refusal for
remote dispatch; incoming metadata cannot enable grouped egress.
SQS projects `Dispatch.group()` on FIFO and opt-in fair-standard queues. SNS
projects it on FIFO topics and can pass it through standard-topic subscriptions
to standard SQS queues for fairness. This gives no global execution ownership
or SQL predecessor ordering.

A stamped group takes precedence over the route's fallback group. An explicit
per-send AWS group that conflicts with it, a distinct `Dispatch.partition_key()`,
or an empty/invalid AWS group is refused. Ordinary standard SQS and raw,
CloudEvents, or custom mapper routes refuse dispatch-bearing envelopes before
encoding. Default transport wrappers do not inherit AWS support automatically.
This path does not change grouped durable outbox or transactional return admission.

By default, inbound dispatch is refused. A canonical inline SQS receiver can
install `Receiver::verify_dispatch` to validate producer authority before
preserving the encoded Raddle dispatch. The callback must apply the
application's trust policy. A `Delivery::group()` value or application header
never creates trusted dispatch or selects a Raddle scheduler. Standard queue
fairness and FIFO broker ordering do not authenticate producer intent.

Batch sends are chunked for native size and count limits. Their results match
the input positions, including local mapper failures and partial AWS outcomes.
Retry only eligible items and reuse the original stable IDs. If successors
must never pass a failing predecessor, use serial, confirmed sends; AWS
batches can accept a successor and refuse the predecessor. A timeout,
cancellation, missing result, or failed confirmation is not proof of refusal.

Standard SQS can opt into fragmenting larger mapped bodies. Enable both
`Route::fragment_oversized` and `ReceiveSettings::reassemble_fragments` on a
dedicated queue with one reassembly owner. The receiver validates the complete
body against the producer's advertised digest; the digest detects corruption or
incompatible fragments but does not authenticate the producer. Other queues pass
these native attributes to the configured mapper as ordinary metadata. All
fragments must reach the same receiver while their leases overlap. FIFO does not
support this profile. Use an external claim check where a single reassembly
owner cannot be ensured. Only a complete valid assembly can enter the handler,
and partial sends/deletes can still require duplicate-safe recovery.

## Receiving and custody

`Receiver::receive` polls only its configured queue and holds bounded native
receipts without acknowledging. Complete only after the handler has finished or
the SQL inbox transaction has *committed*. For SQLx custody, stage and commit
in the application scope using a stable authenticated source/tenant and retain
the original envelope creation time. A commit that may have landed still
requires idempotent restaging on redelivery. `process` runs an async callback
with optional inline or mandatory native-ack visibility renewal; its callback
is dropped if the lease cannot be renewed. A callback must be cancellation safe
and should return `Disposition::Complete` only once custody has been taken.

`complete_batch` returns separate observed settlement results for each
delivery. An expired receipt or unknown response never counts as confirmed.
Returning `Leave`, dropping a delivery, or stopping the receiver leaves the
message to SQS redelivery; `retry_after` explicitly changes visibility. The
same delay can be retried after a partial release. Once a receipt has been
released, changing the requested delay is refused. An unobserved renewal
also prevents a conflicting visibility change on that receipt, but a delete
can still succeed within the last confirmed lease. The broker receive count
is available for retry and redrive policy. Configure
`Redrive` for broker dead-letter handling; listen to the DLQ separately to
recover into a durable sink. `forward_to_quarantine` copies one original native
message to a dedicated standard quarantine queue before deleting the original.
It is an opaque copy for inspection, not an identity-preserving replay path:
the copy has a new queue and broker message ID, so a raw-JSON fallback ID
changes. No untrusted attribute supplies a canonical identity or tenant. A
lost response can duplicate the copy. A single observed AWS acceptance
does not establish exactly-once delivery or business completion.

## Local verification

The ignored integration tests run real signed SDK requests against a disposable
single-container Floci fixture. The tests accept only an explicit numeric
loopback endpoint, use dummy credentials, and create unique queues and topics.
The Floci application is [MIT licensed at 2.6.0][floci-license]; the Linux
amd64 manifest below contains that release.

```bash
(
  set -eu
  image=floci/floci@sha256:a65fabf970a29acbb207df43153335c3b8eb6bd44bd524f2b7758ca3b7c51f2f
  fixture=$(docker run -d --label raddle.test=aws-messaging \
    --publish 127.0.0.1::4566 --env FLOCI_STORAGE_MODE=memory \
    --env FLOCI_SERVICES_LAMBDA_ENABLED=false "$image")
  trap 'docker rm -fv "$fixture" >/dev/null' EXIT
  export RADDLE_FLOCI_ENDPOINT=http://$(docker port "$fixture" 4566/tcp)
  curl -fsS --retry 5 --retry-all-errors --retry-max-time 20 "$RADDLE_FLOCI_ENDPOINT/health"
  cargo test --locked -p raddle-sns --test floci -- --ignored --test-threads=1 \
    --skip mixed_postgres_and_aws_enforce_receipt_and_dispatch_preflights
)
```

The behavioral reference is the [Wolverine V6.62.0 AWS source][upstream].
These tests qualify native Raddle paths in this local fixture. They do not
qualify managed AWS IAM, service quotas, production scheduling/failover, or
the Wolverine, MassTransit and NServiceBus wire formats.
The mixed PostgreSQL/AWS test additionally requires a disposable
`DATABASE_URL` with SQLx test database creation privileges. It verifies
non-atomic explicit fan-out and refuses unsupported or conflicting branches
before sibling admission. PostgreSQL custody does not confirm AWS delivery.

[floci-license]: https://github.com/floci-io/floci/blob/2.6.0/LICENSE
[upstream]: https://github.com/JasperFx/wolverine/tree/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/AWS
