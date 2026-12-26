# Service Bus transport

`raddle-servicebus` uses the AMQP 1.0 client in `azservicebus`. It supports
authenticated TLS or secure WebSockets, named outgoing endpoint aliases,
peek-lock queues and subscriptions, explicit message settlement and renewal,
and named or next-available session receivers with session renewal. AMQP
connections use existing queues, topics, and subscriptions. An application can
separately opt into [startup topology](#explicit-startup-topology).

Create a connection using a connection string supplied through an approved
secret mechanism, or an Azure token credential such as managed identity. Never
print credentials. The publisher maps only configured aliases to entity paths;
incoming reply headers cannot select arbitrary addresses.

Publisher success means broker acceptance, not consumer completion. Large SDK
futures are boxed at the integration boundary so callers do not inherit their
stack footprint. Independent outgoing entities have independent sender locks.
The vendored AMQP sender registers its acknowledgment waiter before enqueueing a
transfer, so an immediate broker acceptance cannot be lost locally. Cancellation
before enqueue removes that registration; after any frame is enqueued, unsettled
state remains available for acknowledgment or link recovery. A timeout or caller
cancellation is still uncertain and must not be treated as rejection.
The SDK also distinguishes settlement from acceptance: `Rejected`, `Released`,
and `Modified` are failed attempts, never successful publication. If its bounded
retry policy permits another attempt, it sends a fresh delivery of the same
payload and message identity and waits for that delivery's outcome. Repeated
refusals remain errors, so the outbox retains retryable custody rather than
marking refused work completed. An unfinished delivery wait is retained across
internal attempt deadlines; a completed future is never polled again. Cancelling
the entire public send drops that wait and leaves its outcome uncertain. Enqueued
payloads remain available for normal AMQP acknowledgment or recovery.
The conservative 240 KiB envelope limit leaves space for Standard-tier AMQP
framing. Sessions use the validated `session-id` envelope header.

Use `Publisher::schedule_at` or `schedule_after` to hand a future delivery
to Service Bus on an existing queue or topic route. These methods send an
AMQP management request immediately and return a handle only when the broker
confirms a sequence number. No Raddle timer or scheduled database row is
involved. The scheduled delivery survives publisher shutdown, although
`cancel_scheduled` requires the publisher that issued the handle. A failed or
cancelled call can leave work at the broker. Scheduling does not automatically
resubmit after a lost response; reuse the original message identity if you
choose to retry. Only a configured broker duplicate-detection window
can suppress a duplicate.

Receiving does not imply acknowledgment. A `HeldMessage` remains bound to its
receiver until a successful complete, abandon or dead-letter operation. Decode
errors retain the lock so poison messages can be deliberately dead-lettered.
Commit database custody before calling `complete`; if commit or completion is
uncertain, retain the stable message identity and rely on inbox deduplication.

For a queue configured to receive native JSON, use
`HeldMessage::decode_native_json::<YourMessage>()`. The receiver chooses the
contract. A UUID-valued native AMQP message ID supplies the physical envelope
ID; opaque IDs remain available as native metadata and do not yield stable
envelope IDs. A string `deduplication-id` property supplies a separate logical
key. Ordinary `decode()` keeps the UUID and headers in the Raddle envelope.

Native JSON uses the broker enqueue time for `created_at`, rather than the
sender's timestamp or the local receive clock. For SQLite custody, keep the
same configured source, tenant, destination, and delivery policy on redelivery;
using `envelope.created_at()` for the delivery's due time keeps it stable.
Complete the AMQP delivery only after custody commits.

`dead_letter_with_diagnostics` records the failure class and description as
broker properties alongside the standard exception, time and source metadata.
Read them from `HeldMessage::dead_letter_metadata` even when the envelope does
not decode. The broker must support property updates on held deliveries; use
`dead_letter` for reason-only settlement on older brokers. Keep credentials
and payloads out of diagnostic fields.

Use `Connection::receiver` with a session ID for a fixed session, or
`Connection::next_session_receiver` to let the broker choose the next available
session on a queue or subscription. Read `Receiver::session_id` to identify
the grant. Use one receiver per concurrent session. `with_session_renewal`
renews a held session while an operation is in flight, within a configured
time window. Callers still own ordering, settlement and shutdown.

For pinned session handlers, run one application receive loop with a registered
inline message handler for each configured session. The loop opens its
configured queue or subscription with `Connection::receiver(source, Some(session), 0)` and checks
the broker's session grant before processing. Pass the received envelope through
the application's registered inline route with a configured `TrustedOrigin`.
Await dispatch and then `Receiver::complete` before receiving the next delivery
in that session. Other session services can progress independently. The sender's
`session-id` selects a broker session; envelope headers do not choose the
receiver's configured tenant or local route.

For subscriptions, enable the `raddle-servicebus` feature `host` and call
`PinnedSubscription::attach` once per configured session before running the
application's `Host`. The application picks the topic, subscription and fixed
session ID at registration. The dispatch callback should capture the endpoint's
tenant in `TrustedOrigin` and use its registered route. Return success after inline
handling or durable custody. The broker administrator must provision the
session-required subscription before startup. The host marks each service ready
after it verifies the requested grant, settles successful dispatches before
receiving the next delivery for that session, and closes the link on cooperative
shutdown. That close releases the broker grant; await `Host::run` for joined
shutdown. Allow enough host grace for in-flight dispatch, settlement and close.
The independent conformance fixture's administrator provisions the
session-required subscription before the application starts.

`host` is off by default. It enables optional `raddle-host` and `tracing`
dependencies and does not require `emulator`. The vendored AMQP lifetime fix
also applies when `host` is off.

This follows the ordered, pinned behavior in [Wolverine's session listener
configuration][asb-sessions]. `PinnedSubscription::attach` uses the original
broker lease. Use `attach_with_session_renewal` to set a finite renewal budget
per grant, starting on acquisition and including idle time. The service
schedules renewal against the broker's session deadline. While a handler is
in flight it keeps polling that handler and awaits any outstanding renewal
before settlement. A zero budget disables renewal. Once the budget elapses,
no new renewal starts, and the grant keeps its last broker deadline. If an
outstanding renewal fails or times out, the service attempt fails without
settling the held delivery.

This renews the session grant, not individual message locks. Use a broker
that keeps held deliveries settleable under their renewed grant. Publication,
handler effects and broker settlement are separate; failed or uncertain
settlement can cause redelivery.

[asb-sessions]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/docs/guide/messaging/transports/azureservicebus/session-identifiers.md#pinning-a-listener-to-specific-session-identifiers

For broker-selected sessions, register `NextSessionSubscription::attach`
with the `host` feature. The broker administrator provisions the session-required
subscription. The application supplies the topic, subscription, idle timeout,
and its own trusted origin; it supplies no session IDs. Each service accepts
one next-available session, dispatches and settles one message at a time, and
closes the grant when the session goes idle before asking for another. An empty
accept backs off and retries. Broker selection does not guarantee fairness or
change the endpoint's tenant. The listener uses the original session lease.
This corresponds to one [Wolverine session processor][asb-next-session] with
`SessionIds` empty and an explicit `SessionIdleTimeout`; `RequireSessions`
without a processor configuration instead uses Wolverine's own accept-next loop.

[asb-next-session]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/Azure/Wolverine.AzureServiceBus/AzureServiceBusSubscriptionListenerConfiguration.cs#L83-L103

## Native acknowledgments

`Connection::native_ack_receiver` opens an ordinary queue or subscription for
bounded parallel handling. The mode cannot select sessions or dead-letter
subqueues. Use a source configured without required sessions; named and
next-available session receivers use the separate ordered processing APIs.

Drive `NativeAckReceiver::process_batch` with a stop future and a handler that
returns an `AckDisposition`. Return `Complete` after business effects or inbox
custody commit. The driver takes one bounded batch at a time. It defaults to
holding twice the number of active lanes and uses no SDK prefetch, so waiting
receipts are protected by the same renewal loop as executing receipts. Callbacks
share the task that drives renewal and settlement, so they must yield during
long operations. Set
`lock_duration` to match the deployed entity; the driver also uses each
broker-supplied lock deadline to account for time already spent on the lease.
At the renewal limit, a live lease can still finish.

The report preserves per-delivery results. A refused or unconfirmed renewal
stops only that receipt's callback; invalid envelopes remain unsettled. A stop
drops pending callbacks and attempts link retirement within `operation_timeout`.
An interrupted broker settlement stays unconfirmed and is not retried by this
driver. Treat the resulting work as at-least-once and keep handlers
cancellation-safe and duplicate-safe. Keep driving successive batches until stop,
or close the receiver explicitly.

### Receiver activity and depth

Call `NativeAckReceiver::observe` before driving a batch to read local activity
and the number of tracked deliveries waiting for a lane, in a handler lane,
or awaiting settlement. The snapshot includes the configured batch and handler
limits. An observer can await a change without polling or keeping the receive
link open. Changes can be coalesced, and stopping or dropping the batch clears
the local counts. Use the batch shutdown result to check whether link retirement
was confirmed. These counts describe one receiver; they do not report broker
queue depth or health for other consumers.

### Scheduled retries

Enable `Connection::native_ack_queue_with_scheduled_retry` for an ordinary
queue, then return `AckDisposition::RetryAfter` from `process_batch` with a
positive delay. The receiver schedules the same envelope back to its configured
queue, with its logical ID and headers unchanged. Every explicit retry uses a
fresh broker `MessageId`: a duplicate-detection hit can return success without
storing a delivery, so reusing the original ID could silently suppress a retry.

[Wolverine 6.62.0's native-ack listener](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/Azure/Wolverine.AzureServiceBus/Internal/BatchedAzureServiceBusListener.cs#L167-L190)
completes the original before republishing the retry. Raddle requires confirmation
of the schedule before attempting completion. `RetryScheduleUnconfirmed`
leaves the original unsettled, including after a refusal or a lost schedule
response. If the schedule is known but the original's completion is uncertain,
`RetryCompletionUnconfirmed` includes the confirmed retry's broker sequence
number. The driver neither reschedules nor cancels automatically in either
case. The two operations are not atomic; both deliveries can survive, so use
the Raddle envelope ID for idempotent business processing and enforce any retry
budget in the handler's policy. This opt-in only changes the ordinary-queue
native-ack path; buffered and durable inbox retries keep their own due times.

## Recovering native dead letters

Open `Connection::dead_letter_recovery` on a queue or subscription dead-letter
subqueue. `recover_one` passes one held delivery to an application-owned durable
sink and completes it at Service Bus only after the sink confirms its commit.
The callback can inspect broker diagnostics and the original single-section AMQP
data body even when envelope decoding fails. Use the configured source and
validated message identity for deduplication; native properties are untrusted.

If the sink fails or times out, the driver leaves the original unsettled.
If the sink commits but broker completion cannot be confirmed, retry the
handoff on redelivery using the same sink identity. The driver sends one
completion attempt and does not renew the recovery lease. Keep each commit
within the live lease and make the sink safe to call again after cancellation.

## Settlement and receive bounds

Settlement uses Service Bus management request/reply with the delivery's lock
token and associated receiver link (and session ID when applicable). Success
requires the broker's successful response, not merely enqueueing a link
disposition. Expired or rejected complete, abandon, and dead-letter requests
leave `is_settled()` false. Before each attempt, the client also rejects a lock
whose latest broker-supplied deadline has already passed locally: some brokers
acknowledge stale abandonment or dead-letter requests as no-ops. Renewal updates
that deadline; missing message deadlines still require broker confirmation.
Session settlement uses the receiver's session lease, including session renewals,
not the per-message annotation. Unbounded session-message sentinels and malformed
or out-of-range lock annotations supply no finite deadline and never panic.
If a response arrives after the known deadline, settlement remains uncertain
and is reported as an error even if the broker returned a successful status.
Keep the host's UTC clock synchronized. A timeout remains uncertain: the broker
may have acted before the response was lost, so deduplication is still required.

Management calls use unique request IDs and match the response correlation ID
before decoding its status or typed body. A late reply to a cancelled or timed-out
operation cannot confirm a later operation. Receiver recovery also invalidates
the local custody generation; an obsolete held delivery cannot be settled by
mistaking a successful stale-token no-op for confirmation.

Each bounded receive uses one total deadline across attempts, retry delays,
recovery, and credit cleanup. The actual recovery future and its absolute retry
deadline persist across short calls, including backoff after a failed recovery.
A deadline with unfinished maintenance and no acquired messages returns an error,
not a successful idle result. An ordinary idle deadline returns an empty batch
even for a wait longer than the SDK attempt timeout.

Each call returns at most the requested count. Acquired partial batches are
returned on a later error or deadline. If the caller cancels the entire receive,
acquired messages stay on the receiver and are returned by the next receive,
including when its requested count is smaller. Lock deadlines continue to run
while custody is retained; recovery invalidates the old custody generation.
Prefetch can hold additional locks but does not enlarge the returned batch.

On return or cancellation, manual-credit cleanup attempts to enqueue a zero-credit
flow. If the outgoing queue is full, the receiver owns the unfinished cleanup
future and link; it does not discard them or issue new credit. Subsequent receive,
management, settlement, or close calls poll this cleanup before using the link.
Queued revocation is not proof that the broker has observed it: in-flight transfers
and locks remain possible until the broker processes the flow. Under backpressure,
callers must continue polling the receiver or close it to progress cleanup. No
application background task is spawned to finish recovery or cleanup.

Close receivers and publishers before closing the shared connection. Reconnection
and bounded protocol retries use the client library; durable retry decisions
belong to the outbox rather than an unbounded send loop.

## Explicit startup topology

The `atom-topology` feature exposes `topology::Topology` and
`topology::AtomAdministration`. A startup service can call `ensure` with a
validated set of ordinary queues, topics, and named subscriptions before it
opens AMQP links or reports readiness. The plan provisions subscriptions after
their declared topics. Queues and topics can specify a duplicate-detection
history; subscriptions are non-session. `Definition::Subscription` uses the
broker's default match-all rule on creation.

The application supplies the management HTTPS origin and a bearer credential
issued by the management endpoint's trusted identity provider. Supply that
credential independently of the AMQP connection. It needs Manage rights on the
selected paths; the data-plane identity can be limited to Send and Listen. For a
local private CA, pass the CA PEM to `AtomAdministration::new`. The client
verifies TLS and uses direct HTTPS without redirects or proxy discovery.

```rust
use raddle_servicebus::topology::{AtomAdministration, Definition, Topology};

let plan = Topology::new([
    Definition::Queue {
        name: "orders".into(),
        duplicate_history_seconds: Some(60),
    },
    Definition::Topic {
        name: "events".into(),
        duplicate_history_seconds: Some(60),
    },
    Definition::Subscription {
        topic: "events".into(),
        name: "billing".into(),
    },
])?;
// Inside the application's startup, before opening publishers or receivers:
let admin = AtomAdministration::new(management_origin, private_ca_pem)?;
admin.ensure(&plan, management_bearer).await?;
```

To create a subscription with a configured SQL filter, use
`Definition::SubscriptionWithSqlRule { topic, name, expression }`. Startup sends
one subscription PUT containing `DefaultRuleDescription` with a `$Default`
`SqlFilter`, without parameters or an action. The broker must support initial
SQL rules and paged rule reads on the ordinary Atom endpoint. Supply the
expression from application configuration; the broker validates its SQL grammar.

On Switchyard, point `management_origin` at the Atom HTTPS listener composed
with `RuleReads` over `SubscriptionDefinitions`. Verification and reuse call
`GET /{topic}/Subscriptions/{name}/rules?api-version=2024-05&enrich=False&$skip=0&$top=2`
on that listener. A definitions-only listener can accept the creation PUT but
return `501` on verification. The separate native RPC listener is not used.

The client reads each definition and creates it only when missing. Existing
definitions are checked for kind and the supported session and duplicate
settings. The SQL option also reads back the rule collection and requires that
the configured `$Default` SQL filter is the only rule, on both creation and
reuse. A mismatch returns `TopologyError::DefinitionMismatch` before startup
opens AMQP links. The client does not update, delete, or reconcile existing
settings or rules in this mode. An interrupted run can leave some definitions
created; rerunning the same configuration checks and reuses them.

The create operation corresponds to Wolverine V6.62.0
[`ConfigureSubscriptionRule`][initial-sql-wolverine] for a single `$Default`
SQL filter. In Wolverine, `AutoProvision()` and resource setup can reconcile
an existing child: setup compares the configured same-name rule's filter and
action, updates a difference and deletes other rules on that child.
`CheckAsync` only checks existence.

Use `Definition::OwnedSubscriptionWithSqlRule` only when the application owns
the subscription's rule. It uses the same initial creation as the check-only
option. On an existing subscription it verifies that the sole rule is an
actionless `$Default` SQL filter with no parameters. Exact expression matches
are no-ops. A change sends `PUT /{topic}/Subscriptions/{name}/rules/$Default`
with `api-version=2024-05` and `If-Match: *`, then reads the collection back
before reporting success. Other rule kinds, actions and extra rules fail the
check without mutation. Neither mode deletes rules. Keep concurrent writers
out of the owned rule; `If-Match: *` guards existence, not the previous text.

On Switchyard, configure the standalone Atom HTTPS control plane with
`RuleWrites` over `RuleReads` and `SubscriptionDefinitions` for this option.
[Switchyard #553][atom-rule-update] replaces the existing SQL default in one
local commit. The operator still owns any `ExternalTopic` and sibling
subscriptions are outside the owned rule's scope.

[initial-sql-wolverine]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/Azure/Wolverine.AzureServiceBus/Internal/AzureServiceBusSubscription.cs#L119-L149
[atom-rule-update]: https://github.com/DeandreT/switchyard/pull/553

A subscriber can declare `Definition::ExternalTopic { name: "events".into() }`
instead of `Definition::Topic` in that plan and still declare its own
`Subscription`. Startup checks that the parent exists and is a topic before
creating anything. It neither creates the parent nor imposes the subscriber's
desired topic settings. If the parent is missing, startup returns
`TopologyError::MissingExternalTopic` naming the configured topic. The owner
must provision it before the subscriber starts. Either subscription definition
can refer to an externally owned parent.

Ordinary topology startup is qualified locally against [Switchyard
`f1a8860`][atom]; initial SQL creation requires [Switchyard
`1220c36f`][atom-initial-sql] or equivalent support. The ignored
`servicebus_host_topology` and `servicebus_initial_sql_rule` tests select an external fixture through
`RADDLE_TOPOLOGY_ATOM_URL` (HTTPS on `localhost`), `RADDLE_TOPOLOGY_CA_FILE`,
`RADDLE_TOPOLOGY_BEARER_FILE`, and `RADDLE_TOPOLOGY_AMQP` (a numeric loopback
address). Use an empty broker with the documented Atom definition handler and
a separate AMQP listener configured for the test's Send/Listen SAS identity.
The qualified fixture used a private TLS CA and a Switchyard offline
management JWT. It does not establish managed Azure compatibility. Other
Switchyard conformance tests keep their `c7556195` dependency; that revision
does not expose the Atom network endpoint. This API does not create namespaces
or provision identities.

[atom-initial-sql]: https://github.com/DeandreT/switchyard/commit/1220c36f012a4d7bed1386a90e1a84b75d5b2f40

[atom]: https://github.com/DeandreT/switchyard/blob/f1a8860023b24601558a90977af373cd6e7345a4/docs/atom-entity-administration.md

### Node response and control queue lifetimes

Use `Definition::ResponseQueue { name }` or `Definition::ControlQueue { name }`
only for a dedicated node queue. Supply the physical name (for example,
`prefix.resolve("response.node", None)?`). These definitions request five
minutes of broker idle time before automatic deletion (`AutoDeleteOnIdle=PT5M`).
This is not a message TTL. Use `Definition::Queue` for application, retry and
dead-letter queues. A prefix alone never enables idle deletion.

`ensure` reads the stored definition on reuse, after creation and after a
create conflict. A missing or different idle lifetime fails startup with
`IdleLifetimeMismatch`. `SystemQueueStatus` reports the HTTP status if the
endpoint refuses the operation. Check Manage rights and broker support;
there is no fallback to creating a permanent queue. A failed verification
can leave the created queue in place. The client never updates or deletes
these queues, including on disconnect.

For data-only applications, omit `ensure` and have the owner provision the
queues. The ordinary Switchyard Atom profile at `b78c3909` does not support
`AutoDeleteOnIdle`; its ordinary queue tests do not demonstrate idle expiry.

## Subscription rules

`Connection::subscription_rules` opens the management link to an existing
subscription. It can create or remove an explicitly named rule and list a
bounded page of rules. Filter and action types use Service Bus's native AMQP
contract; broker support and permissions are required. Removing `$Default`
is explicit. None of these operations creates, deletes, or reconciles the
topic or subscription itself.

## Emulator and conformance

The opt-in `emulator` feature enables plaintext connections only to an explicit
numeric loopback address. It is not a production transport and cannot be enabled
silently through an inbound message or header.
Loopback connections retain the adapter's normal bounded retry policy, so
emulator conformance exercises the same refusal handling as production.

The separate `conformance` workspace pins a Switchyard revision and its required
toolchain. It exercises actual AMQP sockets on both memory and durable backends.
Run from that directory with `cargo test -- --test-threads=1`. Its failures remain
visible; a Switchyard result never substitutes for Azure qualification.

An independent [Microsoft emulator fixture](../conformance/microsoft/README.md)
runs the same adapter contract against Microsoft's official Service Bus emulator
without an Azure subscription. It is opt-in and uses disposable loopback-only
containers. This supplies an additional broker implementation for local
compatibility work, while Entra ID, cloud networking, WebSockets, and actual Azure
service qualification remain separate from emulator results.

The narrowly patched vendored clients are documented in
[THIRD_PARTY.md](../THIRD_PARTY.md). Git consumers retain direct paths through
azservicebus, the AMQP core, and its management/CBS wrappers; they do not need to
repeat this repository's Cargo patch tables. Keep those vendored directories
together when using a source checkout. Do not publish the adapter to a registry
with unpatched dependencies substituted for these sources.

## Ordinary Wolverine JSON and logical groups

With `wolverine-interop`, the [Wolverine 6.62 Azure mapper](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/Azure/Wolverine.AzureServiceBus/Internal/AzureServiceBusEnvelopeMapper.cs#L54)
maps `Envelope.GroupId` to and from SDK `SessionId` (AMQP `properties.group-id`).
On a non-session queue that field does not grant a session lock or promise ordering.
Only a session receiver owns a session; `Receiver::session_id()` reports the grant.

`HeldMessage::decode_wolverine` accepts a retained group on a primary queue
received through an ordinary link without native partition markers. It exposes
the group as untrusted `metadata.group_id` after decoding, never as `Dispatch`,
a tenant, a destination or a partition key. Loose application properties do not
supply that group. A service that omits the field yields no group. Session links
refuse application JSON in this profile, even if the field is missing. Grouped
subscriptions and dead letters remain outside this profile.

`WolverinePublisher::new` and direct `publish_wolverine` do not replay a received
group. To send one, use `WolverinePublisher::for_ordinary_queue_group` with a
trusted `GroupId` and one fixed alias provisioned as a **nonpartitioned,
non-session queue**. Verify that topology independently: an AMQP sender cannot
establish it. The adapter rejects other aliases, dispatch overrides, loose
group/partition/session markers and reply requests. A logical application group
does not select a shard, provider or queue. This is a single immediate send.
