# Service Bus transport

`raddle-servicebus` uses the AMQP 1.0 client in `azservicebus`. It supports
authenticated TLS or secure WebSockets, named outgoing endpoint aliases,
peek-lock queues and subscriptions, explicit message settlement and renewal,
and named session receivers with session renewal. AMQP connections use existing
entities. An application can separately opt into [startup topology](#explicit-startup-topology).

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

Receiving does not imply acknowledgment. A `HeldMessage` remains bound to its
receiver until a successful complete, abandon or dead-letter operation. Decode
errors retain the lock so poison messages can be deliberately dead-lettered.
Commit database custody before calling `complete`; if commit or completion is
uncertain, retain the stable message identity and rely on inbox deduplication.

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
