# Service Bus transport

`raddle-servicebus` uses the AMQP 1.0 client in `azservicebus`. It supports
authenticated TLS or secure WebSockets, named outgoing endpoint aliases,
peek-lock queues and subscriptions, explicit message settlement and renewal,
and named or next-available session receivers with session renewal. Supply
existing queues, topics, and subscriptions.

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
