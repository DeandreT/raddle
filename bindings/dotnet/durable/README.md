# PostgreSQL producer admission

`Raddle.Durable` calls the separate `raddle_durable_v1_admit` export in
`libraddle_durable.so`. The producer performs blocking PostgreSQL admission.
The in-process bridge, its ABI and its package inventory remain independent.
Use an existing migrated Raddle database. The library neither migrates it nor
starts a broker, worker or handler.

Bind `PostgresProducer` to a trusted source, tenant, destination alias and
target. Use `PreparedAdmission.Create` with a stable `WireContract<T>`, UUID,
creation time, due time and optional expiry. Times use UTC Unix milliseconds.
Persist `Export()` in private producer storage **before** submission; supply
the same bytes to `Restore` after restart. Keep the connection URL separate.
The host authenticates and authorizes the route. The frame and its headers
are application data, never credentials. Only restore trusted snapshots.

### Numeric precision

`Create` serializes the supplied message once. `Restore` retains the original
snapshot bytes. At `Admit`, the native boundary checks each original JSON
number against the decimal value emitted by Raddle's stock JSON serializer,
including numbers nested in arrays and objects. A changed value returns
`Invalid` before opening PostgreSQL or consulting an existing replay key.
For example, `1.00000000000000001m` and `1.00000000000000002m` are both
invalid as JSON numbers. Ordinary values such as `0.1` and `12.500` can
round-trip even if their spelling changes. This check does not normalize
the stored envelope or change the stock distinction between `1` and `1.0`.

If precision or scale matters, define the contract field as a JSON string
and format it explicitly with invariant culture, e.g. `"1.00000000000000001"`.
String content participates in replay identity. Avoid rounding to `double`
before serialization: admission can check only the digits actually supplied.

Each call owns one runtime, one connection and one enrolled transaction.
`Dispose` withdraws admission and joins the current call. The 30-second
operation timeout can race commit; never infer rollback from a lost result.
Reconcile `Uncertain` by submitting the original snapshot. `Committed`
includes an identical replay and reports the original message ID. It says
nothing about publication, RabbitMQ confirmation, receiver ACK or handling.

`Scope::stage_idempotent` scopes `dotnet-admit-v1:<uuid>` by source and
tenant. Independent authenticated scopes have independent identity spaces.
Its content hash covers the wire contract, version, payload and the
`dotnet-admission-v1` header (remote flag, destination, creation, availability,
expiry). The public staging path owns job insertion and quota accounting.
Retain the idempotency key for the producer replay horizon. Pruning the key
ends its protection against redirecting the same ID to another destination.
Use `LocalQueue` for PostgreSQL pickup and `RabbitMqOutbox` for a remote alias
configured for the confirmed RabbitMQ publisher. Neither option sends inline.

## Confirmed RabbitMQ dispatch

Bind `RabbitOutbox` to the authorized `RabbitMqOutbox` route, PostgreSQL
URL and RabbitMQ vhost URL. Keep that binding stable across recovery. The
destination is the exact pre-existing queue name on the default exchange.
The bridge declares nothing. Use a durable queue and reserve this route
for this dispatcher; a general outbox worker can also claim remote jobs.
Call `Dispatch` with the saved prepared admission. Disposal joins the call.

SQLx checks source, tenant, destination, remote kind, UUID, canonical envelope
bytes (including the original schedule header) and expiry in both the expiry
sweep and the claim. PostgreSQL time must reach the original due time and
the current retry due time. `NoMatch` includes future, already active,
terminal and absent rows; it proves no send by this call. It says nothing
about earlier publication. Inspect the exact row if reconciliation is needed.

`Claimed` reports the job UUID. `Broker` records the actual transport outcome:
only mandatory persistent `Ack(None)` means `Confirmed`. A mandatory return
is `Unroutable`; a NACK, setup failure or local refusal is `Failed`. A lost
confirm is `Uncertain`. A deadline that already elapsed cannot synthesize
success. The adapter applies the remaining lifetime as AMQP expiration.
`Settlement` separately reports the fenced SQLx result. A return or permanent
refusal goes dead; transient failures retry up to the stored attempt limit.
The standard send timeout is 30 seconds, lease 35 seconds, outer operation
budget 50 seconds. A stale or uncertain mark after confirmation can yield a
duplicate. Keep the original snapshot and reconcile by the same identity.
`Completed` covers publisher confirmation only. Ingress custody, broker ACK
and consumer effects each have a separate outcome.

### Publisher controls

Use the same SDK and `InboxControls <mode> <private-directory>` in separate
processes. Provide the migrated disposable PostgreSQL URL on private stdin
line one and, except for `publish-seed`, the private AMQP URL on line two.
Use an isolated vhost, idle consumers, no competing outbox worker, sufficient
tenant quota and an independent SQL and broker observer. Use a fresh fixture
per scenario. The normal native build has five exports; the publisher crash control
requires a separately identified `confirm-crash-witness` build. Never deploy
that feature or an all-features build: it exits the process on confirmation.

1. `publish-seed` saves the frame and commits a job due in 15 seconds with
   one-hour expiry. Require one ready job, zero attempts and no traffic.
   Run `publish-empty` before due. Once due, run `publish-scope`: changed
   creation, availability and expiry must miss, and a foreign route must
   fail. Keep unrelated due and expired rows on the same alias as sentinels.
   Confirm no sentinel or original row changed.
2. With durable `orders.publish` present, `publish-confirm` must report
   confirmed/completed then no match. Check one persistent delivery with
   AMQP message ID equal to the saved UUID, exact stored envelope bytes,
   remaining TTL and the configured route. Compare the job ID, attempts,
   generation, status, fingerprint, envelope and ownership independently.
3. With the queue absent, `publish-return` requires returned/dead and no
   delivery. With a refused broker connection, `publish-fail` requires
   failed/retry. With a fixture that drops the confirm after accepting the
   publication, `publish-uncertain` requires uncertain/retry. After retry
   becomes due, restore connectivity and run `publish-confirm` on the same
   bytes. Account for both possible deliveries in the lost-confirm case.
4. Run `publish-crash` with the witness library and queue present. Require
   exit 86, one independently observed persistent delivery, and the exact
   active job with attempts=1, owner and lease intact, no completion.
   With the normal library, `publish-empty` before lease expiry must not
   send. After expiry run `publish-recover`: identical admission replay,
   same job, second generation and attempt, confirmed/completed, no lease,
   no third send. Compare both broker bodies and message IDs byte for byte;
   TTL may decrease. Verify one admission key and unchanged sentinels.
5. In another fixture, install a deferred constraint trigger on `raddle_jobs`
   that raises only on this job's update to `completed`. With the normal
   library `publish-mark-failure` must return `Confirmed` and `Uncertain`
   together. Verify the delivery and still-active claim independently.
   Remove the fixture trigger and follow the same lease recovery checks.

## RabbitMQ to durable local inbox

Configure `RabbitIngress<T>` with the approved remote route and wire contract
used by `RabbitOutbox`. Bind the existing `LocalInbox<T,THandler>` to the
receiver's `LocalRoute` and the same contract. Only the kind changes, from
remote to local. Use a dedicated, durable, non-auto-delete queue per
authenticated source, tenant and contract in a trusted vhost. Restrict writes
and bindings to that producer and restrict consumption to the intended
receiver. Use verified TLS. Source and tenant are absent from the wire;
the queue and its permissions establish them. Sharing the queue between
security domains or changing this mapping on restart breaks that guarantee.

`Receive()` uses the RabbitMQ adapter with explicit acknowledgement, prefetch
one, a two-second delivery wait and a 30-second operation budget. It attempts
one delivery and closes the channel. The caller owns the polling budget,
backoff and shutdown. `Dispose` withdraws new calls and joins the current
one. No transaction, delivery handle or managed handler spans this boundary.
The bridge accepts the confirmed publisher's canonical plaintext JSON,
persistent delivery mode, matching AMQP UUID, contract, version and original
remote schedule header. It checks creation, due time and expiry and preserves
the envelope bytes. Expired local work follows the store's expiry policy.

`Scope::stage_received` compares the admitted envelope and delivery options
under the tenant quota lock. Receipt identity is source, tenant, destination,
local kind and message UUID. A matching replay keeps the original job ID,
attempts, retry time and terminal state. Keep those jobs for the entire replay
horizon. The schedule header makes a changed due time a content conflict.

* `Stored` and `Duplicate` mean PostgreSQL committed. Only then can the
  adapter submit an individual ACK. `AckSubmitted` cannot prove the broker
  observed it. If settlement is `Uncertain`, allow redelivery on the same route.
* `Invalid` before intake has no settlement. Malformed deliveries and
  `IdentityConflict` request rejection without requeue. Configure a retained
  dead-letter route before use; RabbitMQ can discard rejected work without it.
  `RejectSubmitted` reports submission only.
* `Capacity`, `Unavailable` and uncertain custody never authorize ACK. Stop
  intake on uncertainty, reconcile by the same identity and resume on the
  same queue. Channel or connection loss returns unsettled work subject to
  broker expiry, retention and delivery limits. Back off on storage failures.

Broker and handler delivery are at least once within those limits. A crash
after a business effect but before handler settlement can repeat the handler.
Deduplicate the effect in the business transaction by logical consumer,
source, tenant and message ID. The transport cannot do that for the application.

### Ingress controls

Use the publisher fixture prerequisites, a fresh retained queue with a
private DLQ, an empty local inbox and no other receivers. Keep the original
`publish.json` and use separate `InboxControls <mode> <private-directory>`
processes. Provide the PostgreSQL URL on private stdin line one and AMQP URL
on line two except for `ingress-handle`, which takes only PostgreSQL.
Use the normal library except for the two specified witness processes.
Build each witness separately with only its named feature. Never deploy
either witness. Complete these checks before the original one-hour expiry.

For each case start with `publish-seed`, then `publish-confirm` after due.
The route is `orders-api` / `shop` / `orders.publish`, `order.placed` v3,
`Order(42)`. Independently observe queue depth, unacknowledged deliveries,
redelivery and the following rows. Compare local bytes and expiry with the
remote original, and initial availability with the saved `available_ms`.

```sql
SELECT kind,id,message_id,envelope,available_at,expires_at,status,attempts
FROM raddle_jobs WHERE source='orders-api' AND tenant='shop'
AND destination='orders.publish' ORDER BY kind;
```

1. `ingress-before-commit` with `ingress-before-commit-witness` exits 87
   after staging. After disconnect require no local job and one recoverable
   delivery. Restart with `ingress-store`: require Stored and ACK submission,
   one ready local row, attempts zero. Run `ingress-handle` and `ingress-empty`.
2. `ingress-before-ack` with `ingress-before-ack-witness` exits 88 after
   commit. Require one local row and one recoverable delivery. Before broker
   redelivery, run `ingress-handle` to completion. Record the completed job
   ID, attempts=1 and `ingress.effect` containing that ID. Restart with
   `ingress-duplicate`, then `ingress-empty`. Require the same completed ID,
   attempts, bytes and single effect, no ready work and an empty queue.
3. Force a deferred constraint trigger to raise on the fixture local INSERT
   at commit. `ingress-uncertain` must submit no settlement. Verify rollback
   and requeue. Remove the trigger and require `ingress-store`. Separately,
   fill the tenant quota with an unrelated pending job; `ingress-capacity`
   must leave no local insert and no ACK. Restore capacity and retry.
4. After `ingress-store`, send the same UUID and schedule with a different
   order number from an isolated fixture producer database through the same
   confirmed adapter. `ingress-conflict` must reject, preserving the first
   row. Separately inject malformed JSON or a mismatched AMQP message ID;
   `ingress-invalid` must reject without inserting. Observe the DLQ directly.
5. For lost commit response, interrupt the private database connection
   during COMMIT. Require `ingress-uncertain` and no ACK. Reconcile via an
   independent connection: restart with `ingress-duplicate` if committed,
   otherwise `ingress-store`. Either path must converge on one local job.

## Isolated admission controls

Use separate disposable, migrated PostgreSQL databases for `local` and
`remote`. Keep consumers and publishers off. Set `raddle_quotas.max_pending`
to 1 for tenant `shop` before admission. Use the pinned .NET SDK and a verified
private durable library. The control executable reads the database URL from
private stdin, never from a command argument. Run these modes as distinct
processes with the same private snapshot path and target:

1. `first <path> local` exclusively creates the snapshot and commits a
   scheduled order. From another connection verify one ready job and one
   idempotency row. Compare the job UUID, message UUID, canonical envelope,
   fingerprint, tenant/source, target, destination and due time on every read.
2. `restart <path> local` restores the snapshot and requires committed replay.
   Changed body, version, route, timestamps or expiry must conflict. Invalid
   scheduling, mismatched scope and use after disposal must fail. Verify the
   same single job, zero attempts and unchanged idempotency row.
3. `capacity <path> local` accepts the replay at quota and refuses a fresh ID.
   Verify no job or idempotency key survives for that refused ID.
4. Repeat with `remote` in the second database. Verify `kind='remote'` and
   no broker traffic. In a separate fresh fixture use `lost-result` instead
   of `first`. Keep stdin open, wait for independent visibility of the exact
   job, terminate and reap that producer before it records the result. Require
   no success output and run `restart` against the saved frame. This models a
   lost application result after commit, not a database protocol fault.
5. In fresh fixtures run `numbers <new-path> local` and the `remote` equivalent.
   Require `Invalid` from both typed and restored decimal pairs, before and
   after committing the same ID with `1.0`. Check one job and one key, with
   `lines[0].amount` equal to numeric `1.0` and `lines[0].text` equal to the
   complete string `"1.00000000000000001"`. Restored and `1.00` replays must
   commit; changing the amount to `1.25` or the final string digit must conflict.

This producer owns its transaction. It cannot enroll an EF Core connection.

## Hosted ordinary local inbox

`Raddle.Durable.Hosting` targets .NET 10 and references the ASP.NET Core
shared framework. It is separate from the in-process host and loader package.
Use a matched, trusted durable library with all three durable exports. The
local ABI and packaged v1 loader do not resolve or authenticate this image.
The application supplies trusted database configuration and an authorized,
dedicated source/tenant/destination for one wire contract and version.

```csharp
builder.Services.AddScoped<OrderHandler>();
builder.Services.AddHostedService(provider => new LocalInbox<Order, OrderHandler>(
    provider.GetRequiredService<IServiceScopeFactory>(),
    provider.GetRequiredService<IHostApplicationLifetime>(),
    new ProducerRoute("orders-api", "shop", "orders", DurableTarget.LocalQueue),
    new WireContract<Order>("order.placed", 3), postgresUrl,
    result => Console.WriteLine(result)));
```

The service polls serially. `claim_scoped_inbox` uses the ordinary claim engine,
database time, route filters and ordinary custody predicates for both pickup
and the bounded expiration sweep. A claim commits a new owner, generation and
attempt. No PostgreSQL connection or transaction spans managed code. The
claim response contains the job UUID and original canonical envelope, including
message UUID, creation time, correlation, causation, headers and payload.
Source and tenant come from custody. `LocalDelivery<T>.Envelope` is an owned
JSON snapshot. No native callback invokes the handler.

Native code retains the exact `Claim` and connection options behind a random
16-byte single-use token. Never persist the token or use a message UUID as
authority. Each operation owns a short-lived runtime and connection pool,
with a 15-second I/O budget. The process retains at most 64 claims; later
polls discard expired entries. A failed handoff can leave an active lease.
`Empty` only means this poll returned no work. See `native/include/raddle_durable.h`
for status codes. Claim, handler decision and committed settlement are distinct.

The host creates and asynchronously disposes a DI scope per typed attempt.
Register the handler as scoped. Completion follows successful scope disposal.
An exception, including disposal failure, requests retry through the existing
Rust backoff and attempt budget. Exhaustion goes dead; an explicit rejection,
wrong contract/version or null typed body goes dead without retry.
During typed deserialization only, `JsonException`, `ArgumentException`,
`FormatException` and `OverflowException` reject the payload on that attempt.
Other conversion exceptions such as `IOException` request bounded retry;
out-of-memory and access violations propagate. `InboxResult.ConversionErrorType`
reports the exception type without its message or payload. Conversion failures
never invoke a handler. Shutdown still overrides any pending decision with
forget. Native errors, envelope and route checks remain outside this policy.
An invalid stored envelope is rejected by Rust before dispatch. Handled and
failed settlements lock the exact owner and generation, recheck custody,
lease and expiry, and only report the result after commit. A stale or locked
claim cannot change a successor. There is no lease renewal. Choose a lease
long enough for normal processing (default 35 seconds). A slow handler may
overlap the next attempt.

Stopping withdraws polling and signals the handler. If observed before
settlement, cancellation forgets the token and leaves the attempt active;
another claim can recover it after lease expiry or sweep it dead at expiry
or exhaustion. Shutdown joins the in-flight call, handler and scope even
when the host budget expires; handlers must cooperate. Once settlement
starts it is joined, even during shutdown. A process loss after effects can
cause redelivery. `Unavailable` before settlement leaves the lease to expire.
`Uncertain` stops the pump: inspect durable state before resuming. Use a
nonblocking result observer; do not synchronously stop the host from it.
Effects must be idempotent per logical consumer and message identity.

## Restart and settlement controls

Use a private migrated PostgreSQL database, no other workers, and a new
private directory. Supply the database URL on private stdin to each process.
Run `InboxControls seed <directory>` to completion, then start a distinct
`InboxControls consume <directory>` process. Only the first admits messages.
Compare job and message IDs, attempts and status independently before and
after consumption:

```sql
SELECT destination,id,message_id,status,attempts,last_error,owner,lease_until
FROM raddle_jobs WHERE source='orders-api' AND tenant='shop' AND kind='local'
ORDER BY destination;
```

Require seven ready rows with zero attempts before consumption. Afterwards
`orders.success` completes once; `orders.retry` fails before writing and
completes on attempt two; `orders.reject` dies on attempt one and
`orders.exhaust` dies on attempt five without effects. `orders.cancel`
writes once, blocks through shutdown, forgets the late answer and deduplicates
the effect on attempt two. `orders.late` and `orders.late-fail` hold a second
owner live while the old handler reports success or rejection; both old
settlements must be stale and the second must complete. Require null owners
and leases and unchanged UUIDs. The fixture uses exclusive files solely to
observe effects. It does not provide transactional business integration.

In a fresh fixture with capacity for four jobs, run `InboxControls conversion
<directory>` with the same private stdin convention. One host consumes four
valid JSON bodies on `orders.conversion`. The validating constructor (`-1`)
and converter (`-2`) must each reject once. A converter dependency failure
(`-3`) must retry four times and exhaust on attempt five. The following
healthy order (`42`) must complete once on that same pump. Match the printed
UUIDs to the query above: three dead jobs and one completed job, no active
leases. Require exactly one handler call and only the healthy UUID's effect.

Remote RabbitMQ publishing, confirms, ingress ACK and broker recovery remain
outside this local consumer. EF Core business writes and a provider outbox
row require a separate EF/Npgsql-owned transaction, atomic SQLx transfer
into Raddle, and consumer deduplication. Managed handler effects do not share
the PostgreSQL settlement transaction.
