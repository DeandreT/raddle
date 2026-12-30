# Explicit endpoint policies and payload encryption

`raddle-policies` and `raddle-crypto` are opt-in native Rust components.
`raddle-messaging` binds policies to actual Host-owned local queues and durable
endpoints through explicit registration. Neither component changes the legacy
`Runtime` or PostgreSQL `Worker` defaults. Encryption still requires an explicit
ingress/transport boundary.
These contracts are not a claim of complete Wolverine parity or .NET wire
compatibility.

## Failure policy ownership

Build a `PolicySet`, move it into `PolicyExecutor`, and bind each execution to a
`PolicyExecutorDriver` that owns one active delivery. `Execution` supplies the
configured endpoint, stable contract, direction, actual attempt counters,
monotonic clock, jitter sample and explicit replay authorization.

For handling, the first matching message rule wins, then endpoint rules, then
global rules. For sending, endpoint rules precede globals; handler rules do not
apply. A matching exhausted rule does not fall through. Filters match exact Rust
error types, predicates, bounded source chains and Boolean combinations. No
Display-string type matching is implied.

`PolicySet::terminal` and `terminal_for_message` add handling-only error
filters. Any match vetoes a selected retry, including its repair and pause.
The queue dead-letters that failure without counting it as a replay refusal.
An already selected discard or dead letter still applies. Inline invocation
returns the original error without running recovery. Queue descriptions list
the applicable terminal filter scopes without evaluating predicates.

Finite `Plan` slots follow the original failed attempt: two recovery slots allow
at most three actual executions. `Tail::Terminal` is discard or dead-letter;
`Tail::Repeat` explicitly opts into indefinite recovery. Pauses decorate the
whole step, including repeated tails. Jitter applies once at the rule level and
never shortens cooldown or scheduled delay. `AttemptCounters` keeps sending and
handling independent.

The executor applies interruptible cooldown, endpoint pause and atomic custody
transitions. It does not call an arbitrary handler again. `RetryInline` requests
another execution from the driver owner. Queued actions do not silently apply
to inline invocation. A closed stop channel or a true stop value retains
custody; a false notification is not cancellation.

The memory driver supplies OS-random rule jitter samples by default;
`with_jitter_source` installs a deterministic application-owned sampler.
One sample is drawn per failed attempt. The rule independently jitters each
original cooldown/scheduled delay and listener pause once with that same sample;
it never jitters their sum or a duration already jittered by another component.
Pause and recovery delays retain their separate clocks/effects rather than
becoming an additional sequential wait.

`ReplaySafety::Never` is the default. `Idempotent` means the application guards
effects with a stable key; `Transactional` means all failed-attempt effects
really roll back. `AtLeastOnceSend` authorizes duplicate-capable publication,
not repeated handler effects. A database transaction cannot roll back file or
network writes.

## Executable memory endpoint

`InMemoryEndpoint` is an actual bounded volatile queue with a single owned
active claim, queue-tail requeue, due times, endpoint pauses, retained terminal
state and explicit failed-item retry. A failed sibling never replays successful
deliveries. Terminal retention counts against configured capacity; recreate or
externally archive an endpoint deliberately rather than silently evicting
duplicate-protection state.

Cancellation leaves `MemoryStatus::Interrupted`, not completed or dead-lettered.
Resumption requires `resume_interrupted` with explicit repeat authorization. If
the caller drops `run_once` itself, call `recover_interrupted` first; this does
not infer that uncertain effects are safe to repeat. No background task or
unbounded waiting queue is created.

Receive circuits are endpoint-local, bounded rolling samples. Defaults are ten
samples, a 15% failure ratio, ten-minute tracking and five-minute pause. Include
and exclude filters apply before sampling; exclusions and shutdown are not
successful samples that dilute failure ratios. Tripping clears observations.
After cooldown one probe is admitted; success resets, failure pauses again,
and cancellation releases the probe without sampling it.

### In-process rate limits

`Quota` implements bounded token buckets, fixed windows, exact sliding windows
and RAII concurrency permits. Register a quota with `ScopedQuotas::endpoint`
or `ScopedQuotas::message` and attach the registry with `with_quotas`. The
configured endpoint rule takes precedence over the message contract fallback;
the two rules are not combined. Incoming headers cannot create rules.

Ordinary dispatch acquires **one permit per execution attempt**, including
inline retries. If a time-based quota refuses admission, the endpoint retains
the delivery without counting a handling attempt and defers it to the next
known eligibility time. To share one allowance across independently configured
buses in the same process, register clones of the same `Quota`. A separately
constructed quota has its own counter, even if registered under the same
string key.

`Quota::new(QuotaKind::FixedWindow { .. })` keeps the elapsed-time default.
`Quota::fixed_window_utc` opts into wall-clock windows aligned from
`0001-01-01T00:00:00Z`, the origin used by [Wolverine V6.62.0's fixed-window buckets][wolverine-rate-buckets].
`Quota::fixed_window_utc_with_clock` accepts an explicit wall clock. Endpoints
translate the remaining wall time to their local scheduling clock. UTC alignment
does not share counters between processes; there is no distributed or SQL
Server-backed rate store or time-of-day override.

`Quota::acquire_quantity` is a direct **elapsed fixed-window** counter operation.
It accepts a positive `NonZeroU32` and returns `FixedWindowAcquisition` with the
admission decision, total count (including denied quantities), and retry time
on denial. It does not wait, schedule work, or change dispatch's unit cost.
Use one explicit elapsed clock across clones of that counter, and do not mix it
with endpoint-owned clock sampling. UTC quotas do not accept this weighted API.

Concurrency admission is held only for the actual operation and released before
recovery/cooldown, cancellation or future drop. A retry must acquire its own
permit, never a second permit while holding the previous one. Time quota refusal
does not advance attempts or enter receive-circuit observations. A quota-denied
half-open probe is released; interrupted probes remain explicitly recoverable
without being treated as failed samples.

[wolverine-rate-buckets]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Wolverine/RateLimiting/IRateLimitStore.cs#L11-L21

## Terminal and unknown-message paths

`FailureDisposition` separates retry, discard, dead-letter and expiry.
`ExceptionNode::capture` requires an application redactor, bounds every summary
to 1024 UTF-8 bytes, and caps the causal graph at depth ten, including cycles.
`Fault<M>` retains original message identity, counters, time, configured source,
application-resolved tenant and original untrusted headers. Its Debug output
does not expose the message or tenant.

`FaultOptions` is opt-in. Handler DLQ/expiry are eligible; discard is separately
opt-in. Sending, unknown-message and cryptography failures bypass fault
generation. Drivers carry trusted recursive-fault attribution out of band; the
reserved native `raddle.fault` contract is also suppressed. A forged header does
not grant or remove bypass status.

`TerminalFaultPublisher` publishes a typed fault only after memory-driver
terminal settlement. Publication is best-effort, not atomic with DLQ, and a
failed fault publication logs a payload-free warning without retrying the
original. Durable drivers must preserve this ordering and independently define
their post-settlement publication hook. Expiry eligibility exists in
`FaultOptions`; the memory queue does not implement message deadlines.

For an ordinary PostgreSQL policy endpoint registered with best-effort faults, a decoded
handler failure can expire during an inline retry. After rollback, retry
admission checks the live owner, generation, handling count and cleared
uncertainty under lock. Only a committed expiry sends `Expired` with the
previous typed error and count. Rust's `FaultOptions::enabled` includes expiry;
`include_discard` controls deliberate discard. Wolverine V6.62.0 routes expiry
through its discard option. Cancellation before admission, lost ownership,
uncertain commits and later expiry sweeps do not authorize a send. Initial
expiry stays silent and grouped claims retain their separate admission rules.

### Transactional typed faults

`DurableEndpoint::handle_policy_with_durable_faults` opts a single ordinary
PostgreSQL policy handler into remote outbox delivery. Give it `FaultLabels`
and `DurableFaultRoutes::new("alerts")`. Configure the outbox sender for every
alias. `with_reply(&caller, "responses")` authorizes one additional alias for
the authenticated `TrustedOrigin` tenant/source pair (up to 256 pairs).
Only an exact `raddle-response-to` match for that persisted pair adds a
reply. Missing, mismatched or unauthorized requests leave publication alone.
The registration is independent of bus response routes and request tokens.
It does not complete a request/reply waiter.

After handler rollback and cleanup, the selected dead letter (including
replay refusal) stages a single `Fault<M>` identity, once per distinct alias.
The original ID is the cause and supplies correlation when none existed.
The receiving endpoint and persisted tenant identify the fault. Subscribers
can read the original message and headers inside the body; grant access
accordingly. The outgoing envelope carries the automatic fault marker and
does not inherit reply instructions. The typed error supplies bounded labels.
For inline retry expiry the store first verifies the live, rolled-back
attempt under lock and stages `Expired` with the previous handling count.
Initial expiry, later sweeps, discard, scheduled retries, unknown input and
non-handler failures produce no durable fault. Grouping and recursive fault
registrations are rejected.

The fenced dead letter and all outbox rows commit together. Preparation,
quota or staging failure returns an error without a partial disposition.
An unresolved handling marker still requires reconciliation. A failed
expiry transaction leaves the previous rolled-back attempt unchanged;
a later sweep cannot reconstruct its error. Reconcile uncertain commits
before intervening. There is no post-commit best-effort copy. The sender
retries each destination independently under normal outbox rules; consumers
must tolerate duplicate transport deliveries. Sender failure cannot replay
the original handler. Existing `handle_policy_with_faults` and
`handle_policy_with_labeled_faults` retain their post-commit behavior.

`UnknownMessageHandler` executes ordered missing-handler observers even when
one observer fails, then settles through the active driver. Default is discard;
DLQ is configurable. Tracking is bounded, redacted in Debug and retains exact
original bytes. Observers must tolerate duplicate observation after custody
I/O uncertainty. This is distinct from an unregistered typed local Request.

## Authenticated encryption

`EncryptionCodec<P>` owns an asynchronous `KeyProvider`. `RotatingKeys` is a
bounded real provider for application-managed keys: key IDs are immutable,
activation retains historical keys, explicit retirement refuses the active key,
and no implicit global cache or background task exists. `SecretKey` is private,
nonserializable, redacted in Debug and zeroized on Drop. Expanded AES and hash
state zeroization is explicitly enabled in the RustCrypto dependencies. The
application must clear any key-byte copies it imported.

Retired IDs remain permanently reserved for the ring's lifetime, including
across clones, even if reinsertion proposes identical bytes. Retirement frees
live-key capacity but not the finite ID history. `RotatingKeys::new` permits up
to 4096 successful lifetime IDs; `with_lifetime_id_budget` configures a budget
between live capacity and 65536. Exhaustion refuses new insertions without
replacing active keys or evicting reservations. Rejected insertions spend no ID
budget. The metadata is therefore bounded, not an unbounded tombstone set.
Applications replacing a ring or implementing an external provider must retain
key-ID uniqueness across provider lifetimes while historical ciphertext exists.

Encryption uses RustCrypto AES-256-GCM with a fresh 96-bit nonce from the OS
CSPRNG for every encode. Random nonce uniqueness is probabilistic, not a global
nonce registry or replay defense. Providers must enforce appropriate key-use
and rotation limits across processes. No KMS adapter is implied.

Native framing replaces only the payload with a versioned structured object.
The wire copy preserves identity, creation time, correlation, causation, contract,
version and headers. It is validated again through `Envelope::from_slice` with
explicit encoded byte/header limits; ciphertext/base64 overhead counts against
the same wire limit. The local live envelope is never mutated.

The `raddle-aes256gcm-v2` frame's exact AAD encoding is a JSON tuple in this
order: format marker, original UUID, contract name, schema version, UTC creation
time, optional correlation UUID, optional causation UUID, all application
headers, optional native fault source contract, key ID and inner content type.
Headers serialize in their `BTreeMap` key order; UUID/time values use the same
typed serde representation as `Envelope`. The fixed tuple and sorted map make
AAD independent of incoming JSON field order or whitespace and of serde_json's
optional object-order feature. Inner content type is `application/json`.

No application header is excluded: crypto metadata lives only in the payload
frame. Broker delivery tags, redelivery flags, lock tokens and mutable delivery
options are outside the immutable envelope and outside AAD. Changing UUID or
other stable metadata without the key invalidates the tag before staging,
preventing an identity-rewriting replay from bypassing inbox deduplication.
Exact unchanged replays still need inbox duplicate protection and its retention
policy. Integrity does not authorize the sender's original tenant/header values
or prove membership. The `format` payload field with the `raddle-aes` prefix is
reserved for codec framing. There is no public caller-selectable nonce API.

This stronger native immutable-metadata contract is deliberately distinct from
the pinned Wolverine encryption behavior, which does not authenticate ordinary
outer headers. It is not a .NET binary/framing compatibility claim.

Send selection and receive requirements are independent: none, all, or selected
stable contracts. Native `Fault<M>` values currently share `raddle.fault` as
their wire contract, so any nonempty selective policy conservatively protects
all native faults. Plaintext fault bodies cannot downgrade requirements by
forging `source_contract`. Exact per-generic-fault selection requires a future
distinct typed fault registry and is not claimed by this framing. Unknown keys,
wrong keys, malformed framing, metadata/tag tamper,
oversized messages and required plaintext fail before typed body decoding. The
receiver owner must dead-letter crypto failures directly, bypassing handler
retry policies and terminal faults.

`EncryptedTransport<T, P>` implements confirmed `Transport`: encode finishes
before publication begins; success means the underlying publisher confirmed
acceptance, not handler completion. `publish_encrypted` retains detailed crypto
versus transport errors; the base `Transport` surface maps crypto errors to
`Rejected`. Run `receive` or `EncryptionCodec::decode` before dispatch. Dropping
a codec operation cancels a pending provider future without caching partial
results. `into_parts` permits explicit transport shutdown.

Always decrypt and validate **before** durable inbox comparison or staging.
Fresh random nonces make two wire copies of the same original identity differ;
key rotation changes them again. The canonical durable envelope must be the
byte-identical recovered original, not ciphertext, or legitimate retries cause
`IdentityConflict`. Immutable delivery fingerprint inputs also need to stay
stable across intake retries; do not replace their original available time with
processing-time `now` for every duplicate. Crypto refusal must create neither
an inbox row nor a handler attempt. The `postgres-tests` feature exercises this
ordering against SQLx-created isolated databases; combined with `rabbitmq-tests`
it receives repeated confirmed publications through the actual broker adapter.

## Integration boundaries

### Application-owned policy execution

`PolicyQueueBuilder::handle::<M, E, _, _>` registers a local typed handler/error;
`scoped::<M, H>` uses the complete existing scoped pipeline against PostgreSQL.
Build the queue, register its sending handle with `BusBuilder::policy_queue`,
route messages to its configured name, and attach its sole runner to `Host`.
Send/Publish acknowledge bounded volatile custody, not handler completion.
Each queue is sequential. Independent named queues provide independent owners.
Capacity includes retained terminal identities; no implicit eviction weakens
failed-only replay or duplicate protection. Identity reuse with different
canonical input or trusted origin is refused. A matching duplicate is a no-op.
Shutdown joins pre-commit cancellation/rollback/Finally/disposal and retains the
interrupted state; process death still loses the entire volatile queue.
Queue-tail recovery merges custody accepted while the prior handler was running
before choosing the recovered item's tail position. Newly accepted siblings do
not get overtaken merely because they were still in the receiving buffer.

For durable execution, call `DurableEndpoint::policies(EndpointPolicies)` before
registering `handle_policy::<M, H>`. Apply migration 009 explicitly first. Do not
mix legacy and policy workers against the same subscription. This opt-in retry
budget replaces `Delivery::max_attempts` and legacy backoff for that subscription;
expiry, trusted source/tenant, partition fencing and inbox/outbox atomicity remain.
Concrete `H::Error` values reach policy filters directly. Other scoped failures
retain their typed `Failure<H::Error>` classification. Every attempt constructs
fresh resources and runs the original pipeline, including cleanup. Post-commit
flush/callback/cleanup errors remain committed successes and never replay a parent.
Strict execution distinguishes a PostgreSQL transaction rejection from uncertain
completion. A server `ERROR` with integrity SQLSTATE class `23`, serialization
failure `40001`, or deadlock `40P01` from the fenced completion/COMMIT path cannot
have committed the root. It remains an order-local `Failure::Database`, allowing
policy disposition without terminating the receiving service. Shared completion
prerequisites are diagnosed separately: PostgreSQL ERROR
SQLSTATE class `42` (query/schema/access), `3F000` (invalid schema), `0A000`
(unsupported feature), and `25006` (read-only transaction) remain shared
`Failure::Database` errors that propagate to the Host. They are not suppressed as
one delivery's lost connection. This diagnosis does not attest rollback or clear
tainted custody; recovery still needs independent verification and authorization.
Other commit errors, including connection loss and statement-completion-unknown
`40003`, and all failed rollback attempts use `UncertainDatabase` and bypass
handler recovery.
After a successful pre-commit rollback, invalid
returned intent, identity conflict, capacity refusal and SQL data/integrity/
transaction-rollback errors remain order-local policy failures. Genuine backend
or schema failures still propagate as infrastructure errors; one malformed
outgoing intent does not stop unrelated orders or receiving owners.

Immediate/cooldown retain the live claim; requeue/schedule release it at the SQL
queue tail with the same identity and counters; discard retains a completed
tombstone, while dead-letter retains quarantine. Pauses are endpoint-local and
durably recorded. Every actual attempt reacquires quota and circuit admission;
quota refusal does not consume a handler attempt or circuit sample. Quotas and
circuit observations are process-local, not distributed limits. Existing in-flight
attempts are not retroactively cancelled when a pause is selected.
Durable receive circuits currently require sequential execution: combining a
circuit with endpoint parallelism greater than one is rejected at registration.
This prevents late concurrent observations from resolving another attempt's
half-open probe. Parallel durable queues without circuits remain supported.
Managed quota admission uses one quota-owned monotonic clock shared across quota
clones, including endpoints started at different times. Clock sampling and
admission are serialized together; retry delays are translated into the receiving
endpoint's scheduling clock. Direct explicit-clock `Quota::acquire` remains
caller-controlled; do not mix that clock domain with managed `acquire_current`
calls on the same quota state.

All retry registration requires an explicit `ReplaySafety`. A SQL scope alone
does not authorize repeating external effects, OnException or cleanup effects.
`Never` refuses recovery rather than replaying an arbitrary operation. Sending-only
`AtLeastOnceSend` is rejected when registering a handling endpoint. Durable
attempt entry records a conservative uncertainty marker before business work;
only a proven failed transaction (joined rollback or known server rejection)
authorizes policy recovery, still subject to explicit replay safety. Commit/rollback I/O
failure or a crash during an attempt leaves recovery blocked, even after lease
expiry. An operator must reconcile and explicitly call the tenant-scoped audited
`Store::recover_policy_uncertain` with `PolicyRecovery` before retrying. This is
deliberately conservative even for SQL-only crashes. A small crash window between
attempt recording and handler entry can consume a policy slot. Inspection's
legacy attempt field is separate from the persisted policy handling counter.

Uncertain recovery locks the matching active tenant job and then its attempt
record before sampling effective caller time. The lease must have expired, the
whole message must still be live, and the uncertainty marker must still be set
after actual pool/job/attempt-row waits. Denial leaves custody, counters, marker
and audit unchanged. Authorized recovery uses that same post-wait microsecond
timestamp for scheduling and audit, without mixing in server wall time. Audit
validation and shared database errors still propagate rather than becoming a
false denial. Recovery never relaxes the active-status or tenant boundary.

After confirmed rollback, replay authorization and any successful repair, an
ordinary durable cooldown records its due time and clears attempt uncertainty
in one fenced transaction before waiting. The owner retains its lease and
partition position. If it stops or loses ownership, another owner can claim
the same job only after both the lease and the remaining cooldown expire.

Lease expiry during cooldown or asynchronous cleanup can end this owner's retry
permission. Stale ownership affects only that claim, never the Host's cancellation
signal or healthy siblings. The owner cannot extend an expired lease or clear a
successor's uncertainty marker. A scoped post-admission uncertain commit or
rollback retains only the affected delivery, logs a payload-free error, and
bypasses ordinary retry and circuit failure samples. It does not stop the Host
or cancel sibling services: healthy current and newly arriving work use fresh
scopes. SQL custody keeps its uncertainty marker and requires audited operator
reconciliation; no success acknowledgement or automatic lease-recovery replay
is invented. Claim counts returned by `run_once` are observations, not business
successes.

The local policy runner retains uncertain work as `Interrupted` in its existing
volatile custody. It does not claim a durable taint record or audit trail. Only
an explicit `resume_interrupted` safety authorization, after reconciliation, can
resume that identity; duplicate submission and ordinary dead-letter retry cannot
bypass it. Completed siblings remain completed. Process exit still loses this
volatile custody.

Shared claim acquisition, fresh-scope admission, custody-driver and other genuine
infrastructure errors still propagate. A real shared database outage is detected
by the next actual claim or scope admission; an isolated admitted attempt's lost
connection is not treated as proof that the entire database is unavailable.
The transaction pipeline still joins its commit/rollback attempt and Finally/
disposal before handing the uncertain result back to its runner. A successful
root's post-commit failures remain successful roots and never enter this
uncertainty or root-retry path.

Policy custody operations preserve the supplied caller clock and advance it by
monotonic elapsed time from method entry through connection-pool and row-lock
waits. They do not substitute the database wall clock or take the maximum of two
unrelated clock domains. Comparisons use PostgreSQL microsecond precision.
Attempt admission and `policy_execution` check both the live lease and the whole
message's `Delivery::expires_at` after actual waits, before exposing a scope for
business work. Expired input is not acknowledged as success: custody remains
recoverable or is quarantined by normal expiry handling. Settlement may still
dispose of an expired message under a live claim; it never authorizes new business
execution after message expiry.

Both queue owners support independent `UnknownMessageHandler` configuration.
Unknown input defaults to discard and runs missing-handler observers, bypassing
ordinary handler retries/counters. Invalid known bodies are quarantined; ingress
cryptography remains a pre-custody boundary. Trusted attribution comes from the
independently supplied `TrustedOrigin`, never envelope headers. Unknown tracking
at this canonical application boundary retains canonical envelope bytes, not the
original encrypted/framing bytes.

For local requests, register `BusBuilder::local_invoke_policy` with explicit
replay authorization. The invocation deadline covers recovery and all retries.
`Plan::do_then_retry(n, ...)` counts the original; exhaustion returns the typed
handler error for Invoke and dead-letters queued work. `with_recovery` attaches
an action to a one-based finite slot; inline use requires `Stop` or `TryAgain`.

Return `DriverError::RecoveryFailed` for an application repair that failed.
Invoke returns the original typed error. On a managed queue, either that failure
or an expired callback deadline retains the original for explicit reconciliation:
`Interrupted` in memory, or the active uncertain PostgreSQL attempt. No automatic
retry, success, or dead letter is inferred. A memory action has its own queue
timeout; durable actions use the remaining attempt budget after rollback. Stop
interrupts the action without reporting a repair failure. Callbacks must yield
and be cancellation-safe; dropping a future cannot undo external effects.
On unwind builds a panic constructing or polling a queued handler repair also
retains that delivery. This cannot contain a process abort.
`Custody` and `Invalid` remain infrastructure errors, not order-local failures.

These queue registrations do not apply policies to remote sends,
the legacy `LocalQueue` or the legacy SQL worker. They do not add broker-native
custody, distributed quotas/circuit observations, or resumable AfterCommit callbacks.

`OutboxWorker::with_sending_policies` uses the first matching endpoint or
global rule for a registered remote destination. A finite `with_recovery`
slot receives the transport error for that send attempt. `do_then_retry`
counts the original send. A delivery's own attempt limit can end retry
earlier. Matched failures bypass the fallback circuit. Only successful
repair permits the selected pause and transition.

Before running a repair, the worker commits an uncertainty marker without
incrementing handling attempts. The `RetryPolicy` repair timeout and stop
signal cover pool admission, row locking, guard commit and the callback.
Before commit, cancellation rolls the guard transaction back and leaves
the original claim under its existing lease. An unknown commit outcome
never authorizes the worker to start the callback or release the claim.
The callback must yield and tolerate cancellation. Stop during an unconfirmed publish
returns the unsent claim. Stop during repair, failed repair, timeout or lost
settlement leaves the failed send guarded against automatic replay. After
reconciling both publication and repair effects, use `recover_policy_uncertain`
on the expired lease to authorize another eligible send, or explicitly audit
a discard with `discard_and_release_outgoing`. Ordinary maintenance release
cannot authorize replay. No transaction stays open across the callback.

`DurableEndpoint::handle_policy_with_faults` opts a typed handler into one
best-effort `Fault<M>` send after its application error reaches a committed
dead letter (or an explicitly enabled discard). The configured transport gets
the persisted tenant, not a header. Authorize the destination for the original
message and headers; the exception summary is fixed. Publication is bounded by
the endpoint attempt timeout and is not atomic with settlement. Failure,
interruption or lost confirmation can leave no confirmed notification; none
reopens the original. Ordinary `handle_policy` does not publish faults.

A bus adapter must retain one active delivery across `RetryInline`, advance the
appropriate counter only when actual execution starts, preserve counters across
scheduled/requeued work, and honor endpoint-local pauses. It must select
fault/unknown/crypto bypass paths before ordinary handler policy application.
After confirmed sends it must settle only that delivery. A cancellation is not
a send failure or a receive-circuit observation.

The legacy PostgreSQL `Store::fail` implements its own bounded backoff and
`Scope::commit` completes its active claim. These public methods do not express
exact scheduled times, queue-tail movement, indefinite retry, independent
persisted counters or endpoint pause state. A faithful durable driver needs
coordinated fenced Store operations. The application durable endpoint uses the
dedicated `endpoint_policies` operations; it never emulates those guarantees with
unfenced direct SQL or by completing an unsent delivery.

The opt-in `rabbitmq-tests` feature enables a disposable-broker test using an
existing `RADDLE_RABBITMQ_TEST_URI`. It declares and deletes only run-unique
input/dead-letter queues and their dead-letter exchange. Crypto failures are
rejected directly into that configured DLQ without handler attempts. No cloud
resource, pipeline, global tool or proprietary binary is needed.
Native tests and broker framing do not qualify Wolverine's .NET serializers;
cross-runtime key-provider/framing interoperability is a separate track.
