# raddle-kafka

Native Kafka publishing uses configured topic aliases and actual broker delivery
reports. The adapter disables automatic topic creation and does not implicitly
create or delete objects. Supply application-owned native TLS/SASL settings and
select a security protocol explicitly; raw record headers are not tenant or
authentication authority.

`Publisher::publish_record` preserves native binary keys, duplicate headers,
null versus empty header values and real keyed tombstones. `publish_keyed` sends
the existing raddle envelope without mutation. `raddle::Transport` success means
Kafka accepted the record with `acks=all`, not that a consumer handled it or that
replication exceeds the topic's configured in-sync-replica requirements.

With `wolverine-interop`, register `wolverine::WolverinePublisher` as the
MessageBus remote for a one-way Wolverine route. It rejects native reply
markers before encoding, while preserving correlation and causation as
`correlation-id` and `parent-id`. It encodes the bus envelope's
original identity and waits for the configured publisher's delivery report.
The `phase2_wolverine_kafka_peer` example's `--mode application` uses two
distinct fresh single-partition topics on `127.0.0.1:PORT`. It holds the
inbound record across registered inline dispatch. A separate unsubscribed
client checks the group's uncommitted position before dispatch and after
handler success, then the exact next offset after `complete`. The two sends
are independent originals, not a request/reply exchange.

Add `--fail-first` to `--mode application` to fail the first valid inbound
handler before its effect. The caller closes the receiver without completing
the record, then opens a new receiver in the same group. The probe checks
that the offset is still uncommitted after failure, after close and on
redelivery. Only the same topic, partition, offset, key and sender UUID can
reach the successful dispatch. The single-record watermark stays unchanged;
the group advances to offset 1 only after the typed effect and completion.
This is explicit receiver recovery, not an automatic handler retry or an
exactly-once guarantee for arbitrary application effects.

Native delivery timeouts and cancellation are uncertain. Kafka idempotence is
opt-in and protects native producer retries, not separate application submissions
or new producer sessions. Retain the original message identity and use durable
inbox duplicate protection where required. Admission and native queue bounds are
separate so abandoned caller futures cannot build an unbounded native backlog.
When idempotence is enabled, `Publisher::connect` refuses explicit settings
that disable all-ISR acknowledgments or retries, or allow more than five
in-flight requests. Both native names and their aliases are validated.

### Wolverine 7.4.4 producer defaults

Use `Publisher::connect_wolverine_v7(native, limits, routes)` with an
application-owned `rdkafka::ClientConfig`. `Publisher::connect` keeps its
existing defaults. The V7 constructor enables idempotence, five in-flight
requests, all-ISR acknowledgements, zero linger and a 1 MiB `batch.size`.
Raddle's record, queue and admission limits still apply. The native request
and socket timeouts default to 15 seconds and delivery to 120 seconds.
`Limits::deadline` still bounds the caller's wait (60 seconds by default);
native delivery can finish after that wait expires.

Compatible explicit producer options take precedence, including
`enable.idempotence=false` and `topic.partitioner=consistent_random`.
Conflicting aliases, incompatible idempotence settings and a delivery window
shorter than request timeout plus linger fail configuration. Both constructors
require all-ISR confirmation; the V7 constructor rejects weaker acknowledgements
even with idempotence disabled.

The V7 default `murmur2_random` uses Java Murmur2 for nonempty keys.
It hashes the exact supplied bytes without changing how a mapper chooses
or encodes a key. Keep `consistent_random` when migrating a CRC32 producer
if existing keys must stay on their partitions. Null and empty key handling
follows librdkafka; Dekaf's adaptive sticky routing is not reproduced.

## Explicit wire mappings

`Publisher::publish_schema` and `Received::schema_frame` handle the version-zero
Confluent numeric-ID prefix. Use the returned writer ID to choose the appropriate
schema and codec for the body. The adapter preserves the native key and headers;
it does not resolve registry subjects, register schemas, or perform automatic
Avro or JSON evolution. A tombstone stays distinct from an empty or malformed
frame, and decoding does not commit an offset.

Enable `cloudevents` to use `CloudEventRecord` and `Received::cloud_event` with
a configured `raddle_serialization::cloudevents::Mapper`. Structured JSON and
Kafka binary `ce_` fields keep their standard media types. The application
chooses the key, aliases, identity mapping, and trusted origin. Foreign context
and raw headers do not authorize routing or tenant selection.

Enable `raw-json` to map a JSON body to a configured contract with `RawJson`.
Only allowlisted UTF-8 application headers enter the envelope; reserved
identity, tenant, saga and protocol headers stay outside it. `ForeignScope`
derives a stable ID from configured cluster, tenant and group plus the actual
topic, partition and offset. Supply a different scope if destructive cluster
or topic recreation can reuse offsets. An application-verified ID can override
the derived ID. Neither projection nor ID generation commits a Kafka offset
or records the ID in durable storage.

### Wolverine V7 raw JSON receive headers

For an inline handler, use `Listener::with_wolverine_v7_raw_json::<Order>()`
instead of `with_raw_json::<Order>()`. For the codec and durable listener,
call `RawJson::with_wolverine_v7_headers()` on the configured mapper. Keep
that choice and the allowlist stable across recovery: a different projection
at the same position can conflict with retained inbox content.

These options follow the [V7.4.4 JSON mapper](https://github.com/JasperFx/wolverine/blob/V7.4.4/src/Transports/Kafka/Wolverine.Kafka/IKafkaEnvelopeMapper.cs#L110-L125).
The first exact application header wins. A first null suppresses later values
and is omitted from Raddle's string map. An empty string stays present.
Inline values use UTF-8 replacement; the codec requires UTF-8 for the first
selected value and only copies allowlisted names. Both exclude reserved
envelope and Raddle control names. Both add `wolverine-kafka-record-key`
from the UTF-8 Kafka key, ignoring any header claiming that name. Missing
and empty keys both produce an empty string; binary keys that are invalid
UTF-8 fail mapping. The stamp counts toward normal envelope limits.

The stamp is untrusted application metadata. It cannot select a tenant,
handler, group, partition or message ID. Native records retain their original
binary key and headers for failure handoff. This receive option does not
implement Wolverine ping handling, outbound key selection or replay.

## Caller-polled receiving

`Receiver` subscribes to configured topics with an explicit group and custody
strategy. All four strategies disable native automatic storage of fetched
positions, including when the supplied native config requested it:

- `StoreThenAutoFlush`: store only a safe next-read watermark using plural
  `store_offsets`, enable native auto-commit at the supplied interval, and release
  local admission on successful safe storage. This returns `Stored`, **not**
  `Committed`; a later uncorrelated SDK callback never settles a new assignment.
- `PerMessage`: synchronously confirm the eligible completed prefix with Kafka.
- `BatchCount`: flush after the configured number of new custody completions since
  a successful flush, without recounting completed records left behind a barrier;
  also flushing safe progress at a full admission window so a threshold larger
  than capacity cannot stall indefinitely.
- `Interval`: flush after elapsed time, serviced by regular caller `receive`
  calls even on an idle topic or while admission is full. There is no independent
  application timer task; the caller must keep polling.

`flush` explicitly confirms all safe positions regardless of the count/interval,
including locally stored positions. Graceful `shutdown` performs this same flush.
An incomplete record always remains a barrier. Explicit commits use one partition
per native synchronous request so a partial failure cannot falsely acknowledge a
different partition. An uncertain result retains completed state for offset-only
retry; no handler is resubmitted by the receiver.

Failed offset settlement does not gate native polling. `receive` serves native
poll/rebalance events before retrying due safe positions, so a queued revoke can
complete and a denied partition cannot prevent fetching an independent partition
while admission remains available. Recoverable offset failures still return
`Uncertain` or `Stale`; any record fetched during that call stays in the bounded
incidental slot for the next `receive`. Retry receiving or flushing, not completed
business work. After assignment loss, broker redelivery still requires the
application's existing durable custody/deduplication policy.

Isolation defaults explicitly to `read_uncommitted`, matching the released
Wolverine contract rather than bundled librdkafka 2.12.1's `read_committed` default.
Set native `isolation.level=read_committed` to exclude aborted transactions and
wait behind open transactions. Kafka transactional producers are used only in
fixtures; no transactional consume-transform-produce/offset EOS engine is implied.

`ConsumerSettings::resolve` returns final provider options and typed warnings.
KIP-848 removes `partition.assignment.strategy`, `session.timeout.ms`,
`heartbeat.interval.ms` and `group.protocol.type`, one warning per explicit
removal, retaining static identity and unrelated options. Report these through
the application's diagnostics (`Receiver::configuration_warnings` retains them
after connection). Explicit classic/cooperative selection preserves compatible
classic settings. `ConsumerSettings::try_new` validates subscription arguments.
`ConsumerSettings::resolve` checks for conflicts with native settings, and
`Receiver::connect` calls it before connecting.

For per-topic defaults, `ClientSettings::consumer_endpoint` returns the client
and subscription to pass together to `Receiver::connect`. Omitted group and
membership inherit `group.id` and `group.protocol` independently. A group is
required; an absent protocol means classic (cooperative only with explicit
`cooperative-sticky`). An endpoint can select Classic even on a Consumer
transport. `consumer_endpoint` overrides only `group.id` and `group.protocol`.
Resolution still rejects conflicting static IDs and incompatible retained
assignors, such as `group.remote.assignor` with Classic.

Use separate groups for different protocols outside a coordinated
migration. Static IDs are operator-supplied and must be stable and unique per
member. Do not share a transport-level static ID among simultaneous members
of one group. No environment lookup, client startup or broker call is needed
to construct the pair or inspect `subscription.resolve(&client)`.

Poll `receive()` regularly while processing to service rebalance callbacks. It
returns one native record or `None` after a short poll, not an end-of-stream marker.
`Received::validate` checks application byte/header bounds. Invalid records retain
their offset barrier; durably quarantine them before calling `complete`. No
envelope header authenticates a source, tenant or group.

`Received::message()` preserves a keyed Kafka tombstone as a native `None`
payload. Empty bytes and the literal JSON bytes `null` remain non-null values.
The receiver does not decode or silently skip these records. A tombstone has
the same offset custody as any other received record; handle it explicitly
before completing it.

Call `complete` only after successful handling or durable inbox commit. Concurrent
completion order is independent of native offset order: a later record returns
`Deferred` until all earlier observed records have custody and the policy flushes.
Numeric offset gaps
do not require nonexistent records. A broker-confirmed safe prefix returns
`Committed`. Failed commits retain completed state; `flush` retries settlement
without repeating business work. Another receiver's or assignment's handles cannot
complete the current owner's records.

`Receiver::connect_with_failure_routes` opts a listener into copying failed
records to pre-existing topic aliases on the same configured Kafka cluster.
`handoff_failure` keeps the original pending until the copy has a positive
delivery report. It preserves the native body, key and headers and appends local
diagnostics, including the original topic/partition/offset. Those headers are
not an authentication mechanism. Separate tenant clusters use separate bindings.

A confirmed copy and its offset settlement are returned separately. Repeating
the handoff on the same held receipt and same alias retries only settlement.
After an uncertain publish or a process restart between copy and commit, the copy
can appear twice; the original offset is never advanced based on an unconfirmed
copy. Failure routes do not provision topics.

For fixed-delay retry topics, use `RetryPlan` on the application's default
cluster. Provision the derived retry topics and the configured terminal DLQ,
then poll the source and each tier independently. A matching local exception
copies the record before completing the source; a different exception leaves
the usual application policy in charge. A tier retains fetched records until
their persisted due time and continues to service Kafka group membership.
Keep retry-topic write authority within this application. Each tier steps the
attempt counter and carries the original coordinates and first-failure time
forward. With two tiers, the third failure is terminal.

These delays are consumer-side floors, not broker scheduling. Later source work
can advance, and retries do not promise original ordering. Keep polling while
work is waiting; no hidden consumer or timer runs in the background. Tiered
retry on a tenant cluster is refused. Its ordinary native DLQ can still use the
confirmed failure-copy API on that same cluster.

Canceled polling/commit waits retain their task and result in the receiver; a
successor call joins them before advancing. Dropping an uncompleted `Received`
does not acknowledge it: its partition remains blocked until recovery. Admission
has one additional bounded slot for incidental records around pause/rebalance.
At capacity, complete existing records before requesting more; this caller-polled
profile is not a continuously pumping, host-owned handler runner. Keep processing
within Kafka's configured maximum poll interval.

Application ownership generations fence stale/foreign completion and preserve
unaffected partitions during incremental revocation. They are not broker member
epochs or leader epochs. The safe SDK does not expose consumed leader-epoch
propagation for computed watermark TPLs; no full KIP-320/log-truncation guarantee
is claimed.

An opaque native polling failure returns `ReceiverFenced` and prevents subsequent
offset settlement. For example, a CRC failure can skip a native batch without
exposing that batch's partition/offset through the safe client API. Continuing to
commit later records would lose the failed batch. Stop and explicitly recover the
receiver instead. Ordinary application validation failures keep their known
per-record barriers and do not enter this shared native failure state. Partition-
scoped recovery for opaque SDK errors is not provided by this profile.

For records waiting in an application lane, use `Listener::dispatch_current`
when the lane opens. It checks the original receiver's observed partition
generation before endpoint admission. Continue polling during handler work.
This is not a broker lease, a fence inside a downstream queue, or a way to
undo effects. A revoked handler can finish and the same original can run again;
use idempotent effects or durable custody. `Receiver::complete` separately
checks settlement authority.

### Listening for plain JSON

Enable `listener` to bind a polled Kafka topic to an application's
`MessageBus::receiving_endpoint`. `Listener::new` expects native Raddle
envelopes. Opt in to plain JSON for a specific topic and endpoint binding with
`with_raw_json::<T>()`. The application chooses `T` and its Serde configuration
(for example, `#[serde(rename_all = "camelCase")]`), registers
`BusBuilder::handle::<T, _, _>` on an inline local endpoint, and binds it with
its configured `TrustedOrigin`. The Kafka record value contains only the JSON
payload. Kafka headers are optional;
`message-type` and `content-type` cannot select the type or decoder.

```rust
// `receiver` subscribes to `topic`. The bus has an inline Order handler at "orders".
let endpoint = bus.receiving_endpoint("orders", origin)?;
let listener = raddle_kafka::Listener::new(topic, endpoint).with_raw_json::<Order>()?;
if let Some(record) = receiver.receive().await? {
    listener.dispatch(&record).await?;
    receiver.complete(&record).await?;
}
```

The application owns the receive loop and calls `Receiver::receive()`.
`Listener::dispatch()` waits for the inline handler and does not settle the
record. After dispatch succeeds, the application calls `Receiver::complete()`
to advance its normal Kafka offset settlement.

The handler sees the Kafka record timestamp as the envelope creation time when
available, and nonreserved application headers as strings. The last value for
a name wins; nulls are omitted and normal envelope limits apply. Reserved headers
cannot set the identity, type, destination or tenant. The key, topic, partition
and offset remain available separately on `Received::message()`; they are not
inserted into application headers.

`Listener::with_raw_json` is limited to inline handlers. Each mapping assigns
a fresh message ID; redelivery does not give the application a repeatable
durable identity.
A missing raw-JSON binding leaves the native envelope decoder in place.
Format, typed decode and dispatch errors return without settling the record.
Leave it unfinished unless custody is established separately, for example by
durable quarantine. A handler error can occur after some business effects.

This follows the configured-type path in Wolverine V6.62.0
[`ReceiveRawJson<T>()`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/Kafka/Wolverine.Kafka/KafkaListenerConfiguration.cs#L290-L335)
and its [`JsonOnlyMapper`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/Kafka/Wolverine.Kafka/IKafkaEnvelopeMapper.cs#L54-L114).
Wolverine's [position-derived identity](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/Kafka/Wolverine.Kafka/Internals/KafkaListener.cs#L80-L82)
is specific to durable listeners and is outside this inline binding.

### Durable plain JSON

Enable both `listener` and `raw-json`. Register a PostgreSQL inbox with
`BusBuilder::durable` and the decoded contract's handler on a `DurableEndpoint`
for the same store and destination. Use the existing `RawJson` codec and its
explicit header allowlist. Register the contract with `Registry::json`.
Durable admission validates the typed contract and retains the original JSON
value, including array order and repeated elements. Custom codec projections,
endpoint canonicalizers, tombstones, malformed bodies and invalid selected
headers fail admission.

```rust
let endpoint = bus.receiving_endpoint("orders", origin)?;
let mapper = raddle_kafka::RawJson::new::<Order>(codecs, ["label".to_owned()])?;
let listener = raddle_kafka::DurableJsonListener::new(
    &receiver, "supplier", topic, endpoint, mapper,
)?;
if let Some(record) = receiver.receive().await? {
    listener.dispatch_current(&record).await?;
    receiver.complete(&record).await?;
}
```

Rebind after reconnecting. The listener checks the receiver owner and current
local partition assignment before admission. Live-tail groups are temporary
and cannot bind. `ForeignScope` uses the configured cluster name, authenticated
endpoint tenant, effective subscription group and native topic, partition and
offset. Choose a new cluster label if recreated logs can reuse positions.
The envelope uses the Kafka timestamp or the Unix epoch when absent. The
listener never supplies a trusted ID override. This is Raddle's foreign
record identity; Wolverine IDs can differ.

PostgreSQL stores the native coordinates with the job. Replaying the same
position under the same scope, source and destination reuses equivalent
retained custody. Changed canonical content conflicts while retained. Leave
the offset unfinished on refusal. The application controls Kafka settlement;
the worker executes separately. Neither admission nor the assignment check
guarantees exactly-once external effects.

The opt-in `tests/crc_wire.rs` requires the run-owned Kafka 4 wire proxy selected
by `python3 conformance/kafka/run.py test --mode crc` in the source checkout. It
checks a single CRC-field bit fault, an unfinished held-record settlement fence,
unchanged broker watermark and explicit unmodified redelivery/recovery. Its
test-only disabled-CRC control and raw native BadMessage observation distinguish
actual CRC rejection from application validation or a mocked SDK error. This
narrow PerMessage/classic Fetch-v4 profile does not qualify every Kafka mode or
remove the native allocation and teardown limitations below.

**Application limits are not a hard bound on native decompression memory.**
librdkafka decompresses batches before this adapter can validate or detach their
records; a small compressed batch can expand beyond the application record and
queue-byte settings. Use independently enforced decompressed-input bounds on a
trusted broker/producer profile. This adapter does not promise bounded native
memory for hostile compressed input; transport encryption does not solve that
allocation risk.

Call `Receiver::shutdown` to join pending native calls and close the consumer off
an async worker. Unfinished records remain uncommitted. Native shutdown/Drop itself
is not a hard-deadline guarantee. Await shutdown to completion: cancelling during
its preliminary flush or simply dropping a Receiver is not graceful close and can
run native destruction on the dropping thread. This receiver does not establish
durable handler-level key scheduling or exactly-once business effects.

## Live broadcast from latest

Create `ConsumerSettings::tail_from_latest(service_name, topic, membership)`
inside each listener's startup factory and pass it to the ordinary
`Receiver::connect`. Each listener attempt gets a fresh group derived from the
service name, overriding any inherited group or static member identity. Poll
`receive` normally and dispatch through the registered receiving endpoint.
Kafka starts each newly assigned partition at latest, so listeners in separate
groups can all receive new records. `connect` only subscribes: start publishing
after the listeners have assigned partitions and resolved their start positions
if those records must reach every listener. A later instance skips the backlog
at its own start. This mode is not for durable restart/resume.

Wolverine V6.62.0's `TailFromLatest()` enables Kafka auto-commit and suppresses
Wolverine's manual broker commits. The native listener uses the safe-store
variant: `complete` stores only completed custody locally; Kafka auto-commits
the ephemeral group's position. No synchronous broker commit is issued on the
normal receive, complete or shutdown path. An explicit `flush` still requests
broker confirmation. This does not promise an absence of offsets on the broker,
including at native close. The application's ordinary durable groups are
independent of these ephemeral subscriptions.

## Observing without custody

Use `Observer::connect(client, subscription)` for dashboards and other readers
that can miss work. `receive` waits for a bounded native `OwnedMessage`; `None`
indicates a partition-end event when enabled. Poll within `max.poll.interval.ms`
and await `shutdown` to close the client. Observations have no assignment token,
failure handoff, completion or flush API.

- `ObserverSettings::automatic(group, topics, membership, instance)` requires
  explicit native `enable.auto.commit=true`, a nonzero commit interval and
  `enable.auto.offset.store` unset or true. **Use a dedicated group.** Kafka
  can advance its restart position before validation or processing, including
  on close. With manual storage, choose `Receiver` and `StoreThenAutoFlush`
  for safe completion. Native flags alone never opt a `Receiver` into observation.
- Construct `ObserverSettings::uncommitted_tail(service, topic, membership)`
  on every startup for a fresh latest-only group. It disables automatic storage
  and commits, including on close. Group membership still exists on the broker.
  Partitions start at the tail when assigned and can skip messages on reassignment.
  The existing `tail_from_latest` remains available for safe ephemeral commits.

## Bounded offset replay

Enable the `replay` feature and pass the application's Kafka `ClientSettings`,
live `ConsumerSettings`, a `ReplayRequest`, and the normal listener's
`MessageBus::receiving_endpoint` binding to `raddle_kafka::replay`. The binding
supplies trusted origin and destination. Envelope metadata cannot select
either one. The replay decodes the original Raddle envelope without changing its
ID, payload, or headers. `MessageContext::kafka_coordinates()` gives the topic,
partition and offset from the native record. Neither these coordinates nor
envelope headers select a tenant or endpoint. The PostgreSQL durable endpoint
stores coordinates separately from the envelope and restores them when its
registered handler runs. Equivalent duplicate admissions retain the first
job and its coordinates.

Inline handlers finish before the next admission; buffered endpoints report
queue admission. A PostgreSQL durable admission counts only after the inbox
transaction commits, including equivalent duplicates, and does not wait for
handler execution. A rejected admission stops replay with its record offset;
earlier commits remain in custody.

An explicit request selects one partition and can set an inclusive start and
exclusive end. The default start is earliest retained and the default end is the
high watermark fetched once before dispatch. Explicit bounds are clipped to
that retained interval. New appends at or after the captured end are excluded
even during a handler. The report gives the effective range and number of
records accepted; broker positions in record/dispatch errors refer to the
selected partition. Empty windows accept zero records.

Use `replay_topic` with `TopicReplayRequest` to replay a topic without listing
its partitions. Omitting the selection or passing an empty slice selects all
partitions discovered in one broker metadata lookup. A nonempty selection
intersects that set; duplicates or unknown IDs add no work. The same optional
absolute bounds apply to each partition and are clipped separately.

Both replay requests accept `with_timestamps(start, end)`. Kafka looks up
the first record at or after each timestamp, at millisecond precision, per
partition. The start includes that offset and the end excludes it. Either
edge can use an offset or a timestamp, but supplying both for the same edge
is a configuration error. A timestamp with no match uses that partition's
captured high watermark: a future starting timestamp gives an empty window,
while a future ending timestamp allows replay through the captured end. The
lookup uses Kafka record timestamps, not envelope time or headers.

All selected windows are captured before any dispatch, with a separate
watermark read per partition. This is neither an atomic topic-wide cut nor a
cross-partition order guarantee. The report lists each selected partition's
range and accepted count, including zero for an empty window. A missing topic
or planning error stops the request before dispatch; a read or dispatch error
stops replay and identifies the failed partition. All partitions share the
request deadline and the receiving endpoint.

A separate assign-only consumer seeks directly to the requested start. It
neither joins the live subscription nor reads, stores or commits group offsets.
Use `with_group_id` for a literal authorized ID. Otherwise the replay generates
an ID under the supplied subscription's group, including for a subscription
that covers multiple topics. A live-tail subscription instead uses the
configured client's `group.id`, or the service name from `tail_from_latest`
when there is no configured group. It never borrows the throwaway tail ID.
Prefixes are shortened only if needed for the native adapter's ID limit.
Wolverine finds the listening endpoint on its host; Raddle takes that
subscription explicitly. `TopicReplayRequest::native_config` previews the
resolved provider configuration without contacting a broker.

The call uses the broker in `ClientSettings`.
For multiple Kafka clusters, keep separate `ClientSettings` configurations
and pass the selected one with its matching subscription and receiving
endpoint. This is the explicit native equivalent of Wolverine's default and
named-broker replay overloads; one call targets one cluster. Wolverine's
`TailFromLatest()` maps to the separate live listener above. Bounded replay
does not extend its captured end to follow new writes.

Replay stops on a read, validation or admission failure or when its deadline
expires. An EOF can come from a lagging fetch replica or reflect a lower last
stable offset. Replay completes at EOF only if the consumer position confirms
the captured end. If progress cannot be established, the request reaches its
deadline instead of reporting success.
Earlier admissions may already have effects. A new request can revisit the
same messages; use the listener's normal deduplication or idempotence rules.

### Application command

With `replay` enabled, have the application's executable recognize
`kafka-replay` and hand the remaining arguments to `ReplayCommand`. The
application supplies its own configured broker/topic bindings and registered
receiving endpoints, just as it does for live dispatch. There is no standalone
broker administration tool. The application's normal operator authorization
and startup still apply.

```text
my-app kafka-replay orders --from-offset 2 --to-offset 5 --partitions 0
my-app kafka-replay orders --broker archive --from-timestamp 2026-11-06T12:00:00Z --group-id orders-replay
```

For example, call this from the application's subcommand branch with a lookup
over existing configuration (and print `REPLAY_USAGE` for help):

```rust
use std::process::ExitCode;

use raddle_kafka::{ReplayCommand, ReplayTarget, Topic};

async fn kafka_replay<'a>(
    args: &[String],
    configured_target: impl FnOnce(Option<&str>, &Topic) -> Option<ReplayTarget<'a>>,
) -> ExitCode {
    let command = match ReplayCommand::parse(args.iter().map(String::as_str)) {
        Ok(command) => command,
        Err(error) => {
            eprintln!("{error}\n{}", raddle_kafka::REPLAY_USAGE);
            return ExitCode::from(2);
        }
    };
    match command.run(configured_target).await {
        Ok(report) => {
            println!("Accepted {} replay record(s).", report.records_replayed);
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            let mut source = std::error::Error::source(&error);
            while let Some(cause) = source {
                eprintln!("  {cause}");
                source = cause.source();
            }
            ExitCode::FAILURE
        }
    }
}
```

Resolve `None` as the default broker and return no target for an unconfigured
broker/topic pair. Each `ReplayTarget` groups the selected `ClientSettings`,
the application's `ConsumerSettings`, and the `ReceivingEndpoint` bound to
its registered handler or inbox. Each partition uses a half-open window:
the start is included and the end is excluded. Either edge can use an offset
or a Kafka timestamp. The command also accepts a comma-separated partition
selection and an optional literal replay group ID. Timestamps use RFC 3339
or `YYYY-MM-DDTHH:MM:SS[.fraction]` interpreted as UTC.

The accepted-record count reports the selected endpoint's normal admission
result. For a durable endpoint it counts records whose inbox custody was
accepted; the registered worker runs business handlers separately. This count
does not mean that work finished or that a duplicate caused a new effect.

The SDK owns native worker threads. Call `Publisher::shutdown().await` to flush
and destroy the producer off an asynchronous worker. Native destruction is not a
cancellable hard-deadline guarantee. A dropped send future does not cancel a
record already admitted by the SDK.

The package links bundled librdkafka through the safe `rdkafka` Rust API. Linux
builds use CMake, a C toolchain, and development headers for libcurl, zlib and
OpenSSL. No .NET runtime
or Wolverine wire-compatibility claim is implied.
