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

Native delivery timeouts and cancellation are uncertain. Kafka idempotence is
opt-in and protects native producer retries, not separate application submissions
or new producer sessions. Retain the original message identity and use durable
inbox duplicate protection where required. Admission and native queue bounds are
separate so abandoned caller futures cannot build an unbounded native backlog.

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
classic settings; contradictory explicit protocols/assignors still fail. This
explicit membership API does not implement transport-to-endpoint inheritance or
automatic instance-ID discovery.

Poll `receive()` regularly while processing to service rebalance callbacks. It
returns one native record or `None` after a short poll, not an end-of-stream marker.
`Received::validate` checks application byte/header bounds. Invalid records retain
their offset barrier; durably quarantine them before calling `complete`. No
envelope header authenticates a source, tenant or group.

Call `complete` only after successful handling or durable inbox commit. Concurrent
completion order is independent of native offset order: a later record returns
`Deferred` until all earlier observed records have custody and the policy flushes.
Numeric offset gaps
do not require nonexistent records. A broker-confirmed safe prefix returns
`Committed`. Failed commits retain completed state; `flush` retries settlement
without repeating business work. Another receiver's or assignment's handles cannot
complete the current owner's records.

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

The inline mode assigns a fresh message ID on each mapping; it does not give
the application a repeatable durable identity on redelivery.
A missing raw-JSON binding leaves the native envelope decoder in place.
Format, typed decode and dispatch errors return without settling the record.
Leave it unfinished unless custody is established separately, for example by
durable quarantine. A handler error can occur after some business effects.

This follows the configured-type path in Wolverine V6.62.0
[`ReceiveRawJson<T>()`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/Kafka/Wolverine.Kafka/KafkaListenerConfiguration.cs#L290-L335)
and its [`JsonOnlyMapper`](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/Kafka/Wolverine.Kafka/IKafkaEnvelopeMapper.cs#L54-L114).

### Durable plain JSON

For PostgreSQL inbox custody, register the destination with
`BusBuilder::durable("orders-inbox", store.clone())`. Register the typed handler
with `DurableEndpoint::handle::<Order, _>` on the worker for the same destination
and store. Bind the topic with the configured `TrustedOrigin`, a connected
receiver with a stable group, and a stable application name for its broker:

```rust
let endpoint = bus.receiving_endpoint("orders-inbox", origin)?;
let listener = raddle_kafka::Listener::new(topic, endpoint)
    .with_durable_raw_json::<Order>(&receiver, "supplier-broker")?;
if let Some(record) = receiver.receive().await? {
    listener.dispatch(&record).await?; // PostgreSQL has accepted custody.
    receiver.complete(&record).await?; // Kafka offset settlement is separate.
}
```

The application still polls and settles Kafka records. The registered worker
executes the durable job separately. A successful dispatch can be a duplicate
admission; it does not report that the handler ran. Decode, validation and
storage failures leave the Kafka record unfinished.

After decoding the configured type, this mapping assigns a UUIDv5 over the
broker name, tenant, group, and native topic, partition and offset:

- **Broker:** the logical name passed to `with_durable_raw_json` (for example,
  `supplier-broker`). Bootstrap addresses and the connected broker's address
  are not identity inputs.
- **Tenant:** always the tenant from the bound `ReceivingEndpoint`'s configured
  `TrustedOrigin`, even on a shared Kafka cluster.
- **Group:** the group from the `ConsumerSettings` used to connect the bound
  `Receiver`. That subscription sets the effective Kafka `group.id`, overriding
  any `group.id` supplied in the native client options.

No wire header supplies these inputs or the ID. The canonical envelope uses the
native timestamp, or the Unix epoch if Kafka supplies none, so its bytes do not
change just because the record was read again. Native-envelope input retains its
existing ID and contents; inline raw JSON still assigns a fresh ID per mapping.

Rebind after reconnecting with the same broker name, tenant and group. Use
distinct names for independent brokers; do not reuse the same namespace for
new logs whose positions can overlap an old log. A live-tail receiver has a
temporary group and is refused. While the equivalent inbox row is retained,
redelivery under the same binding reuses it. An identical body at another
offset is a new message. This is inbox deduplication, with no guarantee of
exactly-once external effects.

At the pinned Wolverine release, only [durable Kafka listeners](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/Kafka/Wolverine.Kafka/Internals/KafkaListener.cs#L78-L82)
enable the [position-derived identity](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/Kafka/Wolverine.Kafka/Internals/KafkaRecordIdentity.cs#L61-L95).
Wolverine uses the transport protocol name (`kafka` by default, or the named
broker's protocol) and includes a tenant only for a tenant-specific cluster.
For a shared cluster, Wolverine leaves that component empty; Raddle includes
the bound tenant, so the resulting IDs need not match.
Wolverine applies the fallback [after envelope mapping](https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/src/Transports/Kafka/Wolverine.Kafka/KafkaTransportExtensions.cs#L261-L301);
a real mapper-provided ID wins, but the raw JSON mapper ignores the reserved `id`
header. Raddle's native-envelope binding likewise retains its validated ID.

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
run native destruction on the dropping thread. This native profile does not establish durable
key scheduling, retry/DLQ topic workflows or schema registry interoperability.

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

## Bounded offset replay

Enable the `replay` feature and pass the application's Kafka `ClientSettings`,
live `ConsumerSettings`, a `ReplayRequest`, and the normal listener's
`MessageBus::receiving_endpoint` binding to `raddle_kafka::replay`. The binding
supplies trusted origin and destination. Envelope metadata cannot select
either one. The replay decodes the original Raddle envelope without changing its
ID, payload, or headers. Inline handlers finish before the next admission;
buffered and durable endpoints report their normal admission/custody outcomes.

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
builds use CMake, a C toolchain, zlib and OpenSSL development files. No .NET runtime
or Wolverine wire-compatibility claim is implied.
