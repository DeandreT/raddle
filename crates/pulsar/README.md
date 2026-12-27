# raddle-pulsar

For a foreign JSON topic, `RawJson` decodes a selected `WireMessage` using
bounded native bytes and an explicit application-property allowlist. A
broker-position ID stays stable on redelivery within its configured
cluster and tenant, actual subscription and topic. A trusted application
can supply an ID explicitly. Native properties and keys carry no routing or
identity authority. Decoding leaves settlement to the receiver.

Enable `wolverine-interop` for an explicitly configured `WolverinePulsarCodec`
and `WolverinePublisher`. This profile uses Wolverine's raw payload and Pulsar
message properties, with contracts selected through the endpoint's alias
registry. Decode the held delivery, dispatch its typed envelope with the
receiver's configured origin, then complete it. Wire properties do not select
the receiver or authorize a tenant. Native Raddle framing remains the default.

For an opt-in native dead-letter budget on a durable Shared or Key_Shared
subscription, use `Connection::receiver_with_dead_letters`. After a caller
requests native redelivery enough times, the Pulsar client copies the original
bytes to the configured DLQ and waits for the send receipt before ACKing the
source. Use a distinct DLQ in the same namespace with separate access control.
Attempts use the broker's redelivery count; the budget does not persist a
separate application attempt counter. A copy and a source ACK are separate.
This policy does not add scheduled retry tiers or handler exception headers.

For a broker-registered JSON or Avro schema, open `publisher_with_schema`
with a configured producer name prefix and send matching bytes with `publish_native`.
`HeldMessage::native_schema` resolves the writer version carried by each
delivery; `decode_with` can map its payload and native metadata while holding
the original for settlement. Each open has a fresh physical producer name,
so a reset SDK sequence does not suppress new work under broker deduplication.
Application resends across opens have no producer deduplication guarantee.

`Connection::retry_letter_receiver` opens an explicit source, retry-letter
topic and dead-letter topic in one namespace. On handler failure, call
`RetryDelivery::fail` to request the next native delay, or a terminal copy
after the configured delays run out. Use broker strict delayed delivery when
a delay must be a floor. Keep the retry topic writable only by the trusted
retry producers and use the same plan for all subscribers.

The retry copies preserve the canonical envelope bytes and native key.
The SDK queues the original ACK only after a copy receipt. Interrupted sends
or ACKs can leave an original to redeliver and a copy already present.

Publish canonical Raddle envelopes with a broker send receipt. Configure a
publisher with one application alias and a fully qualified
`persistent://tenant/namespace/topic` name. A receiver uses the same topic,
a named exclusive subscription, and an explicit `InitialPosition`.

Use `receiver_failover` to attach multiple consumers to the same named durable
subscription. Pulsar chooses one active consumer per physical partition;
standby consumers can receive unsettled deliveries after the active consumer
detaches. Settlement is individual; targeted retry is available only to the
Shared and Key_Shared APIs. The `tenant/namespace` in each `Topic` selects native
Pulsar resources on this connection. Routing an application tenant to a
different broker connection is a separate application binding.

`Latest` is the default. `Earliest` includes retained messages from before
subscription creation. Pulsar owns the cursor: closing a receiver preserves
the subscription, and reopening it with a different initial position does not
reset the cursor.

Use `Connection::receiver_topics` to listen to an explicit list of persistent
topics under one subscription name. Duplicate paths are folded, and the broker
maintains a separate cursor for each member topic. `HeldMessage::topic()` gives
the Pulsar delivery topic, which the client uses to route the ACK. The list is
fixed for that receiver; it does not discover topics by pattern.

Use `Connection::receiver_pattern` to select persistent topics in one
`tenant/namespace`. Pass a Rust regex for the whole topic name, such as
`orders-.*`, and continue polling `Receiver::receive` to drive the client's
periodic discovery of new topics. Initial position applies when a discovered
topic first gets that named subscription. With `Latest`, a new topic's
messages published before the client attaches can be skipped.

`Publisher::publish_at` and `Publisher::publish_after` send the same canonical
envelope as ordinary publishing, with a separate Pulsar delivery timestamp.
Use `Connection::receiver_shared` with broker delayed delivery enabled.
Pulsar scheduling is supported by Shared and Key_Shared subscriptions;
an exclusive receiver does not wait for the timestamp. Delivery precision
depends on the broker's tick and strict-delivery settings. A send receipt
confirms broker acceptance even when dispatch is still pending.

Use `Connection::tail_from_latest` for live fan-out from one persistent topic.
Each call attaches its own non-durable reader at the current tail. Two active
readers can each receive the same live messages, while a new attachment skips
any history already on the topic, including messages published while it was
away. `Tail::receive` returns `None` on idle timeout; the reader stays open.
Neither dropping a tail nor opening a new one changes a named subscription.
With `handler-tail`, `Tail::listen` drives the reader through a configured
`MessageBus::bind_inline_ingress` binding. A dispatch error exits the listener;
there is no broker-backed retry.

Enable `hosted-tail` to use explicitly configured application policies on the
same reader from a `Host::service`:

- `TailPolicies` and `Tail::listen_with_policy` run typed handlers. Immediate
  and cooldown retries stay in the current lane. `Schedule` uses a bounded
  in-memory queue, and its pending work is lost on shutdown. Repeating a
  handler requires explicit application replay safety.
- `DurableTailPolicy::new` pairs a reader binding with a PostgreSQL
  `DurableEndpoint`. Register its scoped policy handlers and attach the worker
  to the host. `Tail::listen_with_durable_policy` commits the original into
  that inbox; the worker owns scheduled retries and stored dead letters.
  Inbox admission failure is reported separately and stops the reader.
- Requeue-shaped rules warn at configuration and drop the affected delivery.
  An accompanying local pause delays further handling on the same attachment.
  Neither hosted path writes a Pulsar retry or dead-letter topic or advances a
  named cursor. A terminal failure without a durable store is not retained.

Use `Connection::replay` to read the retained history of one persistent
topic. It creates a non-durable reader per physical stream and captures each
broker last message ID before yielding any messages. `Replay::read_next`
yields messages through each ID, inclusive, then returns `None`. Empty
partitions do not delay the scan. Messages published beyond their partition's
snapshot are outside the window. The snapshots are independent, and replay
guarantees no ordering across partitions. Use `partition_end_message_ids`
for a partitioned topic's snapshot positions; `end_message_id` remains the
non-partitioned topic's position.
The caller can decode and process replayed envelopes; the reader requires no
application ACK and leaves every named durable subscription's cursor alone.

With the `handler-replay` feature, bind a configured inline endpoint and
trusted tenant/source using `MessageBus::bind_inline_ingress`, then call
`Connection::replay_handlers`. It runs the endpoint's normal registered
handlers one message at a time and counts them after successful completion.
Envelope headers and publication routes do not select the endpoint or
trusted origin. A read, decode or handler failure stops the replay.
Cancellation abandons unfinished inline work; effects already performed
remain. The replay does not save progress or retry; a fresh invocation can
repeat those effects.

`Connection::replay_range` and `Connection::replay_handlers_in_range` accept
one optional inclusive `ReplayBound` at each edge on a non-partitioned topic:
a `ReplayMessageId` from the same topic or a `SystemTime` compared to Pulsar's
stored publish time.
The edges may use different kinds. Envelope UUIDs, creation times, event
times and headers do not set the bounds. The reader still takes a broker
snapshot and stops at its end or at the first message strictly past the
explicit upper bound, even if a later entry would have an earlier publish
time. A window with no matches completes empty; `end_message_id` still
reports the broker snapshot.

Call `HeldMessage::complete` after committing custody or effects. It queues an
individual ACK in the Rust client; it does not wait for a broker ACK receipt.
If an ACK is lost before reaching the broker, a later receiver may see the
message again. Publisher confirmation is likewise independent of consumer
acknowledgment. Retention and topic provisioning are owned by the application.

The ignored `subscription_initial_position` test uses one disposable Pulsar
broker, with `RADDLE_PULSAR_TEST_URI` and `RADDLE_PULSAR_TEST_ADMIN_URL` pointing
to its loopback endpoints and `RADDLE_PULSAR_TEST_NAMESPACE` naming a disposable
`public/<namespace>` with retention enabled.

The ignored pattern test also needs `RADDLE_PULSAR_TEST_OTHER_NAMESPACE` for
a second disposable `public/<namespace>` on the same broker.

The ignored `bounded_replay` and hot-tail tests use the same loopback and
retention fixture as `subscription_initial_position`.
