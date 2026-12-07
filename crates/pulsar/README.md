# raddle-pulsar

Publish canonical Raddle envelopes with a broker send receipt. Configure a
publisher with one application alias and a fully qualified
`persistent://tenant/namespace/topic` name. A receiver uses the same topic,
a named exclusive subscription, and an explicit `InitialPosition`.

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
