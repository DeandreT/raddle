# raddle-pulsar

Publish canonical Raddle envelopes with a broker send receipt. Configure a
publisher with one application alias and a fully qualified
`persistent://tenant/namespace/topic` name. A receiver uses the same topic,
a named exclusive subscription, and an explicit `InitialPosition`.

`Latest` is the default. `Earliest` includes retained messages from before
subscription creation. Pulsar owns the cursor: closing a receiver preserves
the subscription, and reopening it with a different initial position does not
reset the cursor.

Call `HeldMessage::complete` after committing custody or effects. It queues an
individual ACK in the Rust client; it does not wait for a broker ACK receipt.
If an ACK is lost before reaching the broker, a later receiver may see the
message again. Publisher confirmation is likewise independent of consumer
acknowledgment. Retention and topic provisioning are owned by the application.

The ignored `subscription_initial_position` test uses one disposable Pulsar
broker, with `RADDLE_PULSAR_TEST_URI` and `RADDLE_PULSAR_TEST_ADMIN_URL` pointing
to its loopback endpoints and `RADDLE_PULSAR_TEST_NAMESPACE` naming a disposable
`public/<namespace>` with retention enabled.
