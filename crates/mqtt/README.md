# raddle-mqtt

Caller-polled MQTT 5 messaging with explicit protocol acknowledgements. QoS0 is
unconfirmed; confirmed publishing requires positive QoS1 PubAck or QoS2 PubComp.
Protocol QoS does not establish exactly-once business handling or database custody.

Applications own event-loop progress and shutdown. Connection uncertainty fences
the session and its held receipts; replace it rather than letting reused packet
IDs settle new work. Invalid envelopes retain source custody. Quarantine snapshots
use explicit framing so empty native poison can be inspected without being
mistaken for a retained-message deletion.

Enable `enhanced-auth` to use `AuthenticatedSession` for subscriptions that
require MQTT 5 AUTH. The application supplies an `Authenticator` for the
configured method. `refresh` completes on the subscribed connection and
preserves its held QoS 1 receipts. On a refused or interrupted exchange, open a
new session; it cannot settle receipts from the old connection. This profile
supports `mqtts` and numeric loopback `mqtt`, QoS 0 and manually acknowledged
QoS 1 subscriptions, and clean sessions with no MQTT keepalive.
The adapter uses the unmodified, MIT-or-Apache-2.0
[Mercurio packet codecs](https://github.com/frenzox/mercurio), which retain
their upstream licensing and attribution.

See the repository's [streaming transport guide](../../docs/native-streams.md)
for session recovery, snapshot decoding, security and interoperability boundaries.
