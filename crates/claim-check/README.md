# raddle-claim-check

Bounded binary claim checks with filesystem storage by default; enable `s3`
for Amazon S3, `postgres` for a dedicated SQLx PostgreSQL store, or `nats` for
JetStream Object Store. The `tcp` feature adds property and whole-envelope
offload over native Raddle TCP.

`hosted-expiry` enables registration of one bounded cleanup service per
configured filesystem, PostgreSQL or JetStream binding. Use provider lifecycle
rules for managed object-store expiration. Services remove only payloads past
their recorded retention deadline and retain scan progress between batches.

See the [claim-check guide](https://github.com/DeandreT/raddle/blob/main/docs/claim-check.md)
for retention, store configuration and the isolated fixture.
