# raddle-claim-check

Bounded binary claim checks with filesystem storage by default; enable `s3`
for Amazon S3, `postgres` for a dedicated SQLx PostgreSQL store, or `nats` for
JetStream Object Store. The `tcp` feature adds property and whole-envelope
offload over native Raddle TCP.

See the [claim-check guide](https://github.com/DeandreT/raddle/blob/main/docs/claim-check.md)
for retention, store configuration and the isolated fixture.
The `message-data` feature reads a selected MassTransit MessageData property:
inline text or bytes, `urn:file` keys, or keys from an explicitly configured
HTTPS blob host and container. Foreign references never choose a network
endpoint. Use a tenant-specific read-only directory for shared files or pass
the validated object key to the application’s configured object reader. Both
stored bytes and gzip expansion are bounded.
