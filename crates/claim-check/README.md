# raddle-claim-check

The optional `gcs` profile uses a preconfigured Google Cloud Storage bucket
and an application-managed access token. It conditionally creates immutable
objects, checks MIME and bytes against the authenticated claim, and treats an
already missing payload as a successful delete. Bucket lifecycle is configured
outside Raddle and must preserve objects for the configured retry and replay
window. A plain HTTP, no-token profile is available only on literal loopback
for local fixtures. The local JSON API tests do not qualify managed IAM or
bucket lifecycle.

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

With `message-data` and `s3` enabled together, `SharedS3` resolves `urn:file`
references from a configured bucket and prefix using the application's SDK
client. It never writes to the shared repository.
