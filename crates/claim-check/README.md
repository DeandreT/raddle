# raddle-claim-check

The optional `gcs` profile uses a preconfigured Google Cloud Storage bucket
and an application-managed access token. It conditionally creates immutable
objects, checks MIME and bytes against the authenticated claim, and treats an
already missing payload as a successful delete. Bucket lifecycle is configured
outside Raddle and must preserve objects for the configured retry and replay
window. A plain HTTP, no-token profile is available only on literal loopback
for local fixtures. The local JSON API tests do not qualify managed IAM or
bucket lifecycle.

`Filesystem::open_with_mime_sidecar` writes a raw `payload` and a separate
`content-type` file in a single published directory per claim. Either filesystem
constructor can read, delete and sweep both the existing framed layout and the
sidecar layout. Use an application-owned local filesystem. Independent hosts
need the same storage and authority; network filesystems are only suitable
where rename, hard links and namespace locks have the required semantics.

Bounded binary claim checks with filesystem storage by default; enable `s3`
for Amazon S3, `postgres` for a dedicated SQLx PostgreSQL store, or `nats` for
JetStream Object Store. The `tcp` feature adds property and whole-envelope
offload over native Raddle TCP.

The optional `azure-blob` profile uses an explicit `raddle-azure-blob`
container and stable claim authority. It creates immutable claims and verifies
MIME and bytes when loading or confirming a duplicate. An already missing
object deletes successfully; a missing container fails as an operational
error. Manage native Azure lifecycle rules outside the adapter and preserve
objects through the full retry and dead-letter replay period.

The optional `sqlserver` profile uses the normal claim-check token over a
dedicated `varbinary(max)` table with an application-supplied Tiberius
connection factory. Offline coverage is limited to local validation and
factory refusal; provisioning, LOB operations, and retention need live
qualification.

For a broker with durable inbox custody, register the tenant's allowed stores
with `routing::ClaimRoutes`. Prepare the whole envelope with an
`EnvelopeRoute`, publish through the normal broker transport, and commit the
carrier to the inbox before acknowledging it. In the durable worker, restore
the original envelope using the carrier's persisted store key. Keep old keys
and their store authorities available through the retry and dead-letter replay
window. An uncertain publish or worker attempt does not delete the claim.

`hosted-expiry` enables registration of one bounded cleanup service per
configured filesystem, PostgreSQL or JetStream binding. Use provider lifecycle
rules for managed object-store expiration. Services remove only payloads past
their recorded retention deadline and retain scan progress between batches.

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
