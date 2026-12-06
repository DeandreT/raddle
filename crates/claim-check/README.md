# raddle-claim-check

Bounded binary claim checks with filesystem storage by default; enable `s3`
for Amazon S3, `postgres` for a dedicated SQLx PostgreSQL store, or `nats` for
JetStream Object Store. The `sqlserver` feature stores bytes in a dedicated
`varbinary(max)` table through an application-supplied Tiberius connection
factory. Its native table and signed tokens use Raddle's claim-check format.
The `tcp` feature adds property and whole-envelope
offload over native Raddle TCP.

See the [claim-check guide](https://github.com/DeandreT/raddle/blob/main/docs/claim-check.md)
for retention, store configuration and the isolated fixture.
