# Raddle S3 persistence

Bind explicit typed document or saga collections to an existing general-purpose
bucket using an application-owned AWS SDK client. Each operation takes the
trusted tenant, and document and saga namespaces are separate. Collections
store bounded JSON, optionally compressed with gzip.

Document upserts are last-write-wins. Saga create, update and completion use
S3 conditional requests. A saga revision belongs to the exact object and must
come from a load or a confirmed write. A write whose outcome is uncertain may
have applied; reload to reconcile it.

Each operation takes effect immediately. Two object writes or a write and a
message acknowledgement can partially succeed. This adapter does not supply
query sessions, a multi-object unit of work, messaging custody or an outbox.
