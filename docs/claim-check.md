# Claim checks

`raddle-claim-check` stores binary documents and large envelopes outside the
transport. Its `Store` trait uploads, loads and removes immutable payloads with
a validated MIME type. The default filesystem store is suitable for an
application-owned local directory. The `s3` feature adds the AWS SDK store;
configure a preprovisioned bucket and client in the application.

Use the same store UUID, 32-byte secret and trusted tenant configuration on
hosts that share access to a store. A token is a signed, scope-bound reference,
neither a path nor an S3 URL. It does not authenticate the application tenant.
Keep the authority key available until references issued with it have drained.
Tokens identify one immutable body, MIME type, write identity and retention
deadline. Retry using the same values. All stores verify the length and
digest when loading; neither silently overwrites a different object.

## Filesystem and S3 data

`Filesystem::open` takes the capability of an existing trusted directory.
Writes flush bytes and MIME metadata together before atomically linking the
final name; reads and deletes are confined to that capability and tenant.
The filesystem must support hard links; use normal local permissions to
prevent unrelated writers from modifying or replacing storage. On Unix,
publish and delete also flush directory metadata.
The bounded sweep also removes abandoned staging files. Writers and sweepers
coordinate through a stable lock in each tenant directory. Upgrade all writers
before enabling staging cleanup on a shared directory.

The S3 store writes the native object's content type and uses a conditional
PutObject. It does not create the bucket or set account/IAM policy. The
binary store can hold PDFs, archives and serialized document bodies; it
does not define mutable document identity, a saga session or a transaction.
Allow `s3:GetObject` for reads and scoped `s3:ListBucket` for sweeps. For a
missing key, AWS can return `403 AccessDenied` instead of `404 NoSuchKey` if
the caller lacks `s3:ListBucket`. The store confirms absence only from the
modeled `GetObject` `NoSuchKey`; a `403` alone cannot prove the key is missing.
Temporary credential expiry, throttling, and uncertain writes are retryable.
Keep the configured credential provider able to refresh and reuse the same
immutable write on retry.

## Native TCP

Enable `tcp`, create the standard `raddle_tcp::Publisher` and wrap the
selected destination as `raddle_claim_check::tcp::Publisher`. At your
authenticated application boundary, extract the authorized tenant from the
verified origin and pass it to `publish_scoped`. For example, when the
application already has a `raddle_messaging::TrustedOrigin` from its
authentication and authorization layer:

```rust,ignore
let tenant = raddle_claim_check::Tenant::new(verified_origin.tenant())?;
publisher.publish_scoped(&tenant, "documents", &envelope).await?;
```

`Tenant::new` validates the identifier's format. An endpoint alias or a tenant
header supplies no authority. A missing trusted tenant or a mismatch with the
configured route is refused before storage or network I/O. Generic
`Transport::publish`, including generic `MessageBus` routes and outbox
dispatch, cannot supply the required context to this wrapper. Automatic
tenant-aware bus and outbox routing require a separate trusted context path.

Wrap the TCP `Consumer` with `Rehydrate` using the receiver's trusted tenant.
Require an independently secured network or authenticated ingress that
restricts the listener to that tenant. TCP itself does not authenticate peers
or authorize tenants.

Choose a threshold below the TCP envelope limit, allowing room for the
carrier. Small messages retain their ordinary framing. Large messages put
the canonical envelope into storage and send a small carrier. The
receiver checks and reconstructs the original envelope, including identity,
correlation and metadata, before running the application consumer. Missing
payloads within retention and temporarily unavailable payloads return a retry
disposition without calling the consumer. A corrupt or wrongly scoped token
is rejected. A confirmed missing object after retention is an expired pointer
and is rejected; retained bytes can still be read during cleanup grace.
Accepting custody or losing the acknowledgement never deletes the payload.

Set retention to cover the original creation-to-send delay, retries and
dead-letter replay. Offload refuses an expired original before upload, and
checks the persisted deadline again immediately before sending the carrier.
Retries within the window reuse the same token. Replay of a carrier needs the
bytes that token points to; it cannot restore a swept object. An application
that still holds the original payload can deliberately submit a fresh message
with its own identity and lifetime. Explicit deletion
is idempotent and should occur only after the application knows references
are no longer needed. When that cannot be known, use retention: the
filesystem sweeper inspects a bounded number of names per step, and the
optional S3 sweeper scans one bounded tenant page at a time. Versioned S3
buckets need a separate policy for old versions.

## Property profiles

With `tcp`, register serialized field names on `Properties` for an exact
contract and version. Configure those rules on both `Publisher` and
`Rehydrate`. `FieldFormat::Text` stores UTF-8 bytes, and `FieldFormat::Bytes`
accepts a JSON array of octets, such as a Serde `Vec<u8>`. Null, absent, and
empty selected fields stay inline. Other fields and envelope metadata survive
the round trip unchanged.

The publisher applies the whole-envelope threshold after projecting selected
fields. `without_threshold` opts into property-only offload. Each pointer
uses the original creation time and retention; a replay needs every referenced
object. Failed or uncertain sends can leave objects for retention cleanup,
since an identical retry may already have published their tokens.

A configured property profile refuses an encrypted envelope because it cannot
read individual fields. To offload an already encrypted message, use a route
without property rules and offload the whole ciphertext envelope. Rehydrate
before decrypting at the receiving custody boundary.

## PostgreSQL and JetStream Object Store

`postgres` enables `Postgres` over a caller-owned SQLx pool. Provision its
separate schema/table explicitly or through deployment migrations. The store
does not enlist in saga, document, or outbox transactions; its bounded sweep
uses the database clock and skips rows locked by a concurrent sweep.

`nats` enables `Nats` over an existing JetStream Object Store bucket or one
explicitly created via `Nats::declare`. Use a bucket that rejects new writes
at capacity rather than evicting older payloads. Set native `MaxAge` long
enough for all configured retry and DLQ windows. Broker TTL can also reclaim
chunks left by an interrupted upload. With no broker TTL, the application
must manage capacity for interrupted uploads separately. A tenant cleanup
scan retains its metadata listing between bounded `NatsScan::step` calls.

The behavioral reference is [Wolverine V6.62.0 claim checks][upstream].
The native profiles are explicit per-route settings. Wolverine global store
routing, foreign token formats and durable document/saga integration are
separate behavior.

## Local verification

```bash
cargo test --locked -p raddle-claim-check --features tcp
(
  set -euo pipefail
  image=floci/floci@sha256:a65fabf970a29acbb207df43153335c3b8eb6bd44bd524f2b7758ca3b7c51f2f
  fixture=$(docker run -d --label raddle.test=claim-check \
    --publish 127.0.0.1::4566 --env FLOCI_STORAGE_MODE=memory \
    --env FLOCI_SERVICES_LAMBDA_ENABLED=false "$image")
  trap 'docker rm -fv "$fixture" >/dev/null' EXIT
  export RADDLE_FLOCI_ENDPOINT=http://$(docker port "$fixture" 4566/tcp)
  curl -fsS --retry 5 --retry-all-errors --retry-max-time 20 "$RADDLE_FLOCI_ENDPOINT/health"
  cargo test --locked -p raddle-claim-check --all-features --test claim_check -- --ignored
)
```

The S3 test uses real signed SDK requests with disposable credentials and a
loopback-only Floci 2.6.0 fixture. Cloud IAM and foreign runtime compatibility
are outside the fixture.

[upstream]: https://github.com/JasperFx/wolverine/blob/3653e7a0d8f5eaa2f35b9d4589c1ba22f441549e/docs/guide/durability/claim-checks.md
