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
deadline. Retry using the same values. Both backends verify the length and
digest when loading; neither silently overwrites a different object.

## Filesystem and S3 data

`Filesystem::open` takes the capability of an existing trusted directory.
Writes flush bytes and MIME metadata together before atomically linking the
final name; reads and deletes are confined to that capability and tenant.
The filesystem must support hard links; use normal local permissions to
prevent unrelated writers from modifying or replacing storage. On Unix,
publish and delete also flush directory metadata.

The S3 store writes the native object's content type and uses a conditional
PutObject. It does not create the bucket or set account/IAM policy. The
binary store can hold PDFs, archives and serialized document bodies; it
does not define mutable document identity, a saga session or a transaction.

## Native TCP

Enable `tcp`, create the standard `raddle_tcp::Publisher` and wrap the
selected destination as `raddle_claim_check::tcp::Publisher`. It implements
`Transport` for ordinary `publish` and bus remote registration. Independently
wrap the declared TCP `Consumer` with `Rehydrate` using the receiver's
trusted tenant. Require an independently secured network: TCP itself
does not authenticate a peer or authorize a tenant.

Choose a threshold below the TCP envelope limit, allowing room for the
carrier. Small messages retain their ordinary framing. Large messages put
the canonical envelope into storage and send a small carrier. The
receiver checks and reconstructs the original envelope, including identity,
correlation and metadata, before running the application consumer. Missing
or temporarily unavailable payloads return a retry disposition without
calling the consumer. A corrupt or wrongly scoped token is rejected.
Accepting custody or losing the acknowledgement never deletes the payload.

Set retention to cover the original creation-to-send delay, retries and
dead-letter replay. A send whose retention window has expired fails rather
than creating an object eligible for immediate cleanup. Explicit deletion
is idempotent and should occur only after the application knows references
are no longer needed. When that cannot be known, use retention: the
filesystem sweeper inspects a bounded number of names per step, and the
optional S3 sweeper scans one bounded tenant page at a time. Versioned S3
buckets need a separate policy for old versions.

The behavioral reference is [Wolverine V6.62.0 claim checks][upstream].
This native increment implements immutable binary stores and an explicit
whole-envelope threshold on TCP. Wolverine property annotations, global
store routing, foreign token formats and durable document/saga integration
are separate behavior.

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
