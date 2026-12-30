# Qualification

Use the repository's pinned Rust toolchain for production crates. Run each
package independently as well as the workspace: development dependency feature
unification can hide missing production features. The optional Service Bus
`emulator` feature and its separate conformance workspace are additional gates,
not substitutes for default-feature builds or live Azure qualification.

## Wolverine parity

[Parity work](https://github.com/DeandreT/raddle/issues/34) follows the latest
stable Wolverine release. [Track changes](https://github.com/DeandreT/raddle/issues/1031)
against the exact tag, commit and WolverineFx version. V6.62.0 references in
tests, guides and past results describe historical behavior only. No 7.x pass
can be inferred from them.

Run from the repository root with Python 3.10 or later:

```sh
python3 -B tools/test_wolverine.py  # offline fixtures
python3 -B tools/wolverine.py       # public GitHub and NuGet metadata
```

For GitHub rate limits, add `--gh` to the live command to use an authenticated
GitHub CLI. NuGet reads stay anonymous.
The [read-only workflow](../.github/workflows/wolverine.yml) runs daily and on
manual request. It never runs upstream code or writes back to the repository.
The same live check is an advisory release preflight. It adds no PR or release
gate. Read the assessment line even when the metadata matches.

- **0 — current metadata.** GitHub's [latest stable release](https://github.com/JasperFx/wolverine/releases/latest),
  its resolved tag and the highest stable [WolverineFx](https://www.nuget.org/packages/WolverineFx)
  version and repository commit agree with the recorded target. Sorting all
  Git tags would misclassify the historical [V3.6.1 release](https://github.com/JasperFx/wolverine/releases/tag/V7.36.1).
- **1 — drift.** Review a changed release, moved tag or source/package mismatch.
  Resolve discrepancies before using the new identity for comparisons.
- **2 — unknown.** Missing metadata, a timeout or a failed request leaves
  freshness unresolved. Retry without changing the recorded evidence.

The report compares the release with upstream `main` in both directions.
Follow the separate link from the previous observation to see changes between
releases. Main can diverge from a maintenance branch. Its movement alone
does not change the stable target.

When refreshing [the record](../tools/wolverine.json), update `target` and
`observed_main` independently. Review the linked changes for affected
capabilities, backends and failure paths. Keep `last_assessed` unchanged until
there is a new assessment. Record its scope, exact Raddle revision, upstream
commit, package version, reproducible checks, results and gaps in #34.
Link that evidence from `last_assessed.scope`. Separate Rust behavior from
cross-runtime interoperability. Neither discovery nor assessment grants a
blanket parity claim.

## Application framework checks

Core tests cover middleware entry/exit order, typed validation, cancellation and
permit release, finite cascading graphs, independent effect outcomes and owned
retry decisions. Host tests cover service restart exhaustion, readiness generation
fencing, permanent failure, cancellation and deadline-enforced task joining.

With a disposable `DATABASE_URL`, run the ignored PostgreSQL cluster, recurring,
saga-dispatch, event, operation-cancellation and operations tests as well as the
existing durability suites. Their cases exercise concurrent ownership, expired
leases and stale snapshots; interrupted transactional work; recurring progress;
event commit visibility; isolated stream checkpoints; and retained successful work.
Run `raddle-host`'s database tests and integrated application against a disposable
local RabbitMQ broker. Broker tests must use run-owned entity names and clean
those entities up; topology creation is explicit, never an implicit cloud step.

HTTP checks include real sockets for finite SSE and database-backed authenticated
readiness, while RPC checks use standard Tonic clients over actual HTTP/2 sockets.
The gRPC Protobuf contract is part of its package. CLI integration tests execute
the compiled binary against an isolated database, checking server-enforced
read-only diagnostics and explicitly confirmed tenant-scoped replay/audit.

Qualify each new package independently with default features as well as in the
workspace. Dependency feature unification is not proof that an isolated package
builds. Check package contents for its license, README, migrations and protocol
sources, and retain exact command exits rather than accepting filtered log output.

## Frozen-source qualification

Qualify the clean committed source that will be delivered, including all integrated
changes. Record its revision, the command plan and each command's actual exit
status in a fresh run directory. Earlier branch or package results do not qualify
a later integrated head. Keep execution receipts outside the source repository.

After an interruption, retain a passed stage only when the source revision,
working-tree cleanliness, command and verification configuration still match.
Confirm that the previous driver and its children have stopped before resuming.
Keep failed and interrupted attempts separate from their reruns; a later passing
attempt does not change an earlier outcome. Broker fixtures that acquire their
own compilation lease must not be wrapped in a second copy of that lease.

## Offline and database checks

The normal workspace suite covers typed runtime behavior, independent fan-out,
cancellation, wire framing/upcasting, HTTP schema contracts, and real-file SQLite
transactions. Unignored Axum PostgreSQL tests run in the normal suite, so supply
`DATABASE_URL` for an explicitly selected disposable server with database-create
permission even without `--ignored`. PostgreSQL tests allocate isolated databases
and cover transaction rollback, concurrent claims, process exits, upgrades from the
initial schema, saga state, and request/reply races.

Do not run the same SQLx PostgreSQL test concurrently from different checkouts
against one server. SQLx 0.8.6 derives its test database name from the test path,
not the checkout, so those runs can recreate or remove each other's database.
Use separate explicitly selected servers or serialize the entire test execution.
A compilation lease alone is insufficient when prebuilt test binaries continue
running after that lease is released.

`raddle-testkit` supplies a manual clock and bounded scripted transport. Scripts
distinguish failure before acceptance from lost confirmation after acceptance;
receipts retain identities rather than message bodies. Script exhaustion refuses
further sends instead of silently making them successful. Both persistence
implementations run the shared custody suite for duplicate identities, tenant
separation, and changed-content conflicts.

`Envelope::with_identity` provides deterministic message IDs and creation times.
Avoid using `sleep` to simulate durable due times: pass the manual clock's time
to storage claims. Wall-clock waits are appropriate only for actual transport
deadlines and cancellation boundaries.

## Fuzzing

The `fuzz` workspace is isolated from production dependency resolution. It uses
`cargo-fuzz` and a nightly toolchain with AddressSanitizer. Keep generated corpora,
artifacts, and build output outside the source tree or in ignored directories.
Seed the corpus with `fuzz/seeds/envelope.json`; the target checks that every
accepted envelope survives canonical serialization and preserves its identity,
contract, version, and headers. Bound local runs explicitly:

```sh
cargo +nightly fuzz run envelope -- -runs=50000 -max_len=1048577
```

Preserve minimized failures as regression tests before fixing them. A bounded
fuzz run is evidence for that run, not a proof of memory safety or protocol
correctness. Production code forbids unsafe Rust; dependencies need their own
security and license review.

## Platform qualification

Native Windows, Linux, and macOS qualification must run the same pinned-toolchain
format, Clippy, tests, build, and rustdoc gates. Test SQLite on a local native
filesystem and the transport adapters against isolated broker instances. A
Linux cross-check or successful target compilation is not a substitute for
native runtime tests on Windows or macOS. Do not mark an unavailable platform
qualified. Keep environment-specific receipts in the associated issue, not in
these reusable instructions.

## Package qualification

Verify the publishable package archives as well as the workspace checkout:

```sh
cargo +1.95.0 package --workspace --exclude raddle-servicebus --locked \
  --target-dir "$FRESH_PACKAGE_TARGET"
```

Use the pinned toolchain explicitly when running outside the checkout, where
`rust-toolchain.toml` does not select it. Start from a clean committed head and a
new head-specific package target, including its temporary registry. Cargo treats
registry package versions as immutable; reusing staging for a different source
head with the same version can select stale internal dependencies. Do not clear
shared Cargo caches to achieve this isolation.

This creates and builds local archives; it does not upload them. Inspect each
`.crate` archive, not an existing extracted directory. Verify that
`.cargo_vcs_info.json` names the exact committed head without a dirty flag,
compare the license bytes with the source license, and check the README, declared
targets and required protocol or migration files. Compare archived source content
with that revision and record archive digests and actual command exits outside
the repository. Packaging's library build does not compile every test target.

### Isolated archive test fixtures

Extract verified archives into a fresh fixture outside any source checkout. Use
their normalized `Cargo.toml` files, not `Cargo.toml.orig`. If internal packages
are not published, a temporary root workspace with `[patch.crates-io]` entries
may resolve them only to other extracted archives verified against the same
head. Do not point dependencies at a source checkout or recreate sibling source
directories. Check dependency metadata to confirm that every internal package
comes from the verified fixture.

Prepare the fixture's lock resolution before using `--locked`; when starting
with the packaged lockfile, `cargo +1.95.0 update --offline --workspace` can adjust
internal package sources without updating external dependencies. Record any
resolution or toolchain failure separately from test compilation failures. Use
a separate fresh target for each fixture and run from its workspace root. Run
`cargo +1.95.0 test --offline --locked` with the package, target and feature
selectors below and use `-- --list` to record test discovery before execution.
For HTTP's complete packaged target set:

```sh
cargo +1.95.0 test -p raddle-axum --all-targets --no-run --locked \
  --target-dir "$FRESH_FIXTURE_TARGET"
# Supply DATABASE_URL securely for an explicitly selected disposable PostgreSQL
# server with database-create permission before executing the tests.
cargo +1.95.0 test -p raddle-axum --all-targets --locked \
  --target-dir "$FRESH_FIXTURE_TARGET" -- --include-ignored --test-threads=1
```

Storage owns the checksummed migrations: they belong in the `raddle-postgres`
archive and are embedded by its public `Store::migrate` method. HTTP SQLx replay
fixtures use `#[sqlx::test(migrations = false)]` and explicitly call that migrator
before creating application tables or accessing storage. Do not copy migrations
into the HTTP archive or depend on `../postgres/migrations`. Keep the tests'
activation unchanged; unignored database tests also require `DATABASE_URL`.
Serialize the entire runtime against other checkouts using the same server, as
described above. Exercise replay, compensation, cancellation, process-crash
boundaries and successful-neighbor/failed-only retry assertions from the archives,
not just from the checkout.

Examples marked as test targets are also exercised by the workspace test suite;
the PostgreSQL walkthrough additionally needs the isolated database gate.

### Provider and Testkit selectors

Run the provider-local tests from their provider archives. Tests that depend
on Testkit live in the downstream `raddle-testkit` archive, where the provider
dependencies remain versioned. Workspace qualification enables Testkit's
`fault-checkpoints`, `host-fixtures`, `scenarios` and `tracked-http` features
for the formerly default-selected targets. The feature-gated TCP RPC check
still needs a separate run. For each target use the crate with `-p`, the target
with `--test`, and the listed features with `--features`.

| Original target | Archive target | Features and runtime |
| --- | --- | --- |
| Axum `tracked_http` | Testkit `tracked_http` | `tracked-http`; loopback HTTP |
| Axum `tracked_http_store_projections` | Testkit `tracked_http_store_projections` | `scenarios,tracked-http`; explicitly run the ignored SQLx test with disposable `DATABASE_URL` |
| Host `postgres` | Host `postgres` | Default; explicitly run the ignored SQLx outbox/transaction test with disposable `DATABASE_URL`; uses the embedded PostgreSQL migrator |
| Messaging `hosted_circuit_status` | Testkit `messaging_hosted_circuit_status` | `host-fixtures`; paused Tokio clock and real host policy queue |
| Messaging `testkit_handlers` | Testkit `messaging_testkit_handlers` | Default; in-process typed dispatch and policy tracking |
| Messaging `codec_rpc_tcp` | Messaging `codec_rpc_tcp` and Testkit `messaging_codec_rpc_tcp` | Messaging: `serialization-rpc`, real loopback TCP and a child of the same test binary. Testkit: `fault-checkpoints,serialization-rpc`, real loopback TCP |
| MySQL `outbox` | MySQL `outbox` and Testkit `mysql_outbox_hosted` | Default; explicitly run the ignored cases on a task-owned socket-only MariaDB 13.1.2 server with `RADDLE_MARIADB_SOCKET`, `USER` and database-create permission |
| PostgreSQL `conformance` | PostgreSQL `conformance` and Testkit `postgres_conformance` | Default; explicitly run both ignored tests with disposable `DATABASE_URL` |
| PostgreSQL `disposable_host_reset` | Testkit `postgres_disposable_host_reset` | `host-fixtures`; explicitly run the ignored test with disposable `DATABASE_URL` and a temporary SQLite file |
| PostgreSQL `tracked_projections` | Testkit `postgres_tracked_projections` | `scenarios`; explicitly run the ignored test with disposable `DATABASE_URL` and permission to create the secondary database |
| SQLite `conformance` | Testkit `sqlite_conformance` | Default; temporary file-backed SQLite |
| SQLite `durability` | SQLite `durability` | Default; temporary file-backed SQLite; includes `outbox_returns_its_transport_after_publication` |
| SQLite `host_fixture` | Testkit `sqlite_host_fixture` | `host-fixtures`; independent temporary SQLite files |
| SQLite `inbox_faults` | Testkit `sqlite_inbox_faults` | `fault-checkpoints`; temporary file-backed SQLite and loopback TCP |
| SQLite `testkit_handlers` | Testkit `sqlite_testkit_handlers` | Default; temporary file-backed SQLite |
| TCP `host_fixture` | Testkit `tcp_host_fixture` | `host-fixtures`; real loopback TCP and joined host shutdown |

In Messaging `codec_rpc_tcp`, run `selected_application_bodies_cross_processes_with_wire_captures_and_healthy_neighbors`
normally; it launches `selected_rpc_child` with the address and codec supplied
by the parent. The child stays ignored on its own. Run the withheld-reply
timeout and late-reply refusal as `testkit_withholds_a_prepared_tcp_reply_until_its_caller_times_out`
in Testkit. The SQLx tests still require an explicit `-- --ignored --test-threads=1`
run with an isolated, disposable server. Use task-owned native disk for the
SQLite files, and require actual case results rather than crediting discovery,
successful packaging, or ignored entries as execution.

MySQL `outbox` keeps its native assertions. Testkit `mysql_outbox_hosted` runs
`recipient::registered_host_recovers_offline_marks_and_dispatches_the_originals`
(formerly `recipient::hosted`) and
`scheduled::hosted_future_native_delivery_survives_store_reopen_and_respects_database_utc`
on the same kind of isolated MariaDB fixture. PostgreSQL `conformance` keeps
`upgrade_from_initial_schema_preserves_queued_work` against the archived
initial migration; Testkit `postgres_conformance` runs `shared_custody_contract`
with the provider's embedded migrator.

`raddle-servicebus` remains excluded from this registry-oriented verification
while it requires the patched vendored dependency. Its package metadata forbids
publication. Continue to qualify it from the source workspace and independent
conformance harness rather than replacing the patched client for packaging.
