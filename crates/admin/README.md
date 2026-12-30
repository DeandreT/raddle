# raddle-admin

Applications can opt into `application-diagnostics` and call
`application::write_command` before starting their host. `describe` and
`capabilities` write one JSON report from the prepared message bus, mounted
HTTP registrations, and gRPC descriptors. `describe-route` accepts a wire
contract or unambiguous short name, optionally followed by `@version`.
Rejected routing candidates and ambiguous names have structured output.
The `describe_application` example shows how to collect that report without
starting listeners or connecting to providers.

### Find stored messages after a handler rename

With `application-diagnostics`, explicitly inspect each authorized PostgreSQL
store and local subscription before starting workers. Use the same `Store`
and fully registered `Worker` or `DurableEndpoint` as the application.
Offline commands and ordinary startup never run this check.

```rust,ignore
use raddle_admin::stored_messages::{Inspection, Registry, Scope};

let report = Inspection::Postgres(&store, Registry::Worker(&worker))
    .describe(Scope {
        store_name: "main", tenant: "north", source: "orders", destination: "fulfillment",
    }).await;
// For a durable endpoint, use Registry::Durable(&endpoint).
serde_json::to_writer_pretty(std::io::stdout(), &report)?;
// Optional at startup: one warning for unknown types, silent for known types.
report.warn_if_unknown(std::io::stderr())?;
```

Use a public store alias, never a connection string. `postgresql://main`
identifies that alias. Only `checked` with no findings means the slice is
clean. `absent` means no store or visible jobs table, `unsupported` means
the provider or schema lacks support, `unchecked` includes a disabled check
or mismatched registry, and `failed` includes timeouts and unreadable metadata.
Inspect status even when no warning was written.

The read-only query groups local jobs by contract, version and location.
Pending explicit bookings count once as scheduled, retries and leased work
as incoming, and current unarchived dead letters as dead letters. It excludes
finished work and outgoing deliveries. `Worker` looks up names before codec
migration; `DurableEndpoint` matches exact versions. This check does not
validate payload compatibility, claim work or run handlers.

Payload-free PostgreSQL diagnostics and maintenance for raddle. Supply connection
URLs through an authorized child-process environment; never put credentials in
command arguments.
The CLI prints neither its connection string nor underlying database errors.

```sh
raddle-admin check
raddle-admin setup --confirm-setup
raddle-admin stats <trusted-tenant>
raddle-admin inspect <trusted-tenant> <job-uuid>
raddle-admin failures <trusted-tenant> <job-uuid> [after]
raddle-admin failure-summary <trusted-tenant> [after]
raddle-admin replay <trusted-tenant> <job-uuid> <actor> '<reason>' --confirm-replay
raddle-admin storage rebuild <database> <schema> [--logical-deduplication-mode hash|string|disabled] --confirm-rebuild
```

These commands except `storage rebuild` use `DATABASE_URL`. Diagnostics, including
`failures` and `failure-summary`, open server-enforced read-only connections.
Replay requires confirmation, actor
and reason, uses the normal tenant-scoped replay rules, and records an audit row.
`setup --confirm-setup` applies pending versioned PostgreSQL migrations to the
configured database without clearing envelope or application data.
Database permissions and the process operator remain the authorization boundary.
Setup has a five-minute overall budget. Other commands have a 20-second budget.
Pool acquisition is bounded to two seconds.

`failures` pages retained terminal episodes for one job, including after replay or
discard. Episodes are recorded only after the history migration. `failure-summary`
counts current dead letters by destination, contract, and classifier within one
bounded page. Pass `next_after` to the same command to continue; neither command
outputs payloads.

## Archive and retire dead letters

```sh
raddle-admin archived-summary <trusted-tenant> [after]
raddle-admin archive <trusted-tenant> <classifier> <actor> '<reason>' --confirm-archive [after]
raddle-admin restore <trusted-tenant> <classifier> <actor> '<reason>' --confirm-restore [after]
raddle-admin expire-archives <trusted-tenant> <before-rfc3339> <limit> <actor> '<reason>' --confirm-expire-archives
```

Archive and restore act on one bounded candidate page. The classifier is an
exact filter; use the returned `next_after` to continue. Archived jobs are
hidden from ordinary dead-letter summaries and cannot replay until restored.
Expiration uses an exclusive archive-time cutoff and a limit from one through
ten. It leaves a terminal tombstone with the original identity, retained
envelope, history, and audit. Check current custody before retrying an action
whose commit outcome is uncertain.

## Rebuild one PostgreSQL envelope store

Stop producers, workers, and maintenance tasks for the selected store first.
Set `RADDLE_REBUILD_DATABASE_URL` to a PostgreSQL URL with an explicit host (or
percent-encoded Unix socket directory), port, user, and database in the URL
itself. `storage rebuild` never uses `DATABASE_URL`. The confirmed database and
existing schema must match the selected target.

The command applies Raddle’s pending versioned PostgreSQL migrations, then clears
envelope and associated delivery data for every tenant in that schema. It does
not drop the schema, repair arbitrary drift, reset cluster membership, enumerate
other stores, or purge external transport queues. Application tables are outside
the operation. The migrations and clear commit separately: if the clear fails,
successfully applied migrations remain. If the connection is lost at commit,
inspect the store before rerunning.

Rebuild also clears logical handler claims for the selected comparison mode
when its table exists. The default is `hash`, matching `Store::new`. Pass
`--logical-deduplication-mode string` for string comparison or
`--logical-deduplication-mode disabled` to retain dormant claims when the
application is not using logical deduplication. Put the option before
`--confirm-rebuild`. Rebuild does not provision claim tables or clear the
other mode's claims.

## Inspect, compare and export storage schema

```sh
raddle-admin storage schema shape postgres public > expected.json
raddle-admin storage schema diff postgres public expected.json
raddle-admin storage schema shape sqlite /path/to/existing.sqlite
raddle-admin storage schema shape mariadb raddle_database
raddle-admin storage schema export postgres > migrations.json
```

Use `postgres` with `DATABASE_URL` and an explicit schema, `sqlite` with an
existing file, or `mariadb` with `RADDLE_MARIADB_DATABASE_URL` and its exact
database name. Inspection uses read-only connections or transactions and
the `raddle_` table namespace. It reads catalog structure, including indexes
and constraints, without querying table rows. Unrelated application objects
and the shared SQLx migration journal are outside this namespace. Capture
snapshots with an account that can see the selected storage catalog, while
no schema changes are running. Catalog definitions can include names and
SQL defaults from those storage objects.

`shape` emits a versioned JSON snapshot. An empty `entries` array means no
visible storage objects; it does not mean the connection failed. Capture
expected shape from a known migration state on the same provider. `diff`
reports added, missing and changed entries; exit status 3 means the catalog
differs, and status 1 means the check could not complete. It never repairs
drift.

`export` works offline for all three providers. It writes the exact upward
migration SQL, version, SHA-384 and transaction flag from the provider's
compiled migration catalog. It does not run migrations or generate SQL to
transform a live snapshot. Opt-in runtime-created objects appear in shape
when present; they are not in the versioned migration export.
