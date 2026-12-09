# raddle-admin

Applications can opt into `application-diagnostics` and call
`application::write_command` before starting their host. `describe` and
`capabilities` write one JSON report from the prepared message bus, mounted
HTTP registrations, and gRPC descriptors. `describe-route` accepts a wire
contract or unambiguous short name, optionally followed by `@version`.
Rejected routing candidates and ambiguous names have structured output.
The `describe_application` example shows how to collect that report without
starting listeners or connecting to providers.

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
