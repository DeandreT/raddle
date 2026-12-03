# raddle-admin

Payload-free PostgreSQL diagnostics for raddle. Supply `DATABASE_URL` through an
authorized child-process environment; never put credentials in command arguments.
The CLI prints neither its connection string nor underlying database errors.

```sh
raddle-admin check
raddle-admin stats <trusted-tenant>
raddle-admin inspect <trusted-tenant> <job-uuid>
raddle-admin failures <trusted-tenant> <job-uuid> [after]
raddle-admin replay <trusted-tenant> <job-uuid> <actor> '<reason>' --confirm-replay
```

`check`, `stats`, `inspect` and `failures` open server-enforced read-only connections.
`failures` lists up to 50 payload-free terminal episodes since the history
migration, even if the job was replayed or discarded. Pass `next_after` as the
next cursor when it is non-null. Restart the scan to include concurrent
transactions that committed a lower sequence after the previous page.
Jobs already dead when the migration runs remain inspectable and replayable
under existing rules. They have no synthetic history; their first new entry
appears only if they enter dead-letter custody again after migration.
On split-role PostgreSQL deployments, the application role that settles jobs
needs insert access to `raddle_dead_letter_history` and use of its identity
sequence; the diagnostics role needs select access.

Replay is the only write operation; it requires the explicit confirmation flag, actor
and reason, uses bounded tenant-scoped replay, and records an audit row.
There is no automatic migration, provisioning, payload dump or bulk replay.
Database permissions and the process operator remain the authorization boundary.
Each invocation has a 20-second overall budget and two-second pool acquisition.
