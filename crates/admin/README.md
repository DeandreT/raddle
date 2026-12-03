# raddle-admin

Payload-free PostgreSQL diagnostics for raddle. Supply `DATABASE_URL` through an
authorized child-process environment; never put credentials in command arguments.
The CLI prints neither its connection string nor underlying database errors.

```sh
raddle-admin check
raddle-admin stats <trusted-tenant>
raddle-admin inspect <trusted-tenant> <job-uuid>
raddle-admin failures <trusted-tenant> <job-uuid> [after]
raddle-admin failure-summary <trusted-tenant> [after]
raddle-admin archived-summary <trusted-tenant> [after]
raddle-admin replay <trusted-tenant> <job-uuid> <actor> '<reason>' --confirm-replay
raddle-admin archive <trusted-tenant> <classifier> <actor> '<reason>' --confirm-archive [after]
raddle-admin restore <trusted-tenant> <classifier> <actor> '<reason>' --confirm-restore [after]
raddle-admin expire-archives <trusted-tenant> <before-rfc3339> <limit> <actor> '<reason>' --confirm-expire-archives
```

`check`, `stats`, `inspect`, `failures` and both summary commands open
server-enforced read-only connections.
`failures` lists up to 50 payload-free terminal episodes since the history
migration, even if the job was replayed or discarded. Pass `next_after` as the
next cursor when it is non-null. Restart the scan to include concurrent
transactions that committed a lower sequence after the previous page.
Jobs already dead when the migration runs remain inspectable and replayable
under existing rules. They have no synthetic history; their first new entry
appears only if they enter dead-letter custody again after migration.
`failure-summary` counts current dead letters by destination, contract and
classifier in each bounded page. Continue with `next_after` even when a page
has no matching rows. Classifiers are native terminal codes, which do not
identify a foreign exception type or stack fingerprint.
On split-role PostgreSQL deployments, the application role that settles jobs
needs insert access to `raddle_dead_letter_history` and use of its identity
sequence; the diagnostics role needs select access.

Write commands require their explicit confirmation flag, actor and reason.
There is no automatic migration, provisioning, payload dump or bulk replay.
Database permissions and the process operator remain the authorization boundary.
Each invocation has a 20-second overall budget and two-second pool acquisition.

Applications can use `Store::summarize_dead_letters` for exact destination,
contract, classifier, header, and original message-ID intersections, plus
replay eligibility and half-open sent/failure time windows. Failure time falls
back to the canonical sent time for legacy jobs. Counts are per candidate page;
pages do not share a database snapshot.

After authorizing an operator's requested action, apply a filtered preview with
`DeadLetterSummaryPage::apply`. An unfiltered page cannot be applied. The action
only reaches the preview's readable, still-current failure episodes. Replay
preserves the original identity and enforces the normal admission quota; discard
keeps the audited tombstone. Locked or stale rows are unchanged. Each action
page commits together with its audit records.

### Archive and retention

An archive operation hides a dead letter from ordinary searches, counts and
replay. `archived-summary` lists archived targets and their archive timestamps.
Restore makes them visible again without replaying them. The CLI archive and
restore commands act on one bounded classifier-filtered page; pass `next_after`
to continue, and rescan from the beginning to retry locked rows. Applications
can select archived rows or both sets with `Store::summarize_dead_letters_in`
and apply the full set of supported filters. Discard by job ID also reaches an
archived job; replay always requires restoration.

`expire-archives` retires up to ten archived jobs strictly older than an
explicit archive-time cutoff. This is operator-driven and preserves the
terminal duplicate-protection record, payload and audits; it does not purge
payload bytes or sweep replay history. For split database roles, archive
writes require job updates and insert/returning access to
`raddle_dead_letter_archive_audit` and its identity sequence.
