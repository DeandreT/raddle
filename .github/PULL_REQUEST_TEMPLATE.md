<!--
Keep one focused change per pull request; submit unrelated cleanup separately.
Link the issue below (`Fixes #N` when resolved, `Part of #N` for one piece).
Keep qualification results in updates on the linked issue rather than here.
Use synthetic data only; keep credentials, real payloads, and private material
out of titles, descriptions, diffs, commit history, and attachments.
See CONTRIBUTING.md for style, verification, and delivery rules.
-->

## What and why

<!-- Explain in plain words:
     - what was wrong or missing, as a caller or operator saw it
     - what changed instead, and why if there was a real design choice
     - what nearby behavior is intentionally left unchanged
     Link the issue (`Fixes #N` or `Part of #N`).
     Omit file lists, diff walkthroughs, commit hashes, and command or test counts. -->

## Affected crates and contracts

<!-- Name the affected crates, feature flags, and exercised platforms or backends
     (for example Linux/Windows/macOS, SQLite, PostgreSQL, RabbitMQ, Service Bus,
     HTTP, gRPC, or CLI). Note any persisted schema, migration checksum, wire
     envelope, upcaster, OpenAPI, Protobuf, or CLI compatibility impact. -->

## Evidence and limits

<!-- Point to the issue comment recording current-head qualification results.
     Summarize only what matters for review:
     - live path exercised (runtime, OS/backend, observed outcome) for behavior changes
     - comparable before/after measurement if claiming a performance change
     - current native before/after screenshots (or short recording) for any visible
       UI change, or note that no visual surface changed
     - platforms, adapters, or features not exercised -->

## Known problems

<!-- List any remaining issues, partial coverage, or follow-up work honestly.
     Do not mark an untested platform or unqualified feature as ready. -->
