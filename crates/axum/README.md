# raddle-axum

Authenticated Axum ingress over raddle's execution contracts. Typed synchronous
requests use the local runtime; durable acceptance uses the PostgreSQL store.
The router and its OpenAPI 3.1 document are generated from the same registrations.

Applications supply bearer authentication, tenant/subject identity, and explicit
permissions. Operational inspection, metrics, and audited replay are opt-in.
No listener is started automatically, and payloads are not logged by default.

Durable acceptance requires an idempotency key scoped to the authenticated tenant
and route. A 202 response means custody committed, not handler completion.

- [HTTP setup, identity, idempotency, and operations](https://github.com/DeandreT/raddle/blob/main/docs/http.md)
- [Runnable-router contract tests](https://github.com/DeandreT/raddle/blob/main/crates/axum/tests/contracts.rs)
- [Source repository and Git dependency usage](https://github.com/DeandreT/raddle)

MIT licensed. Source versions are not evidence of a registry release.
## Native endpoint contracts

The opt-in `raddle_axum::native` API prepares typed endpoint pipelines before the
existing core runtime is built. See [native HTTP contracts](../../docs/http-contracts.md)
for binding, response, policy, replay and remaining-parity boundaries. Existing
`ApiBuilder` behavior is unchanged.

### MySQL response replay

Enable `mysql-replay`, migrate a `raddle_mysql::Store`, and register the
operation with `EndpointRegistration::prepare_with_mysql_replay`. The
authenticated endpoint requires `Idempotency-Key`. Its namespace includes the
verified tenant and subject, the registered operation name, and the selected
API version. The fingerprint covers method, path, raw query and body bytes.
Use those inputs for any request differences that must distinguish retries.

Use `EndpointContext::mysql_connection` for ordinary InnoDB business SQL.
The handler's writes and its rendered status, JSON body and optional `Location`
commit together. The stored response format is limited to 1 MiB including
metadata. Arbitrary middleware headers, custom writers and streaming responses
are outside the replay contract. Keys and responses do not expire automatically.

Authorization runs on each attempt. An identical in-flight request waits for
the first transaction and replays its result if it commits. Changed input under
a committed key receives 422. A precommit refusal rolls back the writes and key
so a retry can run. A database or deadline failure returns 503; retry an
uncertain commit with the same key and request.

To opt into an immediate `409` for a matching unanswered claim, use
`prepare_with_mysql_replay_mode` with `MySqlReplayMode::SeparateClaim`.
It uses the same authorization, key scope, fingerprint, and response format
as atomic replay. Run the new migration and upgrade serving instances before
enabling this mode. Completed replies are shared across both modes.

The claim commits before the handler starts. While business work is running,
a different fingerprint returns `422` and a matching unanswered request
returns `409`. Business work commits next; the reply is recorded in a third
transaction. A confirmed precommit refusal rolls back the business writes
before releasing the claim. Cancellation, an uncertain commit, or failure
between commit and response recording can leave an unanswered claim. The
adapter keeps such a claim even after a store reopen. The default atomic
registration has no gap between its business commit and recording the reply.

Choose `MySqlReplayMode::SeparateClaimWithRetention` to give **new** claims a
deadline. `ResponseRetention::new` accepts whole seconds from one second to
30 days. The deadline is set from database UTC on the first insert and is not
extended on replay or recording. Existing rows with no stored deadline,
including all pre-upgrade rows and fresh atomic claims, remain indefinite.
The ordinary `SeparateClaim` option also remains indefinite.

Schedule `Store::prune_http_responses(tenant, limit)` from the application for
the configured tenant. Each call removes at most `limit` expired rows (1–1000),
with or without replies, in one transaction. For automatic store-wide cleanup,
explicitly enroll the store with
[`raddle-host`](../host/README.md#mysql-http-response-cleanup).
An expired row still replays or returns `409` until a pass actually removes it.
After removal, the same key can enroll again and cause a new business effect.
An older handler may still finish, but its token cannot record or release the
new owner's claim. Use a window that covers legitimate retries and handler
duration; `409` is not a lease, and retention does not guarantee exactly-once
business writes after cleanup.
