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

## Administrative diagnostics

Opt in with `ApiBuilder::admin_diagnostics` to serve `GET /_wolverine/api/nodes`
(JSON) and `GET /_wolverine/views/nodes` (HTML), or use `admin_diagnostics_at`
with a custom prefix. Both views require a verified bearer identity, `Inspect`,
and the application's approval to see the configured cluster and storage scope.
The view reports live PostgreSQL cluster membership and leases, with either
store totals or counts for explicitly configured tenant/store bindings. Legacy
registrations without a persistent node number are shown as unassigned. The
views contain no message payloads and do not register, assign, replay, or discard
anything.
