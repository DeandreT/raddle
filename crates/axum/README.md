# raddle-axum

Use `NativeApiBuilder::new_async` for bearer verification that needs to await
application I/O. The verifier runs before binding or resource authorization.
`InvalidCredentials` produces a bearer challenge on protected endpoints;
`Unavailable` returns a redacted 503 even on an anonymous endpoint. An
anonymous request with no credentials can still proceed without an identity.

Native endpoints can use `RequestInput::json_with` for an endpoint-specific
JSON conversion. It shares the declared body mode, media checks and byte
limit with the default JSON reader. The decoder supplies its input schema
through `Endpoint::body_schema` and handles its own syntax and null policies.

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
