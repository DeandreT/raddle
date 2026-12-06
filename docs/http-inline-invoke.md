# Native HTTP inline invocation

Merge `raddle_axum::transport::InvokeIngress::build()` into the application's
Axum router to mount `POST /_raddle/invoke`. Register each request and reply
pair with its own authorization predicate. The receiver verifies one bearer,
requires `Permission::Invoke`, and dispatches only a locally registered handler.
`request::<M>` uses the existing runtime's `Authenticated<M>` registration.
Neither an envelope header nor the requested reply contract grants authority.

By default the request and response use `application/vnd.raddle.envelope+json` with one
bounded canonical envelope. The required `raddle-reply-contract` header names
the registered reply contract. A mismatched contract is refused before
dispatch. A `200` reply has both correlation and causation set to the original
message ID. A handler failure is `500` with a correlated
`raddle.http.invoke-failure` envelope, without a private error string. A refusal
before dispatch, a remote handler failure, a deadline and a missing or
inconsistent reply are distinct outcomes.

Enable `transport-client` to create an `InvokeClient` with explicit alias,
HTTP(S) origin, tenant and bearer bindings. Call
`invoke::<Reply>(alias, tenant, &original_envelope)` for a typed result. The
client checks tenant binding, reply type and correlation. It does not
automatically redirect or retry, and starts no response listener. Use HTTPS
with an appropriate peer identity when crossing a trust boundary.

Enable `transport-cloudevents` and configure `InvokeIngress::with_cloud_events`
to accept a structured `application/cloudevents+json` request with a known
type alias and deterministic identity mapping. With `transport-client`,
`InvokeClient::invoke_cloud_event` sends that explicit format; the reply is
still a native envelope tied to the mapped original ID. The bearer remains
the authority for the peer's identity and tenant. Requests with native
metadata that the configured mapper cannot represent are refused before
sending. The existing invocation method and batch format are unchanged.

Enable `transport-messaging` for `InvokeIngress::scoped`, which uses the
application's existing `MessageBus` host and `ScopedRegistration`. Success
follows the committed root transaction and its staged cascades. It does not
promise that downstream handlers have executed or that separate post-commit
work has succeeded. A deadline or lost response is not proof of rollback.
Reconcile uncertain operations using the original stable business identity.
With both features enabled, `InvokeClient` implements `RemoteInvoker` for
ordinary explicitly routed `MessageBus` invocation.

The behavioral reference is Wolverine V6.62.0 inline request/reply. This
native profile does not assert compatibility with Wolverine binary replies or
its CloudEvents type and identity mapping.
