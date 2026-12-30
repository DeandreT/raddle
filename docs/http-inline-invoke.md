# Native HTTP inline invocation

Merge `raddle_axum::transport::InvokeIngress::build()` into the application's
Axum router to mount `POST /_raddle/invoke`. Register each request and reply
pair with its own authorization predicate. The receiver verifies one bearer,
requires `Permission::Invoke`, and dispatches only a locally registered handler.
`request::<M>` uses the existing runtime's `Authenticated<M>` registration.
Neither an envelope header nor the requested reply contract grants authority.

The default request and response format, `application/vnd.raddle.envelope+json`,
uses one bounded canonical plaintext envelope. Native grouping and protected frames
require a different transport profile. The `raddle-reply-contract` header names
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
`InvokeClient::invoke_cloud_event` sends that request explicitly; the reply
remains a native envelope tied to the mapped original ID. The bearer remains
the authority for the caller's identity and tenant. The client refuses native
metadata the configured mapper cannot represent. Native `invoke` and batch
publication keep their own formats.

Enable `transport-messaging` for `InvokeIngress::scoped`, which uses the
application's existing `MessageBus` host and `ScopedRegistration`. Success
follows the committed root transaction and its staged cascades. It does not
promise that downstream handlers have executed or that separate post-commit
work has succeeded. A deadline or lost response is not proof of rollback.
Reconcile uncertain operations using the original stable business identity.
With `transport-client` and `transport-messaging`, `InvokeClient` implements
`RemoteInvoker` for ordinary explicitly routed `MessageBus` invocation.

For an [ordered handler set](handler-dispatch.md), register
`ingress.scoped_reply::<Question, Answer, _>(bus, plan, authorize)` with
the plan from `register_ordered`. Declare `project_reply::<Question, Answer>`
on exactly one group. Only that group runs, with its own child envelope.
The HTTP response still identifies the original request. Missing or ambiguous
producers yield the same correlated failure as a handler error, before any
group starts. If post-commit work fails the client sees an uncertain result;
the transaction has already committed.

This follows [Wolverine V7.4.4 typed HTTP selection](https://github.com/JasperFx/wolverine/blob/e7e9d5d37b5463632003eea944310428cf406023/src/Http/Wolverine.Http.Tests/Transport/invoke_with_several_handler_types_5138.cs).
The native route requires one explicit reply contract per request type and
version. Omitting the header never requests fan-out. This
native profile does not assert compatibility with Wolverine binary replies or
its CloudEvents type and identity mapping.
