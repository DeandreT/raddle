# Typed JSON Patch requests

Use `EndpointRegistration::prepare_json_patch` with `Endpoint::Input = JsonPatch<Order>`,
required `BodyMode::Json` and an explicit request byte limit. Leave `accepts`
unset. This registration reserves `application/json-patch+json` and
`application/json` for the same operation, including its OpenAPI request
schema. The verb alone enables nothing. Ordinary registrations keep their
existing media and readers.

In `bind`, read the document with `request.json_or_422().await?` or use
`request.json().await?` for the 400 compatibility policy. Unreadable JSON,
missing operation fields, unknown operation names and arrays longer than
128 operations fail at binding. An unsupported media type returns 415 and
an oversized request returns 413. The document is an ordered array, not a
partial resource object.

After authentication, use `authorize` to check resource ownership and the
operations exposed by `patch.operations()`. Allow only authorized fields,
including reads by `test`, both pointers of `copy` and `move`, and deletion
by `move`. Check escaped tokens, root and ancestor access and shifting array
positions. Prefer a dedicated writable DTO that excludes protected fields.

In the handler, call `patch.apply(&order, max_result_bytes)?`. It evaluates
add, remove, replace, move, copy and test against the serialized DTO in order.
Pointers use RFC 6901 escaping. Array insertion allows `-` for append; move
evaluates the destination after removal. Each intermediate document must
fit the encoded result budget and at most 64 container levels. Use a bounded
starting DTO. The byte check is on encoded JSON, not peak memory. Application
is synchronous and bounded; it has no internal cancellation point.

The final conversion uses Serde once, after all operations. Use a
round-trippable DTO with `#[serde(deny_unknown_fields)]` and validate the
candidate before saving. Serde defaults, optional fields and custom converters
affect the result. A transient type mismatch corrected by a later operation
can succeed. This differs from
WolverineFx.Http.JsonPatch 7.4.4's in-place typed application, where earlier
mutations can survive an error.

`test` compares parsed `serde_json` numbers. An integer and a float match
only when the float is integral, equals the integer and lies strictly
between −2⁵³ and 2⁵³. Thus `1` matches `1.0`, but even `9007199254740992`
and `9007199254740992.0` fail closed: `9007199254740993.0` can round to
that same float. Use integer literals on both sides for exact large integers
within Serde's `i64`/`u64` range. Float comparisons retain binary64 precision;
the original decimal digits are unavailable after parsing.

Map the returned `Problem` through `Endpoint::map_error` (the default
redacts domain errors to 500). Invalid pointers, failed tests, growth beyond
the result limit and invalid final DTOs return 422 under either reader.
`urn:raddle:json-patch:application` identifies the problem with title
`The JSON patch could not be applied`, a safe detail and an `errors` list.
The message identifies the operation or final conversion boundary without
echoing paths, values or deserializer text.

`apply` returns a candidate and never saves it. Dropping the request before
the handler produces effects leaves no patch write. The handler owns version
checks, validation, cancellation at await points and enrollment in a store
transaction. External effects and completed commits cannot be undone by
dropping a future. The [mounted example](../crates/axum/tests/native_json_decoder/json_patch.rs)
uses a success-only in-memory effect to demonstrate this boundary.
