# raddle-grpc

Typed raddle requests over standard protobuf gRPC/HTTP/2, with application-owned
bearer verification, exact contract/version and permission allowlists, bounded
messages and metadata, admission budgets, deadlines and cancellation.

The stable [`raddle.v1.Dispatch`](proto/raddle/v1/dispatch.proto) unary service
carries versioned JSON application schemas inside protobuf bytes. For native
application protobuf schemas, register a generated Tonic service with
`GrpcService::typed()` and bridge its unary, server-streaming, client-streaming
and bidirectional methods to ordinary `Authenticated<M>` runtime handlers.

The separate `raddle.peer.v1.Peer` service carries confirmed native messages,
batches and inline calls. The `messaging` feature composes peer delivery with
MessageBus routes and lets generated unary methods call existing enrolled
transactional handlers.

Listeners, TLS and credential verification remain application owned. Ordinary
RPC invocation does not imply durable acceptance or retry.
See [the gRPC guide](https://github.com/DeandreT/raddle/blob/main/docs/grpc.md) for the protocol and security contract.

MIT licensed.
