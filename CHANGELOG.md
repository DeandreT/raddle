# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0]

Initial milestone release of `raddle`, an MIT-licensed, stable-Rust native
messaging, durable execution, and application orchestration framework modeled on
Wolverine V6.62.0 with opt-in bidirectional `.NET` wire interoperability.

### Added

#### Core runtime, pipelines, and orchestration
- `raddle`: Typed local request/reply invocation and independent event fan-out
  with explicit task ownership, cancellation, message envelopes, schema
  versioning, and explicit upcasters.
- `raddle-messaging`: Explicit message bus, local queues, durable inbox/outbox
  dispatch, saga persistence, request/reply correlation, message families, and
  routing sources.
- `raddle-policies`, `raddle-batching`, `raddle-crypto`, and
  `raddle-claim-check`: Ordered async middleware, typed validation, bounded
  cascading commands and events, retry and error policies, native message
  batching and grouping, payload encryption, and external claim-check storage.
- `raddle-host` and `raddle-admin`: Supervised service hosting with bounded
  restarts, readiness generation fencing, graceful drain deadlines, Solo and
  Balanced cluster startup, fenced singleton agents, recurring schedules, and an
  administrative CLI for diagnostics and audited tenant-scoped replay.

#### Serialization and opt-in Wolverine interoperability
- `raddle-serialization`: Bounded canonical JSON, Protobuf, and CloudEvents
  serialization with explicit size and nesting limits.
- Opt-in `wolverine-interop` feature across `raddle-serialization`,
  `raddle-axum`, `raddle-grpc`, `raddle-postgres`, `raddle-sqlite`,
  `raddle-mysql`, `raddle-rabbitmq`, `raddle-kafka`, `raddle-redis`,
  `raddle-nats`, `raddle-mqtt`, `raddle-pubsub`, `raddle-sqs`, and `raddle-sns`
  providing bounded Wolverine V6.62.0 binary `EnvelopeSerializer` framing,
  endpoint-local message type alias and codec registries, dual timestamp
  parsing, `WolverineMetadata` sidecars, `.NET` mixed-endian `Guid` encoding,
  MemoryPack `1.21.3` framing, Newtonsoft-compatible JSON profiles, CloudEvents
  SignalR adapters, SQL transport queue adapters, and native broker wire
  adapters without changing native Raddle defaults.

#### HTTP, gRPC, and SignalR interfaces
- `raddle-axum`: Authenticated typed HTTP endpoints, generated OpenAPI 3.1
  contracts, durable idempotent acceptance with persisted full-response replay,
  bounded SSE, conditional GET revalidation, dead-letter operational endpoints,
  Wolverine HTTP messaging and durable batch endpoints, and SignalR transport
  adapters.
- `raddle-grpc`: Standard Tonic HTTP/2 gRPC transport, Protobuf JSON bridge,
  cluster peer coordination services, and opt-in Wolverine gRPC transport and
  Protobuf interop adapters.

#### Storage and durable SQL transports
- `raddle-postgres`: SQLx transactional inbox/outbox, schema migrations,
  fenced claims, tenant budgets, recurring schedules, cluster membership and
  singleton agent authority, event streams, aggregate rehydration, durable
  projections, dead-letter replay, and opt-in Wolverine PostgreSQL transport
  interoperability.
- `raddle-sqlite`: Single-node SQLite WAL custody and an opt-in Wolverine SQL
  transport adapter.
- `raddle-mysql`: MySQL-protocol transactional durable queues and an opt-in
  Wolverine SQL transport adapter. The qualified server is MariaDB 13.1.2; Oracle
  MySQL has not been qualified.
- `raddle-oracle`: Oracle durable inbox and outgoing custody.
- `raddle-memory`, `raddle-raven`, `raddle-cosmos`, `raddle-s3`, and
  `raddle-azure-blob`: In-memory store, document store adapters, and object
  storage claim-check backends.

#### Broker and streaming transports
- `raddle-rabbitmq`, `raddle-kafka`, `raddle-redis`, `raddle-nats`,
  `raddle-mqtt`, `raddle-pubsub`, `raddle-sqs`, `raddle-sns`, `raddle-pulsar`,
  and `raddle-tcp`: Native broker and streaming adapters with explicit
  acknowledgements, bounded prefetch, topology controls, and durable custody
  integration.
- `raddle-servicebus`: AMQP 1.0 confirmed publishing, peek-lock settlement, and
  session receivers (kept `publish = false` while using vendored AMQP client
  patches).

#### Testing and release workflow
- `raddle-testkit`: Deterministic manual clocks, scripted transport fault
  injection, and shared custody conformance helpers.
- `.github/workflows/release.yml`: Release-only GitHub Actions workflow scoped
  to `release/v*` branches, `v*` tags, and manual dispatch, verifying pinned
  Rust `1.95.0` formatting, strict Clippy, workspace tests, rustdoc,
  `cargo package --list` across publishable crates (excluding
  `raddle-servicebus`), and tagged source/checksum release assets without
  automatic crates.io publication.
