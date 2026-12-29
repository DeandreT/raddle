# Contributing

## Before you start

Search existing issues first. Keep one focused change per pull request, and
submit unrelated cleanup separately.

- **Bug fix.** Open or find a focused issue with the affected crate, Rust
  version, operating system, a small synthetic reproduction, and expected versus
  actual behavior.
- **Feature or contract change.** Open an issue first for new features, broad
  API changes, wire-format changes, or storage-migration changes. Describe the
  task and desired behavior concisely before building a large diff.

Link the issue in the pull request with `Fixes #N` when the change resolves it,
or `Part of #N` for one piece of larger work.

## Design and style

Follow [Google's Rust style guide](https://google.github.io/styleguide/rustguide.html)
and the [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/).
Chromium- and Fuchsia-specific runtime, build-system, and layout rules do not
apply to this Cargo/Tokio project.

- Prefer ownership and borrowing; use shared ownership where independent async
  execution genuinely needs it. Do not clone data merely to bypass borrowing.
- Prefer ordinary functions and types over macros or generated APIs.
- Introduce traits for actual generic or adapter boundaries, not to organize code.
- Use typed errors, meaningful newtypes, descriptive lifetimes, and explicit
  delivery policies instead of ambiguous boolean parameters.
- Keep implementation in focused leaf modules. Non-leaf modules primarily
  declare modules and re-export their public API.
- Import types directly and qualify free functions through their modules. Avoid
  glob imports and preludes. Group imports by the module that defines them.
- Document observable behavior, error cases, cancellation, and invariants. Public
  enums that may grow are non-exhaustive.
- Use stable Rust (`rust-toolchain.toml` pins **1.95.0**, matching
  `rust-version = "1.95"` in `Cargo.toml`), rustfmt, and safe code. Production
  code must not use `unwrap` or `expect` for recoverable failures.
- Test defaults and feature combinations without assuming optional runtime or
  transport features are enabled by dependency feature unification.

## Local setup and verification

Run Cargo from the repository root so [`rust-toolchain.toml`](rust-toolchain.toml)
selects the pinned Rust 1.95 toolchain. Use the checks in
[Development](README.md#development):

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo build --workspace --all-targets --locked
cargo doc --workspace --no-deps --locked
```

Follow [Qualification](docs/qualification.md) for disposable PostgreSQL setup,
isolated per-crate default-feature checks, package archive verification,
platform boundaries, and fuzzing. Exercise changed user-facing paths against
the real local runtime, CLI, HTTP/gRPC endpoints, or
[durable walkthroughs](docs/walkthroughs.md) using a dedicated file or confirmed
isolated database.

For documentation-only changes, verify links, referenced commands, markdown
rendering, and `git diff --check`; skip full workspace builds unless code or
examples changed.

## Pull requests and delivery

Use conventional commit subjects. Keep the
[pull request](.github/PULL_REQUEST_TEMPLATE.md) short and easy to scan:
explain what changed, why you chose this approach, what nearby behavior stays
unchanged, which crates and contracts are affected, and any known problems or
unverified targets. Omit file lists, diff walkthroughs, commit hashes, and raw
command dumps from the PR description.

Keep qualification results in issue updates on the linked issue rather than in
pull request descriptions. Evidence must cover the current committed head;
re-run affected checks after later edits. Include:

- Current check outcomes and limits for the exact head, naming any platforms,
  adapters, or features not exercised.
- Live observations (runtime, OS/backend, and observed result) when behavior
  changes on a user-facing, CLI, HTTP/gRPC, or walkthrough path.
- Comparable before-and-after measurements on the same quiet host and pinned
  toolchain for performance claims, such as the standalone Criterion benchmark
  in [Development](README.md#development).
- Current before-and-after native screenshots from the running app directly on
  the PR (or a short recording for interactions) if a change affects any visible
  UI surface; otherwise note that no visual surface changed.
- Known problems and remaining gaps stated plainly rather than pre-filled as
  resolved.

Qualify ordinary pull requests locally with the relevant README checks. Merge
only with an exact-head guard against the commit that passed local verification.
Do not wait for hosted CI to merge ordinary pull requests.

Advisory review feedback may highlight defects, contract risks, or missing
evidence; evaluate each finding against the current change, fix confirmed
issues, and explain disagreements or inapplicable points. Maintainers decide
readiness and merge eligibility.

GitHub Actions ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) checks
formatting, Clippy, workspace tests (with `cargo nextest` and `raddle-testkit`
features), doctests, and docs on pull requests and pushes to `main`. The test
job uses disposable PostgreSQL 18. For local runs, follow the
[database setup](docs/qualification.md#offline-and-database-checks).

Release branches (`release/v*`) and release tags (`v*`) run the separate
[`.github/workflows/release.yml`](.github/workflows/release.yml). Milestone
releases wait for that workflow to pass before cutting or publishing release
assets. An unqualified feature or untested platform must not be described as
production ready.

Test Service Bus and Switchyard independently. Search for an existing upstream
issue before reporting a Switchyard defect. Include a minimal sanitized
reproduction, expected/actual protocol behavior, and the exact tested revision.
Use synthetic data only; never commit credentials, real customer payloads, or
private reference material.

Contributions are licensed under the repository's [MIT license](LICENSE).
