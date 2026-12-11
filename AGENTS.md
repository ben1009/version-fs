# Version FS development

Read `README.md`, `docs/development.md`, and the relevant RFC before changing a
subsystem. The MVP implementation and qualification evidence are tracked in
`docs/mvp-implementation-plan.md`.

## Workspace

- `versionfs-core`: formats, persistent maps, backend-neutral protocols.
- `versionfs-service`: object-store adapters, metadata authority, service handlers.
- `versionfs-sdk`: transport, Linux worker integration, capture coordination.
- `versionfs-cli`: operator commands, reference filesystem helpers, and the volume worker.

Keep core protocols independent of toy-kv and PostgreSQL. Add dependencies only
when they are used, inherit shared metadata/lints, and keep dependency declarations
sorted. The dated nightly and tool versions are documented in `docs/development.md`.

## Validation

Run `./dev check` before opening a PR. Use `./dev fmt` and `./dev sort-deps` for
explicit fixes; check tasks must not rewrite source files. Nextest is the preferred
test runner; run doc tests separately. Name process-global failpoint tests with
`failpoint_` so in-process sanitizer runs can exclude them. Keep protocol failure
tests with the state machines they validate.

Use the [P12 report](docs/p12-benchmarks.md) to identify which storage, durability,
real-S3, and privileged ublk scenarios have direct test evidence.
