# Version FS

[![Test](https://github.com/ben1009/version-fs/actions/workflows/test.yml/badge.svg)](https://github.com/ben1009/version-fs/actions/workflows/test.yml)
[![codecov](https://codecov.io/gh/ben1009/version-fs/graph/badge.svg)](https://codecov.io/gh/ben1009/version-fs)

**A workspace you can use like a local disk and version as one unit.**

Mount a Version FS workspace on Linux and use your usual editor, shell, build
tools, and Git commands. Write run logs through the Version FS CLI or SDK.
When you checkpoint, Version FS saves the mounted files, Git repositories,
native logs, and named artifacts together as one immutable **Generation**.
You can open that same version on another worker.

For example, an agent can install dependencies and prepare a dataset, then
checkpoint the workspace. Three workers can fork that checkpoint and try
different fixes. Each starts with the prepared files and the same log history.
Creating those forks copies zero volume blocks. Each worker fetches the blocks
it uses and stores its changes while sharing the original data.

The v0 MVP identifies the saved workspace by its Generation ID. The
[planned timestamp service](#planned-timestamp-coordination) adds a shared
timestamp for a coordinated version, so that workspace can also be opened
alongside the corresponding database and process snapshots.

## Why Version FS

Two runs at the same Git commit can have different datasets, untracked outputs,
and test logs. A Generation preserves those differences and ties the outputs
and evidence to the workspace that produced them.

### Why forks are cheap

A fork records new branch metadata pointing at existing immutable roots. It
copies zero volume blocks at creation. A fresh worker fetches the blocks it
touches, and its writes create new objects for changed extents and the map
paths that reference them. Unchanged extents remain shared. The storage cost
of a fork grows with its changes, and the read cost grows with its working set.

### Why this fits agent workflows

An agent can checkpoint after a build or dataset preparation, then give several
workers that same Generation to try different fixes. Each attempt starts with
the prepared files, repository state, and exact log and artifact views. The
workers share the base storage and persist their own changes. The winning
Generation can be promoted with its outputs and evidence intact, and a fresh
worker can inspect it without the original worker or its cache.

For an interrupted attempt, reattachment recovers the latest acknowledged
durable volume root. Retained Generations give the agent stable points to
compare, fork, or roll back to.

## Architecture

```mermaid
flowchart TD
    FILES["Files"] --> EXT4["ext4"]
    GIT["Git repositories"] --> EXT4
    EXT4 --> UBLK["Linux ublk"]
    UBLK --> WORKER["Volume worker<br/>Dirty blocks, cache, and recovery journals"]
    CLI["versionfs-cli"] -->|"Local control socket"| WORKER
    CLI --> CLIENT["SDK service client"]
    LOGS["Native ordered logs"] -->|"Append and read"| CLIENT
    WORKER --> CLIENT
    CLIENT -->|"Authenticated RPC"| SERVICE["versionfsd"]
    SERVICE --> AUTH["Metadata Authority<br/>Branches, live roots, Generations, and writer leases"]
    SERVICE --> OBJECTS["Immutable object store<br/>Extents, maps, log segments, and artifacts"]
    AUTH --> KV["toy-kv-engine with WAL"]
    AUTH -.-> PG["PostgreSQL · future"]
    OBJECTS --> BACKENDS["Amazon S3, Google Cloud Storage, or local directory"]
```

The volume worker serves filesystem I/O and buffers ordinary writes locally.
A successful FLUSH or FUA stores the changed extents and commits the branch's
live volume root. A checkpoint publishes a Generation that binds the volume,
native log and artifact roots, and provenance. A fresh worker can attach the
durable live root or fork a retained Generation and fetch blocks on demand.

`versionfs-core` defines the shared formats, persistent maps, and protocols.
The Metadata Authority currently uses toy-kv-engine for transactions and WAL
recovery. A future PostgreSQL adapter would implement the same authority contract.
See the [toy-kv-engine architecture](https://github.com/ben1009/toy-kv-engine#architecture).

### Branches and versions

A Generation records immutable roots for the volume, native logs, and artifacts.
The volume root shares unchanged extents through a copy-on-write map. Files and
Git repositories are versioned together through that volume.

- **Checkpoint** publishes a Generation from the captured roots. It writes
  changed data and new metadata while reusing existing objects.
- **Fork** creates a writable branch from a retained Generation by referencing
  its roots. A fresh worker fetches blocks on demand, and subsequent writes
  create new objects for the branch.
- **Roll back** moves the branch head to a retained Generation. If the branch
  has newer durable live state, the operator must explicitly discard it.
  A mounted worker must detach and reattach to use the restored root.

```text
main:       G1 ── G2 ── G3
                   ╲
experiment:         └── G4
```

Both branches can share data reachable from G2. Each subsequent checkpoint
stores its own changes.

### Planned timestamp coordination

A Global Timestamp Service (GTS) can give a coordinated checkpoint a shared
version coordinate. One checkpoint binds the process and database snapshots to
a Version FS Generation, which covers files, Git repositories, native logs, and
artifacts. Each participant establishes its own snapshot boundary.

```mermaid
flowchart TD
    GTS["Global Timestamp Service"] -->|"Timestamp T"| CHECKPOINT["Coordinated checkpoint<br/>Timestamp domain, history ID, and T"]
    CHECKPOINT --> PROCESS["Process snapshot at T"]
    CHECKPOINT --> DB["Database snapshot at T"]
    CHECKPOINT --> GEN["Version FS Generation bound at T"]
    GEN --> VIEWS["Files · Git repositories · Native logs · Artifacts"]
```

This coordination is planned for after v0. See the
[RFC-001 timestamp design](rfcs/001-version-fs.md#18-global-timestamps-across-process-memory-databases-and-version-fs).

## Design

- [RFC-001: Version FS Architecture](rfcs/001-version-fs.md)
- [RFC-002: Version FS MVP](rfcs/002-version-fs-mvp.md)
- [MVP Implementation Plan](docs/mvp-implementation-plan.md)

RFC-001 defines the architecture and core semantics; RFC-002 proposes the first
implementation and release criteria. Both are drafts. The implementation plan
translates RFC-002 into ordered work packages and completion evidence. P0's
canonical formats, shared golden vectors, and opt-in ublk/ext4 feasibility harness
are merged. P1 adds a workspace-scoped immutable S3 object layer and deterministic
tests; its real-S3 test is opt-in and uses a dedicated conformance bucket. P2
qualifies the MetadataAuthority contract with toy-kv, and P3 provides persistent
volume roots and native indexes. P4 adds the bounded local block path, verified
workspace cache, extent readers/diff, and an opt-in single-queue ublk adapter.
P5 adds backend-neutral control records and authority-backed tests for operation
replay, branch claims, writer/attachment fencing, retention protections, and
checkpoint capture admission. P6 adds an SDK barrier coordinator, local recovery
journal, and a typed S3 bridge for durable live-volume roots. `DirtyVolume`
remains volatile, while the generic ublk adapter derives FLUSH/FUA capability
from its supplied block device. Raw ublk FLUSH and native FUA recovery after
worker loss passed against Amazon S3. Durable ext4 fsync, freeze/thaw, and
fresh-worker remount passed with local object storage. A privileged harness
also published a frozen ext4 checkpoint and mounted a writable fork. The CLI
can serve a kernel device with `volume serve --ublk` when built with the
`ublk-adapter` feature. GCP qualification verified CLI-managed ext4 remount
and recovery after SIGKILL during a real ext4 freeze. See the
[P12 benchmark and qualification report](docs/p12-benchmarks.md). All items in
the [v0 implementation checklist](docs/mvp-implementation-plan.md) are complete.

## Operate the MVP

- [CLI build, permissions, and service contracts](docs/cli-and-service.md)
- [Device, recovery, and two-worker runbooks](docs/runbooks.md)
- [Dedicated test bucket and Amazon S3 conformance](docs/s3-conformance.md)

## Development

Install [rustup](https://rustup.rs/), then run:

```sh
./dev             # List development tasks; bootstrap cargo-make if necessary
./dev check       # Formatting, dependencies, Clippy, tests, docs, and spelling
./dev build       # Build every workspace target
./dev test-cov    # Generate HTML coverage when tests are available
```

The repository pins the same Rust toolchain and development tools as
[toy-kv-engine](https://github.com/ben1009/toy-kv-engine). See the
[development guide](docs/development.md) for CI, sanitizer commands, tool versions,
and the changes made while porting them.
