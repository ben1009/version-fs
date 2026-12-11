# Version FS

[![Test](https://github.com/ben1009/version-fs/actions/workflows/test.yml/badge.svg)](https://github.com/ben1009/version-fs/actions/workflows/test.yml)
[![codecov](https://codecov.io/gh/ben1009/version-fs/graph/badge.svg)](https://codecov.io/gh/ben1009/version-fs)

**Resume an agent workspace on a new worker, and inspect what the agent recorded using the same Generation ID.**

Version FS is a versioned storage substrate for agents and automated workloads.
Mount a workspace as a Linux block device and use ordinary filesystems, editors,
shells, build tools, and Git. Checkpoint the workspace, fork independent writable
branches, and resume on a fresh worker without rebuilding the prepared environment
or copying the entire disk.

A **Generation** binds the captured block-volume state, native ordered logs,
named artifacts, and optional provenance into one immutable version. It gives
agents a version they can resume and operators a version they can inspect.
The original worker and its local cache need not survive; the durable object
store and Metadata Authority must remain available.

## Why Version FS

Agents do more than edit source code. They install dependencies, prepare
datasets, build software, generate artifacts, and accumulate execution logs.
Two attempts at the same Git commit can therefore have very different workspace
states. Rebuilding that state for every attempt wastes time and compute.

Version FS makes the prepared workspace itself a reusable, branchable unit
of storage, with the evidence produced by each attempt attached to its version.

| Approach | What it does well | What Version FS adds for agent workloads |
| --- | --- | --- |
| Git | Source history, diffs, and merges | Captures the block-volume state, including installed dependencies, untracked files, and datasets, alongside logs and artifacts. Git still runs normally inside the volume. |
| Volume and filesystem snapshots | Point-in-time disk or filesystem state; some already support cheap clones | A common Generation binds the volume to native logs, artifacts, and provenance, with branch and promotion semantics across those views. |
| Sandbox or VM snapshots | Restore an execution environment; some also preserve process memory | A separate storage lifecycle: attach the retained state to a fresh Linux worker, without requiring the original sandbox or its runtime snapshot format. |
| Object storage | Durable, scalable object persistence | A mountable, writable block device, ordered logs, versioned indexes, and atomic publication of workspace state. |

These approaches are complementary. Version FS does not replace Git's
source-level merge semantics or a runtime's process-memory snapshot facility.

### A resumable workspace is also an inspectable version

Forking alone is not the differentiator. Sandbox and VM platforms already
offer snapshot and fork mechanisms (for example,
[Daytona](https://www.daytona.io/docs/en/scale/) and
[Modal](https://modal.com/docs/guide/sandbox-persistence)).
Version FS focuses on the meaning of a retained storage version: the same
Generation ID identifies both the saved workspace and its recorded evidence.

```mermaid
flowchart TD
    ID["Generation ID"] --> CAT["Metadata Authority / catalog"]
    CAT --> G["Immutable Generation descriptor"]
    G --> V["Volume root"]
    G --> L["Native logs root"]
    G --> A["Artifacts root"]
    G -->|Optional recorded context| P["ProvenanceContext"]
    V --> D["Files, Git, dependencies, datasets"]
    L --> E["Recorded events and tool logs"]
    A --> O["Reports, outputs, named artifacts"]
    P --> C["Actor, execution, session, task, reason, trace"]
    P --> RL["Required logs root"]
    P --> RA["Required artifacts root"]
```

The optional [ProvenanceContext](docs/storage-format-v2.md#3-provenance-context-object)
is an immutable content-addressed object, not just a mutable tag. It records
the authenticated recording principal and supplied attribution fields.
Its required log and artifact roots are
[strong evidence references](docs/storage-format-v2.md#4-strong-evidence-edges):
graph verification checks them, and retention must account for them even if
they differ from the Generation's ordinary roots.

Agents explicitly supply context and record logs or artifacts. Version FS
does not automatically capture complete prompts, conversations, tool calls,
or process memory, and supplied attribution claims are not proof that every
reported action occurred.

### Demonstrated: discard the worker, keep the version

The existing [two-worker lifecycle test](versionfs-cli/tests/cli_lifecycle.rs)
exercises this property with a directory-backed object store and persistent
toy-kv metadata:

1. Worker A writes and flushes data, records a log and an artifact, and
   publishes Generation G1 with provenance.
2. Create a candidate branch from G1, detach Worker A, and delete its entire
   local state directory.
3. Promote the candidate back to the main branch, explicitly discarding
   later live state.
4. Start Worker B with an empty cache and verify the checkpointed block data.
5. Use the original G1 ID to inspect the recorded actor and sanitized reason,
   read the native log, and retrieve the named artifact.

This demonstrates worker-independent storage recovery and evidence inspection,
not recovery from S3 alone or restoration of a running process. The test
retains the Metadata Authority and object store. See the
[operator runbooks](docs/runbooks.md) for lifecycle and recovery boundaries.

### Where the advantages come from

- **Cheap forks without copying the disk.** A fork publishes branch metadata
  referencing existing immutable roots. It copies zero volume blocks at creation.
  Subsequent writes create new extents and copy only the affected paths in a
  persistent B+ tree; unchanged objects remain shared.
- **Fast access without restoring a full image.** Each Generation describes a
  complete logical state. A fresh worker resolves the root and fetches only the
  map nodes and data blocks it needs. Reads do not replay ancestor Generations.
  Initial access depends on the working set and cache, not a mandatory
  full-volume download.
- **Durable state independent of compute.** Changed extents are persisted in
  object storage before the Metadata Authority publishes the new live root.
  Successful FLUSH/FUA operations survive worker loss when both durable backends
  remain available. Writer leases and epochs fence stale writers. Local caches
  are disposable; unflushed writes are not guaranteed to survive.
- **One version for state and evidence.** A Generation binds the volume,
  native log and artifact roots, and provenance. Fork, inspect, roll back, or
  promote a version without manually coordinating unrelated disk snapshots,
  log exports, and artifact copies.
- **Ordinary Linux tools, independent storage backends.** The ublk interface
  exposes a standard block device, with ext4 as the qualified reference
  filesystem. Immutable content-addressed objects live in Amazon S3, Google
  Cloud Storage, or a local directory; the Metadata Authority currently uses
  toy-kv-engine with WAL. The storage format is not tied to a VM image or a
  particular sandbox provider.

### Example: one prepared workspace, many attempts

Prepare the environment once: install dependencies, build the project, and
load the dataset. Flush application and filesystem writes, then checkpoint
the workspace. Fork that Generation for several agents to explore different
solutions. Each starts from the same prepared state and log history, fetches
its working set on demand, and persists changes independently. Promote the
winning Generation with its outputs and evidence intact.

```mermaid
flowchart TD
    PREP["Prepare once: dependencies, build, dataset"] --> G0["Checkpoint G0"]
    G0 --> A["Agent A · writable fork"]
    G0 --> B["Agent B · writable fork"]
    G0 --> C["Agent C · writable fork"]
    A --> GA["GA · files + logs + artifacts"]
    B --> GB["GB · files + logs + artifacts"]
    C --> GC["GC · files + logs + artifacts"]
    GB --> WIN["Promote selected Generation"]
    WIN --> NEXT["Resume on a fresh worker"]
```

The CLI currently supports block-cut checkpoints. Filesystem-consistent
capture requires the SDK coordinator with a filesystem freeze or clean-unmount
boundary. A block cut does not include writes still buffered in the filesystem
page cache. Process memory and external database snapshots are outside the
current MVP; the [planned timestamp service](#branches-and-timestamped-versions)
will coordinate their version bindings.

### Trade-offs and qualification

Version FS prioritizes structural sharing, durable publication, and independently
readable versions over minimum synchronous-write latency. The current 64 KiB
extent format can amplify small random writes, and durable barriers include
object-store I/O and a metadata commit. Cold reads incur remote fetch latency.
Physical garbage collection is deferred beyond v0. A cheap fork is not a
guarantee of a warm-cache mount or faster I/O than a local disk.

The [P12 qualification report](docs/p12-benchmarks.md) records real Amazon S3
campaigns covering one million ext4 files, a 100 GiB file, 100,000 native log
appends, and acknowledged ublk writes recovered after worker loss. It also
records the benchmark provenance limitations. These are functional and workload
qualification results, not claims of comparative performance leadership.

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

### Branches and timestamped versions

Two agents can fork the same retained Generation. Each fork starts with the
same files, Git state, native logs, and artifacts. Their later writes go to
separate branches, and unchanged data stays shared.

```mermaid
flowchart TD
    BASE["Shared Generation G0<br/>Files, Git state, logs, and artifacts"]
    BASE -->|"Fork using existing roots"| A["Agent A<br/>Writable branch A"]
    BASE -->|"Fork using existing roots"| B["Agent B<br/>Writable branch B"]
    A -->|"Checkpoint"| GA["Generation GA<br/>Agent A results and logs"]
    B -->|"Checkpoint"| GB["Generation GB<br/>Agent B results and logs"]
    GTS["Global Timestamp Service · planned"]
    GTS -. "T1" .-> CA["Coordinated version at T1"]
    GTS -. "T2" .-> CB["Coordinated version at T2"]
    CA -. "Binds" .-> GA
    CB -. "Binds" .-> GB
    CA -.-> SA["A process and database snapshots"]
    CB -.-> SB["B process and database snapshots"]
```

Solid lines show v0 forking and checkpointing. Dashed lines show planned
coordination, where one shared timestamp binds each Generation to its
corresponding process and database snapshots. See the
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
[P12 benchmark and qualification report](docs/p12-benchmarks.md). All v0
implementation milestones and documented functional qualification scenarios
are complete. Some historical benchmark runs lack an exact reproducible source
revision; the report records these evidence limitations. See the
[v0 implementation checklist](docs/mvp-implementation-plan.md).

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
