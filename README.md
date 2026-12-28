# Version FS

[![Test](https://github.com/ben1009/version-fs/actions/workflows/test.yml/badge.svg)](https://github.com/ben1009/version-fs/actions/workflows/test.yml)
[![codecov](https://codecov.io/gh/ben1009/version-fs/graph/badge.svg)](https://codecov.io/gh/ben1009/version-fs)

**Versioned storage for AI agents and automated workloads, built in Rust.**

If a worker disappears halfway through a task, what should another worker
be able to recover from the last checkpoint?

A **Generation** gives that checkpoint a single ID. It binds the workspace
volume, ordered logs, named artifacts, and optional provenance into an
immutable version. A new worker can inspect the recorded evidence or fork
the workspace and continue with ordinary Linux tools, without copying the
entire disk.

**License:** [PolyForm Noncommercial 1.0.0](LICENSE) · [Commercial licensing](#license)

**Status:** v0 MVP implementation and documented functional qualification
are complete. This is not a claim of production readiness.

[Quick Start](#quick-start) · [Generation Model](#generation-model) ·
[Runtime Snapshots](#runtime-snapshots-with-firecracker-planned) ·
[Native Streams](#native-durable-streams) · [Architecture](#architecture) ·
[Durability](#durability-and-recovery) · [Qualification](#qualification-results)

## Quick Start

On Linux with the pinned Rust toolchain, Bash and Python 3:

```bash
git clone https://github.com/ben1009/version-fs.git
cd version-fs
./scripts/two-worker-demo.sh
```

The [demo script](scripts/two-worker-demo.sh) builds the service and CLI, starts
a local Metadata Authority and directory object store, writes and flushes
blocks on Worker A, publishes G1 with provenance, deletes Worker A's local
state, then forks G1 and verifies the saved bytes on Worker B with a clean cache.
It uses the socket-only block path, requires no S3 credentials or privileged
ublk device, and cleans up its temporary data on exit.

The broader [two-worker lifecycle test](versionfs-cli/tests/cli_lifecycle.rs)
also exercises promotion and retrieval of logs and artifacts by Generation ID.
For the kernel block device, ext4 mount, real object-store setup, and recovery
procedures, see the [operator runbooks](docs/runbooks.md) and
[CLI/service guide](docs/cli-and-service.md).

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

Sandbox platforms such as [Daytona](https://www.daytona.io/docs/en/scale/)
and [Modal](https://modal.com/docs/guide/sandbox-persistence) offer their own
snapshot mechanisms. Version FS does not replace Git's
source-level merge semantics or a runtime's process-memory snapshot facility.

## Generation Model

### Designing backward from a Generation

Version FS starts with one guarantee. **Every retained Generation must be
readable on its own**, even after the original worker disappears and the
branch advances. A Generation is logically complete even when it shares
most of its physical data with other versions.

That guarantee and the cost of keeping many versions guide the storage design.

| What a caller needs | How Version FS provides it |
| --- | --- |
| Open G1 after the branch advances to G2 | A branch is a movable reference. G1 keeps its own immutable roots, so reading it requires no replay of ancestor Generations. |
| Recover the workspace and the evidence recorded with it | The Metadata Authority publishes a single descriptor binding the captured roots and optional provenance in one transaction. |
| Fork a large workspace without copying its blocks | A fork references existing roots. Writes create new extents and copy only the affected paths in the persistent B+ tree. |
| Replace a worker without accepting stale writes | The new worker fetches objects on demand. Writer leases and epochs fence the previous writer. |
| Keep shared data alive when one branch disappears | Retention protects objects reachable from retained roots. v0 reports reachability and leaves physical deletion to future work. |

The [block device](#architecture) gives Linux applications a familiar way
to access one part of this state. Git, build tools, and editors use ext4
over ublk. [Native logs](#native-durable-streams) and named artifacts can be
read by Generation ID without mounting the volume.

**Which state survives?** FLUSH and FUA make volume writes durable on the
live branch. A checkpoint publishes a retained Generation. Recovery requires
the Metadata Authority and durable object store. The worker's local cache
is disposable. Unflushed writes can be lost.

### Inspect a workspace by Generation ID

A single Generation ID identifies both the saved workspace and its recorded
evidence. This makes it possible to inspect the inputs and outputs of an
attempt after its worker is gone.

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
    WIN --> NEXT["Attach on a fresh worker"]
```

The CLI currently supports block-cut checkpoints. Filesystem-consistent
capture requires the SDK coordinator with a filesystem freeze or clean-unmount
boundary. A block cut does not include writes still buffered in the filesystem
page cache. Process memory and external database snapshots are outside the
current MVP; the [planned timestamp service](#branches-and-timestamped-versions)
will coordinate their version bindings.

## Branches and timestamped versions

A Generation lets a new worker pick up the files, logs, and artifacts of an
earlier attempt. Continuing a running process also requires its execution
state. [Tensorlake](https://docs.tensorlake.ai/sandboxes/snapshots) illustrates
this distinction with filesystem and memory snapshots.

### Runtime snapshots with Firecracker (planned)

In this design, [Firecracker](https://github.com/firecracker-microvm/firecracker/blob/main/docs/snapshotting/snapshot-support.md)
captures guest memory and VM state. Version FS stores both files as named
artifacts alongside the matching workspace. Solid arrows show the storage
path available in v0. Dashed arrows show the proposed runtime integration.

```mermaid
flowchart TD
    S["Agent sandbox"] -.-> F["Firecracker"]
    S --> V["Version FS"]
    F -.-> M["Guest memory image"]
    F -.-> D["VM state file"]
    M -.-> A["Named artifacts"]
    D -.-> A
    V --> A
    V --> R["Volume root"]
    V --> L["Ordered logs"]
    A --> G["Generation G1"]
    R --> G
    L --> G
```

The sandbox coordinator must pause the VM and coordinate outstanding I/O
so the snapshot and backing volume reflect the same instant. Version FS
protects the artifact bytes under the Generation's integrity and retention
rules. The runtime checks compatibility and restores the VM.

Suppose a renderer loads `scene.json` at G1. While it is paused, another
agent edits the scene and advances `main` to G2.

| Goal | Workspace | Execution |
| --- | --- | --- |
| Render the edited scene (v0) | Writable fork of G2 | Start a new process that reads the updated file. |
| Continue the original render (planned) | Writable fork of G1 | Restore G1's memory and VM state. Autosaves stay on the fork. |

### Coordinating external snapshots (planned)

If the application also uses an external database, its snapshot must agree
with the runtime and workspace. The proposed Global Timestamp Service would
bind each branch's Generation, runtime snapshot, and optional database
snapshot at a shared logical timestamp. Each participant remains responsible
for capturing and restoring its own state.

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

See [RFC-001 §18](rfcs/001-version-fs.md#18-global-timestamps-across-process-memory-databases-and-version-fs)
for the coordination protocol and [§18.5](rfcs/001-version-fs.md#185-tensorlake-as-the-process-memory-reference)
for the Tensorlake reference model.

## Native Durable Streams

Version FS includes a branch-scoped, ordered log primitive for agent events,
tool I/O, workflow history, and WAL-like records. These logs are not a separate
sidecar: a Generation can bind the log root alongside the block-volume root,
named artifacts, and provenance, so workspace state and its recorded history
can be inspected and restored as one version.

### Stream operations

The SDK's `LogClient` exposes the following lifecycle:

| Operation | API | Semantics |
| --- | --- | --- |
| Create | `create_log` | Creates a named log with a fresh `LogId` and a branch-scoped `StreamId`. |
| Append | `append` | Atomically appends a batch only when `match_seq_num` equals the current tail. |
| Historical read | `read_historical_log` | Reads verified batches from a retained Generation under bounded read protection, without mounting its volume. |
| Live read | `poll_live_log` | Polls verified batches from a `LiveLogCursor` and returns the next cursor. |
| Trim | `trim_log` | Advances the live log's retained start at an exact whole-batch boundary. |
| Delete | `delete_log` | Deletes the named log from the live branch. |

A `StreamId` binds the branch, log identity, and stream epoch. This prevents a
stale writer or cursor from silently following a replaced stream.

Each append supplies the expected tail (`match_seq_num`) and a stable
`append_id`. A successful append returns an `AppendReceipt` with the exact
half-open sequence range `[start_seq, end_seq)` and committed branch revision.
Retrying the same append ID with the same payload, attachments, and expected
position returns the original receipt; reusing it for different content is
rejected. A stale expected tail is rejected rather than silently reordered.

Live reads are cursor-based polling, not a server-push subscription. A cursor
binds the exact stream identity and next sequence. The API reports
`CursorExpired` when trimming has moved the retained start past that cursor,
and `StreamReplaced` when the branch epoch or named log identity changes.
Trim is restricted to whole-batch boundaries and advances the live view; it
does not delete historical segments still reachable by retained Generations,
forks, or protected readers.

### Durability and versioning

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:c3896ade97c17d6bb0a1f5824c135cb24bb6765dd69d9478e900938e54aa6f18 -->

A successful append acknowledges that a contiguous range was durably committed
to the branch's live `logs_root` (`durable_log_range`). A replay receipt confirms
the original append commit. After a rollback, the range may no longer be in
the branch's current live `logs_root`.

That acknowledgement is distinct from publishing a retained Generation. A
checkpoint publishes an immutable Generation descriptor that binds the volume,
native logs, artifacts, and provenance under the declared capture mode.

<!-- /coderabbit-ai-generated:v1 -->

This gives an Agent or Sandbox a single version identifier for both its
checkpointed disk state and the event history recorded with it. A fork can
continue independently while the retained Generation preserves the history
captured at that version.

### Qualification evidence

The [P12 native-log qualification](docs/p12-benchmarks.md#native-logs-and-mark-only-reporting-at-100000-records)
exercises 100,000 distinct 1 KiB records, checkpoint publication, fork,
live-log trim, and verification of the retained history and attachment through
the fork. The report includes Amazon S3 runs with 1,000-record and 100-record
batches, plus a separate single-record append run. These are qualification
runs (one run per batch size), not a general throughput claim.

### Scope

This is a native Version FS SDK capability integrated with its Metadata
Authority, object store, branch lifecycle, and Generation model. It is not
currently an S2-compatible API or a separately operated, managed high-fan-out
Stream service. The live API is polling rather than server push, and the
current contract does not define consumer-group coordination. Workloads that
need those service-level features or S2 wire compatibility still require
additional interfaces and scale qualification.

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
    SERVICE --> AUTH
    SERVICE --> OBJECTS
    subgraph CP["Control plane"]
        AUTH["Metadata Authority: branch revisions, live roots, Generations, writer leases / epochs"]
        AUTH --> KV["Transactional metadata: toy-kv-engine with WAL"]
        AUTH -.-> PG["PostgreSQL adapter (planned)"]
    end
    subgraph DP["Data plane"]
        OBJECTS["Immutable typed objects"]
        OBJECTS --> MAP["Persistent B+ tree map nodes"]
        OBJECTS --> DATA["64 KiB extents"]
        OBJECTS --> VIEWS["Log segments / artifacts / provenance"]
        OBJECTS --> BACKENDS["Amazon S3 / Google Cloud Storage / local directory"]
    end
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

### Copy-on-write and structural sharing

The authority holds the current branch root and retained Generation
descriptors. Immutable map nodes resolve logical block ranges to extent
objects. Forking initially shares the existing roots; a later write creates
changed extents and the affected map paths.

```mermaid
flowchart TD
    G1["G1 volume root"] --> R1["Original map root"]
    G2["G2 volume root"] --> R2["New map root"]
    R1 --> A1["Original map path"]
    R2 --> A2["Copied map path"]
    R1 --> B["Shared unchanged subtree"]
    R2 --> B
    A1 --> E1["Original extent"]
    A2 --> E2["New extent"]
    A1 --> E3["Shared unchanged extent"]
    A2 --> E3
```

This is a logical illustration of structural sharing, not a literal encoding
of every B+ tree node. The old Generation remains independently readable.
Reading G2 does not require replaying G1. A fresh worker resolves the root and
fetches only the required nodes and extents; a full image export is a separate
operation.

## Durability and Recovery

### Durable write path

```mermaid
flowchart TD
    W["Ordinary WRITE"] --> D["Worker-local dirty overlay"]
    D --> F["FLUSH / FUA barrier"]
    F --> U["Persist changed extents and immutable map objects"]
    U --> M["Authority: validate writer grant / epoch and commit live root"]
    M --> ACK["Acknowledge durable live volume"]
```

The diagram shows the successful logical barrier path, not every retry or
journal transition. No object-store I/O runs inside the metadata commit
transaction. Writer grants, epochs, branch revisions and operation IDs
protect publication and recovery across ownership changes and uncertain
outcomes. If a barrier is pending, the worker reconciles the recorded
operation before admitting new writes; recovery must respect the
[operator runbooks](docs/runbooks.md#2-failed-io-barriers-and-freeze-recovery).

### Acknowledgement levels

<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:021db18de0fd0a30bca572b1db64a6b4f3f978a9516146d7a30472b7d0919521 -->

| Operation | Acknowledgement | Meaning |
| --- | --- | --- |
| Normal block WRITE | `local_volatile_only` | Accepted locally; dirty data may be lost on worker failure. |
| FLUSH / FUA | `durable_live_volume` | Durable branch live VolumeRoot; does not publish a Generation. |
| Native log append | `durable_log_range` | Confirms the original append commit of a durable contiguous sequence range. |
| Checkpoint | `published_generation` | Immutable retained descriptor binding volume, logs, artifacts and provenance under the declared capture mode. |

<!-- /coderabbit-ai-generated:v1 -->

Durability across worker replacement assumes both durable backends survive.
A fresh worker can attach the latest live root, or fork a retained Generation
for an independent writable restore. These are distinct recovery operations.
A block-cut checkpoint does not include filesystem page-cache data that has
not reached the device; filesystem-consistent capture uses the SDK coordinator
with a filesystem freeze or clean-unmount boundary. Neither implies
application-consistent memory or process restoration.

See [CLI/service acknowledgement and capture contracts](docs/cli-and-service.md)
and the [storage format](docs/storage-format-v2.md).

## Qualification Results

The [P12 qualification report](docs/p12-benchmarks.md) documents actual
Linux/ublk/ext4, directory-store, and Amazon S3 test campaigns. Selected
results illustrate the scope of the implemented storage lifecycle:

| Scenario | Recorded result |
| --- | --- |
| [Sparse capacity on S3](docs/p12-benchmarks.md#sparse-capacity-on-amazon-s3) | 1, 100 and 1,000 GiB virtual volumes; fresh fork readback verified. A 2,048-extent fixture also passed at each capacity. |
| [Million-file ext4 on S3](docs/p12-benchmarks.md#amazon-s3-backend) | 1,000,000 files created; all 999,999 surviving files verified on a fresh read-only mount after the workload's unlink. |
| [Large content on S3](docs/p12-benchmarks.md#large-content-on-amazon-s3) | 100 GiB written and synced; full byte readback covered by two segments after a benchmark-service restart. |
| [Native logs on S3](docs/p12-benchmarks.md#native-logs-and-reporting-on-amazon-s3) | 100,000 records; retained checkpoint fork verified after live trim, including separate batch-size and single-record runs. |
| [Generation history and branch fan-out](docs/p12-benchmarks.md#generation-history-and-branch-fan-out) | 1,000 checkpoints, 111 forks with independent writes, promotion and reset verified using the directory backend. |

### Sparse volume and fork cost

In the local sparse-capacity experiment, each size used the same small
workload, a fresh directory-backed object store and a toy-kv WAL authority.

| Virtual capacity | Populated reopen (object GETs) | Create 25 forks (object GETs) |
| ---: | ---: | ---: |
| 1 GiB | 2 | 0 |
| 100 GiB | 2 | 0 |
| 1,000 GiB | 2 | 0 |

These are single observations on sparse fixtures, not an asymptotic
performance proof. The S3 populated fixtures independently verified fresh
fork attachment with four map-adapter GETs at each capacity. They do not
measure full filesystem mount or complete data readback latency.

Some historical campaigns lack the exact post-patch source revision; the
100 GiB resumed readback used an operator-modified harness, and the
million-file S3 rerun was performed at a recorded commit. See the
[revision provenance](docs/p12-benchmarks.md#revision-provenance) and
per-workload configurations for timings and caveats. These are functional
and scale qualification results, not comparative performance leadership.

## Correctness & Verification

| Mechanism / campaign | Scope |
| --- | --- |
| Authority contract and transaction tests | Conditional publication, ownership/fencing, operation replay |
| Typed graph verification and retention protections | Validate reachable objects, strong evidence references, protection deadlines |
| Worker-loss / SIGKILL campaigns | Acknowledged FLUSH/FUA recovery with a fresh worker |
| S3 transport-outage campaigns | Error propagation, pending-barrier reconciliation and retry |
| ext4 checkpoint and freeze-crash campaigns | Declared filesystem boundaries, writable forks and recovery |
| [ReFlex / Verus investigation](https://github.com/ben1009/version-fs/issues/81) | Planned refinement proof for fencing and Generation publication; not yet verified |

The proof investigation complements the existing tests; it does not
establish full-system verification or replace real-backend qualification.

## Trade-offs and limitations

Version FS prioritizes structural sharing, durable publication, and independently
readable versions over minimum synchronous-write latency. The current 64 KiB
extent format can amplify small random writes, and durable barriers include
object-store I/O and a metadata commit. Cold reads incur remote fetch latency.
Physical garbage collection is deferred beyond v0. A cheap fork is not a
guarantee of a warm-cache mount or faster I/O than a local disk.

## Current Status & Roadmap

The [MVP implementation plan](docs/mvp-implementation-plan.md) records
P0–P12 as complete, including the documented privileged Linux and real-S3
qualification scenarios.

| Area | Status |
| --- | --- |
| Immutable object store, persistent map, transactional authority | Implemented |
| Linux ublk, local dirty overlay, live-root FLUSH/FUA | Implemented; reference ext4 qualification recorded |
| Checkpoint, fork, promotion, native logs/artifacts, provenance | Implemented within declared capture boundaries |
| Retention protections and mark-only reports | Implemented; physical deletion deferred |
| PostgreSQL Metadata Authority adapter | Planned |
| Native file-tree capture, filename diff, resize/discard | Deferred beyond v0 |
| Process memory, external database snapshots, Global Timestamp Service | Planned/deferred; not part of the current capture guarantee |
| Formal verification | Investigation tracked in issue #81 |

Physical object reclamation is deferred; unreferenced objects and some
metadata records accumulate in v0. See the
[retention and operator limits](docs/runbooks.md).

## Design

- [RFC-001: Version FS Architecture](rfcs/001-version-fs.md)
- [RFC-002: Version FS MVP](rfcs/002-version-fs-mvp.md)
- [MVP Implementation Plan](docs/mvp-implementation-plan.md)
- [Storage format v2](docs/storage-format-v2.md)
- [P12 benchmark and qualification report](docs/p12-benchmarks.md)

RFC-001 defines the architecture and core semantics; RFC-002 defines the
MVP mechanisms and release criteria. Both are design drafts; use the
implementation plan and qualification evidence for actual delivery status.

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

## License

Version FS is source-available under the [PolyForm Noncommercial License 1.0.0](LICENSE).
You may use, modify, and redistribute it for purposes permitted by the license.
For commercial use outside those permissions, obtain a separate written license
from the copyright holder. Contact [Liu He](mailto:liuhe1009@gmail.com).

Earlier versions released under [Apache 2.0](LICENSES/Apache-2.0.txt), including
[commit 2e8adf92](https://github.com/ben1009/version-fs/tree/2e8adf924629ba821b65c178f6b33561f74c7452),
remain available under those terms. This change does not revoke existing
Apache 2.0 grants or change the licenses of third-party dependencies.
