# Version FS Operator Runbooks (v0 MVP)

See [docs/cli-and-service.md](cli-and-service.md) for CLI/service flags and
[docs/s3-conformance.md](s3-conformance.md) for S3 bucket configuration.

## 1. Device Privilege and Lifecycle (`ublk` / `ext4`)

- **Privileges**: `versionfs volume serve` requires Linux `ublk` (`/dev/ublk-control`,
  typically `CAP_SYS_ADMIN` / root or udev-delegated permissions). `mkfs.ext4`,
  `mount`, `fsfreeze`, and `umount` require filesystem mount privileges.
- **Explicit format**: New zero-filled workspaces have no filesystem. Always run
  `mkfs.ext4` explicitly (or pass explicit confirmation to helper commands); never
  auto-format an existing branch.
- **Server death**: On `versionfsd` or worker exit, the `ublk` device tears down;
  dirty uncommitted volatile writes are lost, while acknowledged `FLUSH`/`FUA`
  barriers and published Generations remain durable.

## 2. Failed I/O, Barriers, and Freeze Recovery

- **Pending barrier (`PendingBarrier` / unknown commit)**: Retry `flush` or
  reattach with a fresh worker; `DurableVolume` reconciles the recorded
  `operation_id` against `MetadataAuthority::get_operation` before admitting new
  writes. Never delete the barrier journal while a dirty barrier is pending.
- **Stuck freeze / coordinator crash**: Run `CheckpointCoordinator::recover_pending_capture_detached`
  (or `versionfs op status` / `versionfs op abort` if unstarted). If
  `publish_capture` already committed, detached recovery thaws the filesystem
  and reopens producer admission without duplicating publication.
- **Never hot-rebase**: If a branch head moved, was deleted, or ownership was
  handed over (`Fenced`), tear down the old mounted device and attach a fresh
  worker; never swap the backing `VolumeRoot` beneath a mounted filesystem.

## 3. Retained Generation vs Live-Root Restore

- **Live-root restore (latest acknowledged `FLUSH`/`FUA`)**: Reattach a fresh
  worker (`versionfs volume attach`) to the branch's current `VolumeRoot`.
- **Retained Generation restore**: Fork a new branch (`versionfs branch fork`)
  from a retained `GenerationId` and attach a fresh writable device to the fork.
  An immutable Generation never absorbs journal-replay writes.

## 4. Persistent Metadata (`ToyKvMetadataAuthority`)

- Keep the `ToyKvMetadataAuthority` data/WAL directory on durable local storage
  separate from worker dirty/cache directories.
- On authority restart, `start_authority_owner` advances `OwnerIncarnation`,
  reconciles any persisted pending operation markers before admitting new writes,
  and fences stale grants from prior incarnations.

## 5. Offline Recovery from Old Backups

- Ensure both the preserved `ToyKvMetadataAuthority` WAL directory and the S3 /
  `DirectoryObjectStore` bucket/prefix are restored together.
- Verify any offline Generation descriptor graph with `verify_generation` before
  attaching; `WorkspaceObjectCache` enforces `ObjectStoreScopeId` namespace
  matching so a cache from another store/workspace cannot satisfy reads.

## 6. S3 No-Delete IAM and No-Expiration Lifecycle

- Configure the service IAM role **without** `s3:DeleteObject` /
  `s3:DeleteObjectVersion` and **without** bucket/prefix lifecycle expiration
  rules. v0 never deletes objects physically; removing objects out-of-band
  causes explicit integrity errors (`MissingObject` / `CorruptObject`), never
  silent zero-fill.

## 7. Mark-Only Report Limits and Cumulative Growth

- `versionfs report collect` uses `GcReportBudget` (clamped to server limits,
  including `SERVER_MAX_SPILL_BYTES = 64 MiB`) and runs off a single read-only
  metadata snapshot without holding the commit gate during object I/O.
- `GcReportSummary` is retained after `detail_expires_at` (`ReportExpired` on
  candidate page reads).
- **Cumulative growth**: Operation fingerprints/results, retired protection
  tombstones, and unreferenced S3 objects accumulate over the workspace lifetime
  in v0 (physical reclamation is deferred post-v0).

## 8. Reproducible Two-Worker Transcript

The end-to-end two-worker CLI workflow (verified against `versionfsd` +
`ToyKvMetadataAuthority` + `DirectoryObjectStore` in
`versionfs-cli/tests/cli_lifecycle.rs`) follows this sequence:

```bash
# Start authority + object service
versionfsd --meta-dir /var/lib/versionfs/meta --object-dir /var/lib/versionfs/objects --listen 127.0.0.1:7700

# Worker A: create workspace, acquire writer, attach, checkpoint with provenance, inspect, collect report
versionfs --endpoint 127.0.0.1:7700 workspace create --branch-name main --capacity-bytes 67108864
versionfs --endpoint 127.0.0.1:7700 writer acquire --branch-id <MAIN_BRANCH_ID>
versionfs --endpoint 127.0.0.1:7700 volume attach --branch-id <MAIN_BRANCH_ID> --writer-epoch <EPOCH> --grant-id <GRANT_ID>
versionfs --endpoint 127.0.0.1:7700 checkpoint --branch-id <MAIN_BRANCH_ID> --mode block_cut --reason "handoff"
versionfs --endpoint 127.0.0.1:7700 generation provenance --generation-id <GEN_ID>
versionfs --endpoint 127.0.0.1:7700 report collect

# Worker B (clean cache): fork from published Generation and attach
versionfs --endpoint 127.0.0.1:7700 branch fork --branch-name worker-b --base-generation <GEN_ID>
versionfs --endpoint 127.0.0.1:7700 writer acquire --branch-id <FORK_BRANCH_ID>
versionfs --endpoint 127.0.0.1:7700 volume attach --branch-id <FORK_BRANCH_ID> --writer-epoch <EPOCH_B> --grant-id <GRANT_B>
```
