# Version FS Operator Runbooks (v0 MVP)

See [docs/cli-and-service.md](cli-and-service.md) for CLI/service flags and
[docs/s3-conformance.md](s3-conformance.md) for S3 bucket configuration.

## 1. Device Privilege and Lifecycle (`ublk` / `ext4`)

- **Privileges**. Build with the `ublk-adapter` feature and pass `--ublk` to
  `versionfs-cli volume serve` for a kernel device. Load `ublk_drv` and run the worker
  with `CAP_SYS_ADMIN` or root. `mkfs.ext4`,
  `mount`, `fsfreeze`, and `umount` require filesystem mount privileges.
- **Explicit format**: New zero-filled workspaces have no filesystem. Always run
  `mkfs.ext4` explicitly (or pass explicit confirmation to helper commands); never
  auto-format an existing branch.
- **Clean detach**. Unmount the filesystem with `versionfs-cli fs unmount` before
  running `versionfs-cli volume detach` against the worker control socket. Detach
  flushes the live volume, releases the writer attachment, and stops the device.
- **Worker death**. The ublk device tears down. Dirty uncommitted writes are lost.
  Acknowledged `FLUSH`/`FUA` barriers and published Generations remain durable.

## 2. Failed I/O, Barriers, and Freeze Recovery

- **Pending barrier (`PendingBarrier` / unknown commit)**: Retry `flush` or
  reattach with a fresh worker; `DurableVolume` reconciles the recorded
  `operation_id` against `MetadataAuthority::get_operation` before admitting new
  writes. Never delete the barrier journal while a dirty barrier is pending.
- **Stuck freeze / coordinator crash**: Run `CheckpointCoordinator::recover_pending_capture_detached`
  (or `versionfs-cli op status` / `versionfs-cli op abort` if unstarted). If
  `publish_capture` already committed, detached recovery thaws the filesystem
  and reopens producer admission without duplicating publication.
- **Never hot-rebase**: If a branch head moved, was deleted, or ownership was
  handed over (`Fenced`), tear down the old mounted device and attach a fresh
  worker; never swap the backing `VolumeRoot` beneath a mounted filesystem.

## 3. Retained Generation vs Live-Root Restore

- **Live-root restore (latest acknowledged `FLUSH`/`FUA`)**: Reattach a fresh
  worker (`versionfs-cli volume attach`) to the branch's current `VolumeRoot`.
- **Retained Generation restore**: Fork a new branch (`versionfs-cli branch create --name ... --base-generation ...`)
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

- `versionfs-cli report collect` uses `GcReportBudget` (clamped to server limits,
  including `SERVER_MAX_SPILL_BYTES = 64 MiB`) and runs off a single read-only
  metadata snapshot without holding the commit gate during object I/O.
- `GcReportSummary` is retained after `detail_expires_at` (`ReportExpired` on
  candidate page reads).
- **Cumulative growth**: Operation fingerprints/results, retired protection
  tombstones, and unreferenced S3 objects accumulate over the workspace lifetime
  in v0 (physical reclamation is deferred post-v0).

## 8. Reproducible Two-Worker Transcript

An executable end-to-end script matching `versionfs-cli/tests/cli_lifecycle.rs` is
provided at [scripts/two-worker-demo.sh](../scripts/two-worker-demo.sh):

```bash
./scripts/two-worker-demo.sh
```

The script performs the following exact CLI sequence against `versionfsd`
(`ToyKvMetadataAuthority` + `DirectoryObjectStore`):

```bash
versionfsd --metadata-dir "$META_DIR" --object-dir "$OBJ_DIR" --listen tcp://127.0.0.1:0 --auth-token "$AUTH_TOKEN"

# Worker A: create workspace, start volume server, write/flush, checkpoint, inspect provenance, collect report
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  workspace create --capacity-bytes 131072
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  volume serve --branch-id "$MAIN_BRANCH_ID" --cache-dir "$CACHE_A" --journal-dir "$JOURNAL_A" --capture-dir "$CAPTURE_A" --control-socket "$SOCK_A"
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  volume write --control-socket "$SOCK_A" --offset 0 --data-hex "$DATA_HEX"
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  volume flush --control-socket "$SOCK_A"
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  checkpoint create --control-socket "$SOCK_A" --mode block_cut --actor agent-a --reason "two-worker-demo"
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  generation inspect-provenance --generation-id "$G1_ID"
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  report collect
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  volume detach --control-socket "$SOCK_A" --branch-id "$MAIN_BRANCH_ID"

# Worker B (clean cache): fork from G1, acquire writer, attach, serve, and verify bytes
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  branch create --name worker-b --base-generation "$G1_ID"
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  writer acquire --branch-id "$FORK_BRANCH_ID" --expected-revision "$FORK_REV" --expected-writer-epoch "$FORK_EPOCH"
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  volume attach --branch-id "$FORK_BRANCH_ID" --expected-revision "$FORK_REV"
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  volume serve --branch-id "$FORK_BRANCH_ID" --cache-dir "$CACHE_B" --journal-dir "$JOURNAL_B" --capture-dir "$CAPTURE_B" --control-socket "$SOCK_B"
versionfs-cli --endpoint "$ENDPOINT" --workspace-id "$WS_ID" --principal-id "$PRINCIPAL_ID" --auth-token "$AUTH_TOKEN" \
  volume read --control-socket "$SOCK_B" --offset 0 --length 4096
```
