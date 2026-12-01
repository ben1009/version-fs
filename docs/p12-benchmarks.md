# P12 Local Benchmark Baseline

This document records the measured local baseline produced by
`cargo run --release -p versionfs-service --example p12_bench` against
`ToyKvMetadataAuthority` WAL persistence and `DirectoryObjectStore` on the
development host.

> **Scope note:** These numbers establish a reproducible local baseline for
> `DurableVolume`, `CheckpointCoordinator`, `WorkspaceObjectCache`,
> `ToyKvMetadataAuthority`, and `run_mark_only_report`. Real S3 latency/throughput,
> privileged Linux `ublk`/`ext4`/`fsfreeze` journal amplification, 100 GiB /
> 1,000 GiB capacity tests, and 1,000,000-file filesystem workloads remain
> pending in a privileged Linux + real-S3 environment.

## Environment

| Field | Value |
| --- | --- |
| Git base revision | `344faa0` |
| Kernel / Arch | `Linux 6.18.9-arch1-2 x86_64` |
| CPU | `13th Gen Intel(R) Core(TM) i9-13900T` |
| Metadata backend | `ToyKvMetadataAuthority` (`kv-engine` rev `8b1355849bbc42dc0dea7d7bf8ca60097d42dbfe`, WAL enabled) |
| Object backend | `DirectoryObjectStore` (local filesystem) |
| Volume geometry | 64 MiB virtual capacity, 64 KiB extents, 4 KiB sectors |

## Measured Local Baseline (`p12_bench`)

```json
{
  "virtual_capacity_bytes": 67108864,
  "application_write_bytes": 1572864,
  "random_4k_volatile_128_us": 2141,
  "flush_after_random_us": 17129,
  "flush_object_puts": 26,
  "flush_object_put_attempt_bytes": 1575198,
  "flush_newly_stored_bytes": 1575198,
  "flush_reused_object_count": 0,
  "seq_64k_x16_non_dedup_with_fua_us": 5926,
  "seq_object_put_attempt_bytes": 1051710,
  "seq_newly_stored_bytes": 1051710,
  "checkpoint_block_cut_us": 2832,
  "checkpoint_simulated_freeze_us": 2691,
  "checkpoint_simulated_unmount_us": 2697,
  "fork_25_branches_us": 2552,
  "cold_descriptor_get_us": 21,
  "cold_backend_gets": 1,
  "warm_descriptor_get_us": 4,
  "warm_backend_gets": 0,
  "gc_report_us": 2982,
  "gc_report_observed_objects": 54,
  "gc_report_marked_objects": 52
}
```

## Remaining Real-Environment Matrix (RFC-002 Section 14.3)

| Scenario | Status |
| --- | --- |
| 1 / 100 / 1000 GiB virtual capacity on real S3 + `ublk` | Pending real S3 + `/dev/ublk-control` host |
| 1,000 / 100,000 / 1,000,000 files on `ext4` over `ublk` | Pending privileged Linux `ublk`/`ext4` host |
| 1 GiB and 100 GiB large-content workloads | Pending real S3 + `/dev/ublk-control` host |
| Real `fsfreeze` / `umount` and 100,000-record log/report scale on S3 | Pending privileged Linux + real-S3 host |
