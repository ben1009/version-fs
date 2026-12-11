# P12 Local Benchmark Baseline

This document records the measured local baseline produced by
`cargo run --release -p versionfs-service --example p12_bench` against
`ToyKvMetadataAuthority` WAL persistence and `DirectoryObjectStore` on the
development host.

The report also records privileged Linux and real Amazon S3 qualification
runs, including filesystem scale, large-content readback, and fault recovery.

### Revision provenance

Historical entries that name `f6a976e` with qualification changes were run
from working-tree snapshots. The benchmark record identifies the base
commit. The exact post-patch tree is unavailable for those entries.
The million-file S3 rerun used commit `48e0d9c0c8f2c1e149820865306731e015cb60e3`.
The CLI ublk and ext4 freeze-crash runs used the Rust sources from
commit `d3ae25c3bad766809909fecadeb7d2c341eae034`.
The resumed 100 GiB readback used an operator-modified test harness. The
SHA-256 of that test source is
`18cf4f0adc8f353181019b9884d371742eb0309cd1ac734ec6fc67b049942bfb`.

For command examples, set `test_binary` to the executable path printed
after building the named target. Use an absolute path when invoking it
through `sudo` or in a private mount namespace.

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

## Local Sparse Capacity Comparison

Run one optimized sample per size with a fresh directory store and authority
for each run. The benchmark opens an empty volume, applies the same small write
workload at each size, and writes the final 4 KiB sector using FUA. It drops the
volume, reopens under the same grant and attachment with no workspace read cache,
and verifies the final sector before publishing the checkpoint used for the
25 forks.

```sh
for capacity in 1 100 1000; do
  cargo run --locked --release -p versionfs-service --example p12_bench -- "$capacity"
done
```

Measured on Linux 6.18.9-arch1-2 x86_64 at base revision `f6a976e` with the
capacity benchmark changes, toy-kv WAL enabled, and 64 KiB extents.

| Capacity (GiB) | Empty open (µs / GETs) | Populated reopen (µs / GETs) | 25 forks (µs / GETs) | Final sector |
| ---: | ---: | ---: | ---: | --- |
| 1 | 146 / 2 | 34 / 2 | 1,341 / 0 | Matched |
| 100 | 49 / 2 | 20 / 2 | 1,335 / 0 | Matched |
| 1,000 | 22 / 2 | 20 / 2 | 1,342 / 0 | Matched |

Each row is a single observation. Object reads were constant across these sparse
fixtures. The privileged ublk matrix below adds a larger populated map. The [Amazon S3 capacity comparison](#sparse-capacity-on-amazon-s3) also passed.

## GCP Persistent Disk Rerun

The same command ran on a Compute Engine `e2-standard-8` in `us-central1-a`
with an AMD EPYC 7B12, Ubuntu 24.04, Linux 7.0.0-1018-gcp x86_64, and a
60 GB balanced Persistent Disk. Both the working directory and `/tmp` were on
the disk's ext4 filesystem. The benchmark used `DirectoryObjectStore`, toy-kv
WAL, and the same workspace snapshot based on `f6a976e`.

| Capacity (GiB) | Empty open (µs / GETs) | Populated reopen (µs / GETs) | 25 forks (µs / GETs) | Final sector |
| ---: | ---: | ---: | ---: | --- |
| 1 | 4,509 / 2 | 113 / 2 | 56,219 / 0 | Matched |
| 100 | 4,349 / 2 | 223 / 2 | 61,630 / 0 | Matched |
| 1,000 | 4,413 / 2 | 165 / 2 | 52,563 / 0 | Matched |

These are single observations using the SDK block path and the directory
backend on Persistent Disk. See the separate [ublk capacity matrix](#privileged-ublk-capacity-matrix)
and [Amazon S3 results](#sparse-capacity-on-amazon-s3).

The all-feature workspace run with nextest 0.9.145 passed 273 tests with three
skipped. The separate doc-test command completed with zero doctests.

On the same VM, `scripts/ublk-ext4-smoke.sh` passed using the RAM-backed ublk
prototype and e2fsprogs 1.47.0. It exercised mount/remount, reads and writes,
freeze/thaw, unsupported discard, orderly teardown, and abrupt server death.
See the subsequent privileged FLUSH/FUA and worker-loss results below.

## Privileged ublk FLUSH and FUA Qualification

Build the authority test on a disposable Linux host with `ublk_drv` loaded
and no other ublk devices. Run the executable printed by Cargo as root. The
test uses the production ublk adapter with `DurableVolume`, toy-kv WAL, and
an in-memory object-store fixture that outlives the worker.

```sh
cargo test --locked -p versionfs-service --features ublk-qualification \
  --test barrier_authority --no-run
test_binary=/absolute/path/to/executable-printed-by-cargo
sudo timeout --kill-after=10s 90s "$test_binary" --exact --ignored --nocapture \
  ublk_flush_and_fua_recover_acknowledged_bytes_with_a_fresh_journal
```

The test first sends an aligned direct write followed by `fdatasync` and
checks that the authoritative live root changes while the Generation head
stays fixed. It then writes a distinct sector without syncing and follows it
with an aligned direct synchronous write using `O_DSYNC`. The test records the
FUA flag observed by the production adapter and requires successful dispatch
of the tagged sector. A final unsynced write leaves the live revision fixed.
After stopping the adapter and removing the old journal, a fresh worker
recovers the flushed sector, the earlier write, and the tagged payload. The
final unsynced sector reads as zero. The process-loss campaign below verifies a separate recovery boundary.
The combined preflush/FUA and Amazon S3 campaigns below cover those additional boundaries.

The privileged test passed in 0.16 seconds on a Compute Engine e2-standard-8 with
Ubuntu 24.04, Linux 7.0.0-1018-gcp, and libublk 0.4.8. The six ordinary
barrier-authority tests also passed on the same VM.

## Privileged ublk Worker Loss

Run this campaign on a disposable Linux host with `ublk_drv` loaded
and no other ublk devices. Build the test, then run the executable printed
by Cargo as root.

```sh
cargo test --locked -p versionfs-service --features ublk-qualification \
  --test fault_campaigns --no-run
test_binary=/absolute/path/to/executable-printed-by-cargo
sudo timeout --kill-after=10s 100s "$test_binary" --exact --ignored --nocapture \
  kernel_worker_loss::ublk_sigkill_recovers_flushed_and_fua_sectors
```

A child process serves the production ublk adapter and durable worker. The
parent writes through the kernel device, confirms native FUA dispatch, then
sends SIGKILL after a final unsynced write. It waits for kernel device teardown
and deletes the child journal. The replacement reopens toy-kv from its WAL,
opens a fresh directory object-store adapter, and attaches under a new writer
grant with a fresh journal. It verifies the original Generation head, the two
acknowledged live-root revisions, and the recovered sectors. This campaign
uses a directory object store on Persistent Disk. It passed in 0.27 seconds
on Linux 7.0.0-1018-gcp. All seven ordinary fault campaigns also passed on
the same Compute Engine VM.

## Privileged ublk Worker Loss on Amazon S3

Build `fault_campaigns` as above and run
`kernel_worker_loss::ublk_sigkill_recovers_flushed_and_fua_sectors_from_s3`
instead. Set `VERSIONFS_S3_CONFORMANCE_BUCKET`,
`VERSIONFS_S3_CONFORMANCE_PREFIX`, and `AWS_REGION` in the privileged
test process. Supply short-lived AWS credentials scoped to GET and PUT under
the selected prefix. Use a dedicated `versionfs-test-*` bucket, a
`versionfs-conformance/` prefix, and the default Amazon S3 HTTPS endpoint.

The campaign passed in 13.73 seconds on Compute Engine in `us-central1-a`
with Linux 7.0.0-1018-gcp and Amazon S3 in `ap-southeast-2`. The
replacement opened a fresh production S3 bridge after the worker died and
verified all three acknowledged sectors, the zeroed unflushed sector, the
original Generation head, and exactly two durable live-root advances.
Toy-kv WAL stayed on the VM's Persistent Disk.

The campaign left 13 test objects totaling 131,860 encoded bytes.
The seven ordinary fault campaigns and the privileged directory-store variant
also passed.
The transport-outage campaign below covers a separate failure boundary.
The combined preflush/FUA case is recorded below.

## Amazon S3 Transport Outage

Build the fault-campaign test executable and run it through the loopback test
tunnel. Set `VERSIONFS_S3_CONFORMANCE_BUCKET`,
`VERSIONFS_S3_CONFORMANCE_PREFIX`, and `AWS_REGION`, then provide short-lived
AWS session credentials with GET and PUT scoped to that prefix. Export
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN`, and
unset `AWS_WEB_IDENTITY_TOKEN_FILE`. The transport gate forwards S3 traffic.

```sh
cargo test --locked -p versionfs-service --test fault_campaigns --no-run
test_binary=/absolute/path/to/executable-printed-by-cargo
python3 scripts/s3-transport-gate.py "$test_binary"
```

The tunnel forwards encrypted bytes to the configured Amazon S3 endpoint. The
test cuts the tunnel before the prepared barrier's first upload and checks
that FLUSH returns an object-store error, the live revision and root stay
fixed, the preparation remains recoverable, and later writes remain blocked.
After transport resumes, it checks that the original operation commits once
and a worker with a fresh journal reads the acknowledged data from S3. The
fault is scoped to the client transport. The test uses the SDK FLUSH path
with toy-kv WAL and does not interrupt Amazon S3 itself.

The campaign passed from Compute Engine in `us-central1-a` against Amazon S3
in `ap-southeast-2`. FLUSH returned its transport error in 2.563 seconds,
and the full test took 12.18 seconds. All seven ordinary fault campaigns
passed on the same VM. The campaign left ten objects totaling 66,156 encoded
bytes.

## Kernel ublk FLUSH During an Amazon S3 Transport Outage

Use the same bucket, prefix, and credential setup as the SDK outage test.
Build with `ublk-qualification` and run the tunnel with `--kernel` on an
exclusive, privileged Linux host with the ublk driver loaded.

```sh
cargo test --locked -p versionfs-service --features ublk-qualification \
  --test fault_campaigns --no-run
test_binary=/absolute/path/to/executable-printed-by-cargo
sudo --preserve-env=AWS_REGION,AWS_ACCESS_KEY_ID,AWS_SECRET_ACCESS_KEY,AWS_SESSION_TOKEN,VERSIONFS_S3_CONFORMANCE_BUCKET,VERSIONFS_S3_CONFORMANCE_PREFIX \
  python3 scripts/s3-transport-gate.py --kernel "$test_binary"
```

The kernel case writes a sector through the ublk device and calls
`fdatasync` while the tunnel cuts S3 transport. It requires the caller to
observe an I/O error both on `fdatasync` and on a later direct write.
After restoring transport, a second `fdatasync` must commit the original
prepared barrier. The test verifies one live-root advance and reads the
acknowledged data through a fresh SDK worker.

The kernel campaign passed on Compute Engine in `us-central1-a` with Linux
7.0.0-1018-gcp and Amazon S3 in `ap-southeast-2`. The failed `fdatasync`
returned in 16.740 seconds. The full test took 31.48 seconds. The SDK
regression and all seven ordinary fault campaigns passed on the same VM.
The two outage cases left 20 objects totaling 132,312 encoded bytes.

## Durable ext4 on ublk

Build the privileged fault-campaign test and run the executable printed by
Cargo in a private mount namespace on a disposable Linux host with
`ublk_drv` loaded, no other ublk devices, and the ext4 tools installed.

```sh
cargo test --locked -p versionfs-service --features ublk-qualification \
  --test fault_campaigns --no-run
test_binary=/absolute/path/to/executable-printed-by-cargo
sudo timeout --kill-after=10s 150s unshare --mount --propagation private \
  "$test_binary" --exact --ignored --nocapture \
  kernel_worker_loss::ublk_ext4_fsync_and_freeze_survive_fresh_worker_mount
```

The test formats a fresh 64 MiB ublk device as ext4. It checks that file
`fsync` advances the durable live revision and that `fsfreeze` persists a
second file while the device is still serving I/O. The current harness reads
each immutable root through a fresh store before thaw or unmount, replays its
committed ext4 journal on a temporary image with `e2fsck`, and checks the
corresponding payload with `debugfs`. After thaw and clean
unmount it discards the worker journal, attaches a fresh worker and ublk
device, and mounts with `ro,noload` to verify both files without ext4
journal replay. The Generation head stays fixed. The test uses toy-kv WAL
and the directory object store on Persistent Disk.

The privileged test passed in 1.65 seconds on Compute Engine with Ubuntu
24.04 and Linux 7.0.0-1021-gcp. All seven ordinary fault campaigns passed on
the same VM. The strengthened per-cut byte checks passed in 2.36 seconds
on Compute Engine. The tested fault-campaign source SHA-256 was
`0cc10636d0077db680279fbcba7683626c14c787d1061bc95c1449186610a978`.
Filesystem checkpoint publication and crash recovery during freeze are
separate qualification cases.

## Frozen ext4 Checkpoint and Writable Fork

Build the same privileged `fault_campaigns` executable and run this case on
the disposable host in a private mount namespace.

```sh
sudo timeout --kill-after=10s 150s unshare --mount --propagation private \
  "$test_binary" --exact --ignored --nocapture \
  kernel_worker_loss::ublk_ext4_frozen_checkpoint_survives_writable_fork
```

A test-only request queue lets the production capture coordinator own the
durable worker while the production ublk adapter sends it requests. During
real `fsfreeze`, the worker continues servicing ext4 writes and barriers.
The coordinator publishes an attached Generation with the
`filesystem_frozen` descriptor mode. The test discards the original barrier
and capture journals, mounts a writable fork from the retained Generation,
verifies the captured file, and persists a fork-only file. The original
branch's live root and the retained descriptor stay fixed. The backend is
toy-kv WAL and the directory object store.

The first GCP run stalled during thaw because ext4 also issued block I/O
while unfreezing. The coordinator now supplies the live device to the
boundary's thaw hook for attached captures and recovery. A rerun on Linux
7.0.0-1021-gcp passed in 1.85 seconds. All 38 capture coordinator unit tests
and seven ordinary fault campaigns passed on the same VM. The request queue
belongs to the qualification harness. See [the SIGKILL campaign](#ext4-freeze-crash-and-cli-ublk-qualification)
for process loss at the same filesystem boundary.

## Clean-unmount ext4 Checkpoint and Writable Fork

Build the same privileged `fault_campaigns` executable and run this case in
a private mount namespace on the disposable host.

```sh
sudo timeout --kill-after=10s 120s unshare --mount --propagation private \
  "$test_binary" --exact --ignored --nocapture \
  kernel_worker_loss::ublk_ext4_clean_unmount_checkpoint_survives_writable_fork
```

The coordinator drains ext4 through the live ublk queue during `umount`,
publishes a Generation with the `filesystem_clean_unmount` mode, and leaves
the source unmounted. Before mounting the writable fork, the test inspects
the ext4 superblock and requires a clean filesystem with no journal replay
required. The fork recovers the captured file and persists a fork-only write
while the source root and retained descriptor stay fixed.

On Compute Engine with Ubuntu 24.04 and Linux 7.0.0-1021-gcp, the
clean-unmount case passed in 1.72 seconds and the frozen-checkpoint regression
passed in 2.28 seconds. All seven ordinary fault campaigns passed on the
same VM. These runs used toy-kv WAL and the directory object store.

### Filesystem Checkpoints on Amazon S3

Run the release `fault_campaigns` binary with `ublk-qualification` as root
in a private mount namespace using
`--exact --ignored --nocapture kernel_worker_loss::ublk_ext4_filesystem_checkpoints_on_s3`.
Set the region, dedicated bucket, and a fresh prefix as described in
[S3 conformance](s3-conformance.md). The test runs the unsynced 128 KiB
ext4 fixture on a 64 MiB ublk device. It checks that each capture drains
ext4 writes, publishes the requested mode, and restores the captured file
through a fresh writable fork. The fork-only write advances its own root
while the source root stays fixed. The clean-unmount case verifies the
fork superblock is clean before mount.

Both cases passed on a GCP e2-standard-8 in `australia-southeast1-a`
with Ubuntu 24.04, Linux 7.0.0-1021-gcp, libublk 0.4.8, toy-kv WAL on a
60 GB balanced Persistent Disk, and Amazon S3 in `ap-southeast-2`.
The release workspace used `f6a976e` with the qualification changes.
The scoped session allowed GET and PUT within the test prefix.

| Mode | Capture (s) | Filesystem boundary (s) | Thaw (s) | Capture-time barriers | Writable-fork qualification (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `filesystem_frozen` | 3.432 | 2.618 | 0.319 | 7 | 9.583 |
| `filesystem_clean_unmount` | 3.008 | 2.558 | — | 6 | 8.354 |

Each row is one observation. During clean-unmount test teardown, the
qualification request queue logged two closed-queue errors after capture.
The fresh fork still verified the clean superblock and captured data.
The directory-backed three-mode regression and all seven ordinary fault
campaigns passed on the same VM.

## Matched ext4 Checkpoint Modes

Run the release `fault_campaigns` binary with `ublk-qualification` as root
in a private mount namespace using
`--exact --ignored --nocapture kernel_worker_loss::ublk_ext4_checkpoint_mode_comparison`.
Each case formats a fresh 64 MiB ublk volume, writes the same 128 KiB file,
and runs `sync -f` before capture. It publishes a Generation, attaches a
fresh writable fork, verifies the captured file, and makes an isolated
fork-only write. The clean-unmount path also checks the fork's clean
superblock before mount.

Three trials per mode passed on an e2-standard-8 VM in `us-central1-a`
with Ubuntu 24.04, Linux 7.0.0-1021-gcp, libublk 0.4.8, e2fsprogs 1.47.0,
and a 60 GB balanced Persistent Disk for toy-kv WAL and the directory
object store. The release used the workspace based on `f6a976e` with the
qualification changes. The existing unsynced frozen and clean-unmount
regressions and seven ordinary fault campaigns also passed.

| Mode | Pre-sync median (µs) | Capture median (µs) | Capture range (µs) | Filesystem boundary median (µs) | Object puts median (µs) | Thaw median (µs) | Capture-time barriers |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `block_cut` | 85,366 | 89,190 | 80,645–109,928 | — | 24,938 | — | 1 |
| `filesystem_frozen` | 86,533 | 259,456 | 254,549–261,813 | 171,222 | 72,909 | 35,338 | 5 |
| `filesystem_clean_unmount` | 92,513 | 229,854 | 218,386–255,455 | 170,605 | 69,655 | — | 4 |

Capture totals start after the pre-sync and include publication and cleanup.
Object-put timing can overlap the filesystem boundary because the boundary
drains writes through the worker. The producer gate is a no-op for this
fixture.

## Combined ext4 Preflush and FUA on ublk

Build the privileged `fault_campaigns` executable and run the case in a
private mount namespace on a disposable host with tracefs mounted at
`/sys/kernel/tracing`, the ublk driver loaded, and no other ublk devices.

```sh
sudo timeout --kill-after=10s 120s unshare --mount --propagation private \
  "$test_binary" --exact --ignored --nocapture \
  kernel_worker_loss::ublk_ext4_combined_preflush_and_fua_preserves_both_cuts
```

The test traces a real ext4 `fsync` and requires a `block_bio_queue` event
with both preflush and FUA flags on one write. It matches the bio's sector
and length to a native FUA write delivered to ublk. Independent reads from
the directory object store check the immutable roots before preflush, after
preflush and before executing the tagged write, and before ublk reports
success for the tagged write. Earlier file data must be durable after
preflush. The tagged payload must first appear in the FUA root.

On Compute Engine with Linux 7.0.0-1021-gcp, the test passed in 1.41 seconds.
The trace recorded a JBD2 `FWFSM` bio at sector 184 with eight 512-byte
sectors. Preflush advanced the live revision from 4 to 5. Revision 5
contained the earlier file data and preceded execution of the tagged write.
The tagged payload appeared in revision 6 before the adapter acknowledged
the request. All seven ordinary fault campaigns passed on the same VM.
[Linux block cache ordering](https://docs.kernel.org/block/writeback_cache_control.html)

## Privileged ublk Capacity Matrix

Build the privileged `fault_campaigns` executable and run this test on a
disposable Linux host with the ublk driver loaded and no other ublk devices.

```sh
cargo test --locked -p versionfs-service --features ublk-qualification \
  --test fault_campaigns --no-run
test_binary=/absolute/path/to/executable-printed-by-cargo
sudo timeout --kill-after=10s 240s "$test_binary" --exact --ignored --nocapture \
  kernel_worker_loss::ublk_capacity_matrix_preserves_sparse_and_populated_maps
```

The test uses identical workloads on 1, 100, and 1,000 GiB virtual volumes
over toy-kv WAL and the directory object store. Each starts with an empty
extent map. It writes one distinct 4 KiB sector in each of 2,048 evenly
spaced 64 KiB extents, including the final sector of the volume, and flushes
every 128 writes. The test verifies the allocated extent count, publishes a
checkpoint, makes 25 metadata-only forks, then opens a fresh worker on one
fork. It verifies all 2,048 sectors and representative holes through the
kernel device. The benchmark counts typed object reads during worker open
and fork creation separately from kernel registration and readback.

The matrix passed on Compute Engine e2-standard-8 in `us-central1-a` with
Linux 7.0.0-1021-gcp, libublk 0.4.8, and the directory object store on a
40 GB balanced Persistent Disk. The baseline revision was `f6a976e` plus the qualification
changes. All seven ordinary fault campaigns passed on the same VM.

| Capacity (GiB) | Empty open (µs / GETs) | Populate (s) | 25 forks (µs / GETs) | Populated fork attach (µs / GETs) | Kernel readback (s) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 6,123 / 2 | 48.155 | 92,715 / 0 | 20,120 / 4 | 10.612 |
| 100 | 4,473 / 2 | 44.399 | 100,947 / 0 | 18,968 / 4 | 10.774 |
| 1,000 | 4,914 / 2 | 43.535 | 77,778 / 0 | 18,032 / 4 | 10.432 |

Each row is one sample. The fully populated portion was 128 MiB of allocated
extent payload per case. This matrix used the VM's Persistent Disk for both
toy-kv WAL and the directory object store. The [capacity matrix on Amazon S3](#sparse-capacity-on-amazon-s3)
also passed.

### Sparse Capacity on Amazon S3

Run the release `fault_campaigns` executable with `ublk-qualification`
as root in a private mount namespace using
`--exact --ignored --nocapture kernel_worker_loss::ublk_s3_sparse_capacity_matrix`.
Set `AWS_REGION`, provide the scoped credentials and dedicated bucket
described in [S3 conformance](s3-conformance.md), and use a fresh
`VERSIONFS_S3_CONFORMANCE_PREFIX`. Each case checks the kernel's device
capacity and reads a zero tail from an empty volume. It writes and syncs
16 sectors in distinct extents, including the final sector, then verifies
all 16 sectors and an unwritten gap through a fresh checkpoint fork.

One matrix passed in 12.92 s from a GCP e2-standard-8 in
`australia-southeast1-a` to Amazon S3 in `ap-southeast-2`. The VM ran
Ubuntu 24.04, Linux 7.0.0-1021-gcp, libublk 0.4.8, and toy-kv WAL on a
60 GB balanced Persistent Disk. The release workspace was based on
`f6a976e` with qualification changes. The worker used 64 KiB extents and a
16 MiB dirty budget. The temporary role allowed GET and PUT only within
the test prefix. All seven ordinary fault campaigns passed on the same
VM.

| Capacity (GiB) | Empty open (µs / GETs) | Populate and sync (µs) | Fork (µs) | Fresh fork attach (µs / GETs) | Kernel readback (µs) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 74,952 / 2 | 1,884,746 | 1,620 | 73,810 / 2 | 1,106,671 |
| 100 | 61,440 / 2 | 1,779,559 | 1,738 | 65,621 / 2 | 1,110,053 |
| 1,000 | 73,483 / 2 | 1,740,067 | 2,200 | 59,470 / 2 | 1,089,430 |

Each row is one sample. GET counts measure typed object fetches through the
map adapter. Set `VERSIONFS_S3_POPULATED_CAPACITY_GIB` to `1`, `100`, or `1000`
to run one 2,048-extent, 25-fork case. The larger fixture syncs every 128
writes. Each configured run needs its own unused S3 prefix.

All three populated cases passed on the same Sydney GCP-to-S3 setup.
The 1 and 100 GiB cases ran concurrently on separate VMs, with separate
prefixes and scoped sessions. Each row is one observation.

| Capacity (GiB) | Empty open (µs / GETs) | Populate and sync (s) | Create 25 forks (µs) | Fresh fork attach (µs / GETs) | Kernel readback (s) | Total (s) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 65,023 / 2 | 193.387 | 46,942 | 124,052 / 4 | 157.499 | 403.96 |
| 100 | 66,499 / 2 | 196.198 | 58,345 | 122,638 / 4 | 158.571 | 408.83 |
| 1,000 | 63,191 / 2 | 207.775 | 45,103 | 154,512 / 4 | 162.176 | 424.23 |


## Privileged ext4 File-Count Workload

Build the optimized `fault_campaigns` test executable. On a disposable
Linux host with ublk, ext4 utilities, Python, and Git installed, run the
workload in a private mount namespace.

```sh
cargo test --locked --release -p versionfs-service --features ublk-qualification \
  --test fault_campaigns --no-run
test_binary=/absolute/path/to/executable-printed-by-cargo
sudo env VERSIONFS_EXT4_FILE_COUNT=100000 timeout --kill-after=10s 480s \
  unshare --mount --propagation private "$test_binary" --exact --ignored \
  --nocapture kernel_worker_loss::ublk_ext4_filesystem_scale
```

The harness creates distinct 4 KiB files in a high-fanout directory, syncs
every 2,048 files, renames one file, unlinks another, and updates the renamed
file through a writable memory map. It creates a 1 GiB sparse file and a
self-contained Git worktree. A fresh worker remounts with `ro,noload` after
clean unmount and checks all surviving files, sparse allocation and bytes,
and Git state. Use `VERSIONFS_EXT4_FILE_COUNT=1000` for the smaller fixture.
For `VERSIONFS_EXT4_FILE_COUNT=1000000`, allow a longer timeout, such as
`100m`. The million-file fixture uses a 16 GiB volume and requests 1,100,000
inodes.

All three cases (1,000, 100,000, and 1,000,000 files) passed on Compute Engine
e2-standard-8 in `us-central1-a` with Ubuntu 24.04, Linux 7.0.0-1021-gcp,
libublk 0.4.8, e2fsprogs 1.47.0, Git 2.43.0, and a 60 GB balanced Persistent
Disk. The release binaries used the workspace based on `f6a976e` with the
qualification changes. The 1,000- and 100,000-file runs used a 4 GiB ext4 volume
with 4 KiB blocks and 262,144 requested inodes (all seven ordinary fault
campaigns also passed on that VM); the 1,000,000-file run used a 16 GiB ext4
volume with 4 KiB blocks and 1,100,000 requested inodes. All runs disabled
format discard, used lazy inode-table and journal initialization, and configured
a 64 MiB worker dirty budget, 64 KiB extents, toy-kv WAL, and a directory
object store.

| Files created | Populate and sync (s) | Unmount (s) | Fresh attach (s) | Read-only mount (s) | Verify (s) | Retained objects | Retained encoded bytes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1.174 | 0.327 | 0.009 | 0.006 | 1.197 | 188 | 9,988,490 |
| 100,000 | 126.484 | 1.359 | 0.040 | 0.010 | 300.216 | 11,280 | 630,450,302 |
| 1,000,000 | 1785.674 | 5.381 | 2.394 | 0.019 | 1115.982 | 247,419 | 13,768,624,848 |

Each row is a single observation. Retained bytes include filesystem metadata,
live objects, and superseded immutable objects from earlier barriers.

### Amazon S3 backend

Run `kernel_worker_loss::ublk_ext4_filesystem_scale_on_s3` with the same
release binary and private mount namespace. Set `AWS_REGION`, supply the
scoped credentials and dedicated bucket described in
[S3 conformance](s3-conformance.md), and use a fresh
`VERSIONFS_S3_CONFORMANCE_PREFIX` for each run. The test uses S3 for block
objects and inventory and keeps the metadata WAL on Persistent Disk. Use
`VERSIONFS_EXT4_FILE_COUNT=1000` and allow up to 840 seconds for a cross-region
run from `us-central1-a` to `ap-southeast-2`.

One 1,000-file run passed on the same VM profile and 4 GiB ext4 geometry
described above, with a 15-minute prefix-scoped role session. A fresh
worker verified all 999 surviving files byte for byte after mounting
read-only with no journal replay. The sparse file, mmap update, and Git
worktree checks also passed. The test finished in 712.43 s, including
formatting, inventory, and cleanup.

| Files created | Populate and sync (s) | Unmount (s) | Fresh attach (s) | Read-only mount (s) | Verify (s) | Retained objects | Retained encoded bytes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 177.226 | 23.420 | 0.842 | 2.274 | 465.753 | 334 | 15,475,130 |
| 100,000 | 849.698 | 3.699 | 34.813 | 0.526 | 10,629.065 | 11,883 | 647,940,818 |
| 1,000,000 | 26,064.823 | 8.379 | 128.261 | 1.000 | 108,872.872 | 229,723 | 13,793,793,984 |

A directory-store control run on the 1,000-file VM passed in 1.75 s, along
with all seven ordinary fault campaigns. The 100,000-file case passed in
11,525.01 s on an e2-standard-8 VM in `australia-southeast1-a` with
Ubuntu 24.04, Linux 7.0.0-1021-gcp, and a 60 GB balanced Persistent Disk.
It verified all 99,999 surviving files and the sparse file, mmap update,
and Git state. The runner used renewable GCP workload identity scoped
to the dedicated S3 prefix. Set `VERSIONFS_EXT4_FILE_COUNT=100000` and
allow up to eight hours for reproduction.

The million-file S3 rerun passed on December 10, 2026, after 135,127.14 s
(37 h 32 min). It ran on a Compute Engine e2-standard-4 with Ubuntu 24.04,
Linux 7.0.0-1021-gcp, and a 100 GB balanced Persistent Disk. It created and
synced 1,000,000 files on a 16 GiB ext4 volume, then verified all 999,999
surviving files from a fresh read-only mount. The first attempt ended when
the VM expired during readback. The rerun started with a fresh S3 prefix
and its final result was recorded before VM expiry.

## Privileged ublk Raw Write Sizes

Build the release `fault_campaigns` executable with the
`ublk-qualification` feature. On an exclusive host with ublk loaded, run:

```sh
sudo timeout --kill-after=10s 5m "$test_binary" --exact --ignored --nocapture \
  kernel_worker_loss::ublk_raw_write_sizes
```

Each case writes 1 MiB of application data to a fresh 64 MiB volume and calls
`sync_all` once. The shuffled 4 KiB writes touch 256 distinct 64 KiB extents
across a 16 MiB region. The sequential cases write a contiguous 1 MiB region.
A fresh worker with a new barrier journal verifies the complete 16 MiB region,
including unwritten gaps. The buffered Linux block path can coalesce writes,
so application call sizes and the kernel's completed-write counters differ.

One run passed on Ubuntu 24.04, Linux 7.0.0-1021-gcp, and libublk 0.4.8 on an
e2-standard-8 VM in `us-central1-a` with a 60 GB balanced Persistent Disk.
The release used the workspace based on `f6a976e` with the qualification
changes, toy-kv WAL, a directory object store, and a 32 MiB dirty budget.
All seven ordinary fault campaigns passed on the same VM.

| Application pattern | Write calls | Kernel completed writes | Device bytes | Write calls (µs) | Sync (µs) | Submitted encoded bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Shuffled 4 KiB | 256 | 257 | 1,048,576 | 1,165 | 1,278,079 | 16,796,254 |
| Sequential 64 KiB | 16 | 3 | 1,048,576 | 423 | 108,380 | 1,049,854 |
| Sequential 1 MiB | 1 | 3 | 1,048,576 | 575 | 93,255 | 1,049,854 |

Kernel counters come from sysfs after the final sync. Submitted bytes count
successful durable puts to the directory adapter after initialization.

### Cold and Primed Partial-Extent Updates

Run the release `fault_campaigns` binary with
`--exact --ignored --nocapture partial_extent_cache_comparison`. The test
uses SDK block requests, toy-kv WAL, the directory object store, and a 4 MiB
`WorkspaceObjectCache`. It seeds a durable 64 KiB extent, opens a new worker
with an empty cache, and overwrites 4 KiB. The primed case reads the extent
first. Timings exclude worker attach and the priming read. The test flushes
each overwrite and verifies the full extent from a fresh worker and cache.

Ten samples per condition passed on the same Ubuntu, kernel, machine, zone,
and 60 GB balanced Persistent Disk profile as the raw writes above. Each
sample used a fresh fixture, with cold-first and warm-first order alternating.
Cold refers to the Version FS object cache. The test leaves Linux page-cache
behavior to the host. The ublk-enabled fault-campaign binary also passed all
seven ordinary campaigns.

| Object cache | Backing GETs per write | Write median (µs) | Write range (µs) | Flush median (µs) | Flush range (µs) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cold | 1 | 2,922 | 2,449–3,877 | 26,733 | 24,221–32,065 |
| Primed | 0 | 210.5 | 194–316 | 27,095.5 | 24,463–30,052 |

The primed case avoided the backing GET and cache fill in every sample.
Flush medians were within 0.4 ms on this runner.

## Privileged ext4 Large-Content Workload

Build the release `fault_campaigns` executable with the
`ublk-qualification` feature as above. On a disposable Linux host with ublk
and ext4 utilities, run:

```sh
sudo timeout --kill-after=10s 45m unshare --mount --propagation private \
  "$test_binary" --exact --ignored --nocapture \
  kernel_worker_loss::ublk_ext4_large_content
```

The default test writes a dense 1 GiB file with distinct extent payloads,
syncing every 8 MiB. Set `VERSIONFS_EXT4_CONTENT_GIB=100` for a dense
100 GiB file on a 128 GiB ext4 volume. For the larger case, use a timeout
that allows several hours and enough backing storage for the file's immutable
extents, metadata versions, and WAL. It then overwrites the first 4 KiB and appends 4 KiB, with a
separate fsync for each edit. After a clean unmount it removes the worker's
barrier journal. A fresh worker mounts with `ro,noload` and checks the
complete contents and length, including both edits.

One run passed in 120.22 s, including setup and a 6.428 s full readback.
The release workspace was based on `f6a976e` with the qualification changes.
The e2-standard-8 VM in `us-central1-a` used Ubuntu 24.04, Linux
7.0.0-1021-gcp, libublk 0.4.8, e2fsprogs 1.47.0, and a 60 GB balanced
Persistent Disk for the toy-kv WAL and directory object store. The worker
used a 64 MiB dirty budget, 64 KiB extents, and a 4 GiB volume. Ext4 used
4 KiB blocks, ordered data mode, 32,768 inodes, no format discard, and eager
initialization with a 16 MiB journal. The initial attempt using the default
64 MiB journal and 262,144 inodes exhausted the dirty budget during eager
formatting before a file was written. All seven ordinary fault campaigns
passed on the same VM.

| Operation | Elapsed (s) | Application bytes | Device write bytes | Peak observed dirty bytes | Submitted encoded bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Write and sync 1 GiB | 111.726 | 1,073,741,824 | 1,076,822,016 | 8,585,216 | 1,103,974,428 |
| Overwrite 4 KiB and fsync | 0.109 | 4,096 | 16,384 | 131,072 | 299,342 |
| Append 4 KiB and fsync | 0.109 | 4,096 | 28,672 | 131,072 | 251,492 |

Device writes include ext4 metadata and journal traffic. Dirty bytes are the
highest overlay size observed after a block request returns. Submitted encoded
bytes count successful durable puts to the directory adapter, including
deduplicated submissions.

The 100 GiB directory-backed case passed in 14,886.51 s on the same
machine, zone, and software profile, with a 300 GB SSD Persistent Disk and
a 128 GiB ublk volume. Full read-only verification took 2,458.587 s.
All seven ordinary fault campaigns passed. See the
[Amazon S3 large-content results](#large-content-on-amazon-s3).

| Operation | Elapsed (s) | Application bytes | Device write bytes | Peak observed dirty bytes | Submitted encoded bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Write and sync 100 GiB | 12,298.237 | 107,374,182,400 | 107,692,273,664 | 8,716,288 | 111,286,403,798 |
| Overwrite 4 KiB and fsync | 0.119 | 4,096 | 16,384 | 131,072 | 406,638 |
| Append 4 KiB and fsync | 0.128 | 4,096 | 28,672 | 196,608 | 434,322 |

### Large Content on Amazon S3

Run the release `fault_campaigns` binary with `ublk-qualification` as root
in a private mount namespace using
`--exact --ignored --nocapture kernel_worker_loss::ublk_ext4_large_content_on_s3`.
Use a dedicated bucket, fresh prefix, and scoped credentials that cover the
full runtime. This case uses the same dense 1 GiB file and ext4 geometry as
the directory-backed baseline. The submitted-byte counter measures encoded
bytes accepted by the durable S3 adapter, including reused objects.

The 1 GiB case passed in 2,918.41 s on an e2-standard-8 VM in
`australia-southeast1-a` with Ubuntu 24.04, Linux 7.0.0-1021-gcp,
libublk 0.4.8, a 60 GB balanced Persistent Disk for toy-kv WAL,
and S3 in `ap-southeast-2`. The test used a prefix-scoped 60-minute
session and verified the entire file through a fresh read-only worker
without journal replay. Full verification took 1,816.214 s.

| Operation | Elapsed (s) | Application bytes | Device write bytes | Peak observed dirty bytes | Submitted encoded bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Write and sync 1 GiB | 1,082.369 | 1,073,741,824 | 1,076,826,112 | 8,585,216 | 1,104,760,752 |
| Overwrite 4 KiB and fsync | 0.971 | 4,096 | 16,384 | 131,072 | 299,342 |
| Append 4 KiB and fsync | 0.909 | 4,096 | 28,672 | 131,072 | 251,492 |

The 100 GiB case passed on December 11, 2026, at 01:26 UTC. It used a
128 GiB ext4 volume over ublk, Amazon S3 in Sydney, and toy-kv WAL on a
Compute Engine balanced Persistent Disk. The run wrote and synced the full
file, synced a 4 KiB overwrite and a 4 KiB append, and verified the first
45 GiB after a fresh read-only remount.

An unattended OS upgrade restarted the benchmark service during readback.
The recovery harness reopened the original live root using a copy of the
saved metadata WAL and mounted it read-only without journal replay.
It verified the expected file size, sought to the logged 45 GiB checkpoint,
and checked the remaining 55 GiB and the appended tail byte for byte.
The resumed readback took 127,027.035 s and exited with one passing test.
The two readback segments together cover the full 100 GiB. The resumed
timing covers only the second segment.

## Generation History and Branch Fan-out

Run the release `fault_campaigns` executable with
`--exact --ignored --nocapture generation_history_and_fanout`. The test
seeds one durable sector, then publishes 1,000 block-cut checkpoints with
no further source writes. It verifies every descriptor's parent and the
unchanged volume root. It creates 1, 10, and 100 new forks at the 10th,
100th, and 1,000th checkpoints respectively.

The test passed in 52.31 s on an e2-standard-8 VM in `us-central1-a` with
Ubuntu 24.04, Linux 7.0.0-1021-gcp, a 60 GB balanced Persistent Disk,
toy-kv WAL, and a directory object store. The release workspace was based
on `f6a976e` with the qualification changes. All seven ordinary fault
campaigns passed on the same VM.

| Cumulative checkpoints | New checkpoint samples | Checkpoint median (µs) | Checkpoint range (µs) | New forks | Fork batch (µs) | Fork backing GETs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 10 | 50,213 | 42,390–54,642 | 1 | 2,420 | 0 |
| 100 | 90 | 49,890 | 36,041–82,699 | 10 | 18,986 | 0 |
| 1,000 | 900 | 46,100 | 33,283–111,250 | 100 | 273,184 | 0 |

All 111 fork attaches and independent 4 KiB FUA writes took 3.986 s
combined. Every branch's persisted sector matched its own write, and the
source sector remained at the seeded value. Promoting the last fork's
published head took 1.700 ms. Resetting the source to its initial
Generation took 1.363 ms. Readback matched the promoted sector and then
the initial zero sector. Each fork batch, promote, and reset has one
timing sample. This test uses SDK and authority calls on Persistent Disk.

## Native Logs and Mark-Only Reporting at 100,000 Records

Run the release `fault_campaigns` executable with
`--exact --ignored --nocapture native_log_and_report_scale`. Each case
appends 100,000 distinct 1 KiB records to a new native log, with an
attachment on the first batch. It publishes a block-cut checkpoint and
creates a branch from that checkpoint. The test trims the first 50,000
records from the live log and checks that the old cursor expires. It then
verifies the complete record sequence and attachment through the fork using
a fresh directory adapter and runs a mark-only report with the default budget.

One run per batch size passed on an e2-standard-8 VM in `us-central1-a`
with Ubuntu 24.04, Linux 7.0.0-1021-gcp, a 60 GB balanced Persistent Disk,
toy-kv WAL, and the directory object store. The release workspace used
`f6a976e` plus the qualification changes. All seven ordinary fault campaigns
passed. The report completed within budget in both cases.

| Records per batch | Append (s) | Checkpoint (s) | Fork (s) | Trim (s) | Verify (s) | Report (s) | Marked objects | Observed objects | Observed encoded bytes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 2.548 | 0.222 | 0.002 | 0.208 | 0.250 | 0.327 | 115 | 464 | 103,406,277 |
| 100 | 22.545 | 0.232 | 0.002 | 4.476 | 0.226 | 0.325 | 1,018 | 5,022 | 160,107,923 |

The observed inventory includes superseded immutable objects from earlier
appends and the live trim.

### Single-Record Appends on Persistent Disk

Set `VERSIONFS_DIRECTORY_LOG_BATCH_SIZE=1` and allow four hours for the
release `native_log_and_report_scale` test. This variant publishes a
checkpoint, forks it, trims 50,000 live records, and verifies all 100,000
retained records and the attachment. It skips the directory inventory and
mark-only report. See the Amazon S3 results below for the single-record
run with mark-only reporting.

One run passed in 3,661.03 s on an e2-standard-8 VM in `us-central1-a`
with Ubuntu 24.04, Linux 7.0.0-1021-gcp, a 100 GB balanced Persistent Disk,
toy-kv WAL, and the directory object store. All seven ordinary fault
campaigns also passed.

| Records per batch | Append (s) | Checkpoint (s) | Fork (s) | Trim (s) | Verify (s) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 2,997.892 | 3.369 | 0.004 | 534.225 | 6.798 |

### Native Logs and Reporting on Amazon S3

Run the same release executable with
`--exact --ignored --nocapture native_log_and_report_scale_on_s3`, a
dedicated bucket, a fresh S3 prefix, and the scoped credentials described
in [S3 conformance](s3-conformance.md). The default batch size is 1,000.
Set `VERSIONFS_S3_LOG_BATCH_SIZE=100` to run the same 100,000-record,
checkpoint, fork, trim, and report checks with 100-record batches.

One run per batch size passed on e2-standard-8 VMs in
`australia-southeast1-a` using Ubuntu 24.04, Linux 7.0.0-1021-gcp, toy-kv
WAL on a 60 GB balanced Persistent Disk, and Amazon S3 in
`ap-southeast-2`. The release used the workspace based on `f6a976e`
with the qualification changes. GET, PUT, and listing were limited to
the test prefix.

| Records per batch | Append (s) | Checkpoint (s) | Fork (s) | Trim (s) | Verify (s) | Report (s) | Marked objects | Observed objects | Observed encoded bytes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 42.559 | 4.899 | 0.002 | 2.960 | 6.230 | 4.852 | 115 | 464 | 103,406,277 |
| 100 | 370.000 | 27.643 | 0.002 | 53.457 | 48.870 | 27.834 | 1,018 | 5,022 | 160,107,923 |

The full tests took 62.58 s for batches of 1,000 and 528.85 s for batches
of 100. Both inventories matched the respective directory-store samples.
Both directory-backed batch sizes and all seven ordinary fault campaigns
also passed on the VM used for the 1,000-record batches.

#### Single-Record Appends on Amazon S3

The single-record run passed from Compute Engine in 64,733.45 seconds
(just under 18 hours). It appended 100,000 records, published a checkpoint,
and verified all 100,000 records through the checkpoint fork after live
trim. The checkpoint publication took 4,357.146 seconds.

Set `VERSIONFS_S3_LOG_BATCH_SIZE=1` to select this case.
Use renewable credentials for the full run. If only candidate detail
exhausts the report budget, the test records that outcome separately from
missing data or unresolved preparations.

## Checkpoint Recovery Working Set and Image Export

Run the release `fault_campaigns` executable with
`--exact --ignored --nocapture checkpoint_recovery_working_set_and_export`.
It publishes a checkpoint of a 64 MiB volume with 256 distinct allocated
64 KiB extents (16 MiB allocated) and verifies the published volume root.
The fixed working set reads one 4 KiB sector from each of 32 allocated
extents. The same cache is reused on the primed pass. First-sector timing
includes opening the checkpoint's volume map. The full-image pass starts
with a separate empty cache, writes and syncs a 64 MiB image in 1 MiB reads,
then verifies the output byte-for-byte, including the zero-filled gaps.

One run passed on an e2-standard-8 VM in `us-central1-a` with Ubuntu 24.04,
Linux 7.0.0-1021-gcp, and a 60 GB balanced Persistent Disk. It used toy-kv
WAL, the directory object store, a 32 MiB Version FS workspace cache, and
the release workspace based on `f6a976e` with the qualification changes.
All seven ordinary fault campaigns passed on the same VM.

| Cache state | Open map and read first sector (µs / backing GETs) | Read remaining 31 sectors (µs / backing GETs) |
| --- | ---: | ---: |
| Cold | 9,002 / 3 | 103,964 / 31 |
| Primed | 297 / 0 | 6,803 / 0 |

The cold image export and sync took 1,205,238 µs and 258 backing GETs.
Cache state refers to the Version FS cache. Linux page-cache behavior was
left to the host. The read workload uses the immutable SDK map path and
a synthetic working set.

### Cold and Primed ext4 Mount Working Set

With `ublk-qualification`, run the release `fault_campaigns` executable
as root in a private mount namespace using
`--exact --ignored --nocapture kernel_worker_loss::ublk_ext4_checkpoint_mount_cache`.
The test writes 256 distinct 16 KiB files to a 4 GiB ext4 volume, unmounts
cleanly, then publishes a block-cut checkpoint and creates a fork. Each
pass attaches a new worker with a fresh journal and ublk device, mounts
with `ro,noload`, and verifies every eighth file. The second pass reopens
the persisted 32 MiB cache populated by the first. The fork volume root
matches before and after both passes.

One pair passed on an e2-standard-8 VM in `us-central1-a` with Ubuntu
24.04, Linux 7.0.0-1021-gcp, libublk 0.4.8, e2fsprogs 1.47.0, and a
60 GB balanced Persistent Disk. The release used the workspace based on
`f6a976e` with the qualification changes, toy-kv WAL, and the directory
object store. Ext4 used 4 KiB blocks, an eagerly initialized 16 MiB
journal, and 32,768 inodes. All seven ordinary fault campaigns passed on
the same VM.

| Version FS cache | Fresh worker attach (µs / backing GETs) | Read-only mount (µs / backing GETs) | Verify 32 files (µs / backing GETs) |
| --- | ---: | ---: | ---: |
| Cold | 10,888 / 2 | 10,684 / 6 | 114,575 / 38 |
| Primed | 8,277 / 0 | 3,766 / 0 | 12,745 / 0 |

Timings exclude opening or rebuilding the workspace cache and starting
the ublk device. Linux page-cache behavior was left to the host.

## Retention Safety Regression on GCP

```sh
cargo nextest run --locked --release -p versionfs-service --all-features \
  --test retention_reports --test p12_qualification
```

Nextest 0.9.145 passed all 17 tests across both binaries with zero skips on
an e2-standard-8 VM in `us-central1-a` with Ubuntu 24.04, Linux
7.0.0-1021-gcp, and a 60 GB balanced Persistent Disk. These deterministic
cases cover concurrent reporting with pinning and protected reads,
retention without deletion, report sealing crash and restart, uncertain
commit recovery, spill-budget exhaustion, and cache-capacity eviction.

## Authority Outcome Lifetime Growth

Run the release `fault_campaigns` executable with
`--exact --ignored --nocapture authority_outcomes_survive_lifetime_growth`.
Each cycle commits a 4 KiB FUA write, one ordered log append, and writer
lease and attachment protection renewals. The test scans stable metadata
snapshots to count visible records and logical key/value bytes. After 1,000
cycles it closes the authority, advances its clock by one day, reopens
the toy-kv WAL, and compares all 4,000 operation outcomes byte-for-byte.

The test passed in 65.76 s on an e2-standard-8 in `us-central1-a` with
Ubuntu 24.04, Linux 7.0.0-1021-gcp, a 60 GB balanced Persistent Disk,
toy-kv WAL, and the directory object store. The release used the workspace
based on `f6a976e` with the qualification changes. All seven ordinary
fault campaigns also passed. The first attempt counted reserved barrier
IDs. The passing harness records IDs when their pending journal entries
finish and independently checks the worker's committed barrier count.

| Cycles | Visible metadata records | Logical key/value bytes | Elapsed (s) |
| ---: | ---: | ---: | ---: |
| 0 | 16 | 3,933 | 0 |
| 100 | 1,416 | 427,433 | 6.423 |
| 500 | 7,016 | 2,121,433 | 32.050 |
| 1,000 | 14,016 | 4,238,933 | 65.196 |

The measured workload added 14 visible records and 4,235 logical bytes
per cycle. These totals include protocol bookkeeping and exclude object
payloads and physical WAL overhead. Authority reopen took 0.327 s, and
checking all 4,000 recorded outcomes took 0.010 s.

## Current All-Feature Workspace Regression

On an e2-standard-8 GCP VM in `us-central1-a` with Ubuntu 24.04,
Linux 7.0.0-1021-gcp, and a 60 GB balanced Persistent Disk, nextest
0.9.145 ran `cargo nextest run --locked --workspace --all-features
--lib --bins --tests --test-threads 2`. All 273 selected tests passed,
and 28 opt-in cases were skipped. The separate
`cargo test --locked --workspace --all-features --doc` command passed
with zero doctests.

## Real-Environment Benchmark Completion (RFC-002 Section 14.3)

The million-file ext4 workload and the 100 GiB large-content workload
both passed on Amazon S3. See the [file-count results](#amazon-s3-backend)
and [large-content results](#large-content-on-amazon-s3).

## ext4 Freeze Crash and CLI ublk Qualification

Run these tests as root on a disposable Linux host with `ublk_drv` loaded
and no other ublk devices. Cargo prints each test executable path.

```sh
cargo build --locked -p versionfs-cli -p versionfs-service \
  --features versionfs-cli/ublk-adapter --bins
cargo test --locked -p versionfs-cli --features ublk-adapter \
  --test cli_lifecycle --no-run
cargo test --locked -p versionfs-service --features ublk-qualification \
  --test fault_campaigns --no-run

cli_test=/absolute/path/to/cli_lifecycle-test-executable
fault_test=/absolute/path/to/fault_campaigns-test-executable
sudo modprobe ublk_drv
sudo timeout --kill-after=10s 120s unshare --mount --propagation private \
  "$cli_test" --exact --ignored --nocapture cli_ublk_ext4_lifecycle
sudo timeout --kill-after=10s 120s unshare --mount --propagation private \
  "$fault_test" --exact --ignored --nocapture \
  kernel_worker_loss::ublk_ext4_sigkill_after_freeze_recovers_capture_intent
```

The CLI test starts the service and a `volume serve --ublk` worker, formats
and mounts the exported device, writes and syncs 128 KiB, then unmounts and
detaches. A second CLI worker uses fresh cache and journal directories and
verifies all bytes after remount. Both workers exit successfully and their
device nodes disappear.

The crash test sends SIGKILL after `fsfreeze` succeeds and before capture
publication. It checks kernel device removal, reopens the authority WAL and
durable capture intent, and aborts the interrupted operation through detached
recovery. It verifies journal cleanup, release of the capture reservation,
and preservation of the original Generation head. A fresh worker mounts
the recovered live volume and reads the file flushed during freeze.

Both tests passed on Compute Engine with Ubuntu 24.04, Linux
7.0.0-1021-gcp, toy-kv WAL, and the directory object store. The CLI lifecycle
completed in 5.73 seconds and the freeze-crash campaign in 2.14 seconds.
