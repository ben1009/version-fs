//! P12 local baseline benchmark harness for RFC-002 Section 14.3 scenarios against
//! `ToyKvMetadataAuthority` WAL persistence, `DirectoryObjectStore`, `DurableVolume`,
//! `CheckpointCoordinator`, `WorkspaceObjectCache`, and mark-only GC reporting.
//!
//! Note: This measures the local deterministic host baseline (`DirectoryObjectStore` +
//! `ToyKvMetadataAuthority`). Real S3, Linux `ublk`/`ext4`/`fsfreeze`, 100 GiB, and
//! 1,000,000-file runs require a dedicated privileged Linux + S3 environment.

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};
use versionfs_core::{
    control::{WorkspaceControl, start_authority_owner},
    fault::NoFailures,
    format::{CaptureMode, EXTENT_BYTES, LOGICAL_SECTOR_BYTES, ObjectRef, VolumeGeometry},
    gc::GcReportBudget,
    identity::{
        AttachmentId, BranchId, GenerationId, ObjectId, ObjectStoreScopeId, OperationId,
        PrincipalId, ProtectionId, VolumeBoundaryId, WorkspaceId,
    },
    persistent_map::{DurableObjectStore, MapObjectStore},
    time::SystemMonotonicClock,
};
use versionfs_sdk::{
    barrier::{DurableVolume, FileBarrierJournal, initialize_empty_workspace},
    capture::{
        BlockCutOnlyBoundary, CaptureConfig, CheckpointCoordinator, CheckpointRequest,
        FileCaptureJournal, FilesystemBoundary, NoopProducerGate,
    },
    object_cache::{CachedMapStore, WorkspaceObjectCache},
    volume::{BlockDevice, BlockRequest, BlockResponse},
};
use versionfs_service::{
    gc_report::run_mark_only_report,
    object_store::{DirectoryObjectStore, ObjectStore, ObjectStoreError, PutDisposition},
    toy_kv_metadata::ToyKvMetadataAuthority,
};

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "versionfs-p12-bench-{name}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn id16(seq: u64) -> [u8; 16] {
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&seq.to_le_bytes());
    bytes[8..].copy_from_slice(&(!seq).to_le_bytes());
    bytes
}

#[derive(Clone)]
struct BenchDirStore {
    rt: Arc<tokio::runtime::Runtime>,
    inner: Arc<DirectoryObjectStore>,
    ws: WorkspaceId,
    scope: ObjectStoreScopeId,
    puts: Arc<AtomicU64>,
    put_attempt_bytes: Arc<AtomicU64>,
    newly_stored_bytes: Arc<AtomicU64>,
    reused_objects: Arc<AtomicU64>,
    gets: Arc<AtomicU64>,
}

impl BenchDirStore {
    fn new(dir: &Path, ws: WorkspaceId) -> Self {
        let rt = Arc::new(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
        );
        let inner = Arc::new(DirectoryObjectStore::open(dir).unwrap());
        let scope = inner.scope_id(ws);
        Self {
            rt,
            inner,
            ws,
            scope,
            puts: Arc::new(AtomicU64::new(0)),
            put_attempt_bytes: Arc::new(AtomicU64::new(0)),
            newly_stored_bytes: Arc::new(AtomicU64::new(0)),
            reused_objects: Arc::new(AtomicU64::new(0)),
            gets: Arc::new(AtomicU64::new(0)),
        }
    }

    fn record_put(&self, bytes_len: u64, disposition: PutDisposition) {
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.put_attempt_bytes
            .fetch_add(bytes_len, Ordering::Relaxed);
        match disposition {
            PutDisposition::Created => {
                self.newly_stored_bytes
                    .fetch_add(bytes_len, Ordering::Relaxed);
            }
            PutDisposition::Reused => {
                self.reused_objects.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl MapObjectStore for BenchDirStore {
    fn proof_scope(&self) -> ObjectStoreScopeId {
        self.scope
    }

    fn get(&self, _id: ObjectId) -> Result<Option<Vec<u8>>, String> {
        Ok(None)
    }

    fn get_ref(&self, reference: ObjectRef) -> Result<Option<Vec<u8>>, String> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        match self.rt.block_on(self.inner.get(self.ws, reference)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(ObjectStoreError::NotFound { .. }) => Ok(None),
            Err(err) => Err(err.to_string()),
        }
    }

    fn put(&mut self, id: ObjectId, bytes: Vec<u8>) -> Result<(), String> {
        let reference = ObjectRef::from_encoded(&bytes).map_err(|e| e.to_string())?;
        if reference.object_id != id {
            return Err("incorrect object identity".to_owned());
        }
        let stored = self
            .rt
            .block_on(self.inner.put(self.ws, &bytes))
            .map_err(|e| e.to_string())?;
        self.record_put(bytes.len() as u64, stored.disposition);
        Ok(())
    }
}

impl DurableObjectStore for BenchDirStore {
    fn put_durable(&mut self, reference: ObjectRef, encoded: &[u8]) -> Result<(), String> {
        let stored = self
            .rt
            .block_on(self.inner.put(self.ws, encoded))
            .map_err(|e| e.to_string())?;
        self.record_put(encoded.len() as u64, stored.disposition);
        let _ = reference;
        Ok(())
    }
}

struct SimulatedFreezeBoundary;

impl FilesystemBoundary for SimulatedFreezeBoundary {
    fn freeze(&mut self, _device: &mut dyn BlockDevice) -> Result<(), String> {
        Ok(())
    }

    fn thaw(&mut self) -> Result<(), String> {
        Ok(())
    }

    fn clean_unmount(&mut self, _device: &mut dyn BlockDevice) -> Result<(), String> {
        Ok(())
    }
}

fn main() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let capacity_bytes = match (args.next().as_deref(), args.next()) {
        (None, None) => 64 * 1024 * 1024,
        (Some("1"), None) => 1 << 30,
        (Some("100"), None) => 100 << 30,
        (Some("1000"), None) => 1000 << 30,
        _ => return Err("usage: p12_bench [1|100|1000] (capacity in GiB)".to_owned()),
    };

    let dir = TempDir::new("local");
    let meta_dir = dir.0.join("meta");
    let obj_dir = dir.0.join("objects");
    let cache_dir = dir.0.join("cache");
    let spill_dir = dir.0.join("spill");

    let authority = Arc::new(
        ToyKvMetadataAuthority::open_with(
            &meta_dir,
            Arc::new(SystemMonotonicClock::default()),
            Arc::new(NoFailures),
        )
        .unwrap(),
    );
    let mut seq = 1_u64;
    let mut next_op = || {
        seq += 1;
        OperationId::from_bytes(id16(seq))
    };
    let owner = start_authority_owner(authority.as_ref(), next_op()).unwrap();
    let ws = WorkspaceId::from_bytes(id16(1000));
    let principal = PrincipalId::from_bytes(id16(1001));
    let mut store = BenchDirStore::new(&obj_dir, ws);
    let ctrl = WorkspaceControl::new(
        Arc::clone(&authority),
        ws,
        store.proof_scope(),
        principal,
        owner,
    );
    let main_branch = BranchId::from_bytes(id16(1002));
    let attachment_id = AttachmentId::from_bytes(id16(1003));
    let init = initialize_empty_workspace(
        &mut store,
        &ctrl,
        next_op(),
        GenerationId::from_bytes(id16(1004)),
        VolumeBoundaryId::from_bytes(id16(1005)),
        VolumeGeometry::new(capacity_bytes).unwrap(),
        1_700_000_000_000,
        main_branch,
        "main",
        60_000,
        next_op(),
        next_op(),
        attachment_id,
        ProtectionId::from_bytes(id16(1006)),
    )
    .unwrap();

    let open_volume = || {
        DurableVolume::open(
            store.clone(),
            WorkspaceControl::new(
                Arc::clone(&authority),
                ws,
                store.proof_scope(),
                principal,
                owner,
            ),
            FileBarrierJournal::open(dir.0.join("barrier"))?,
            main_branch,
            init.writer_grant,
            attachment_id,
            16 * 1024 * 1024,
        )
        .map_err(|err| err.to_string())
    };

    let gets_before_empty_open = store.gets.load(Ordering::Relaxed);
    let empty_open_start = Instant::now();
    let mut vol = open_volume()?;
    let empty_open_us = empty_open_start.elapsed().as_micros();
    let empty_open_gets = store.gets.load(Ordering::Relaxed) - gets_before_empty_open;

    // 1. Raw writes: 128 x 4 KiB random writes (volatile) vs FLUSH, and 16 x 64 KiB distinct
    //    non-deduplicating sequential writes + FUA.
    let mut app_write_bytes = 0_u64;
    let t0 = Instant::now();
    for i in 0..128_u64 {
        let offset = ((i * 17) % 512) * 4096;
        vol.dispatch(BlockRequest::Write {
            offset,
            data: &[0xA1; 4096],
            fua: false,
        })
        .unwrap();
        app_write_bytes += 4096;
    }
    let random_4k_volatile_us = t0.elapsed().as_micros();

    let puts_before = store.puts.load(Ordering::Relaxed);
    let attempt_before = store.put_attempt_bytes.load(Ordering::Relaxed);
    let newly_before = store.newly_stored_bytes.load(Ordering::Relaxed);
    let reused_before = store.reused_objects.load(Ordering::Relaxed);
    let t_flush = Instant::now();
    vol.dispatch(BlockRequest::Flush).unwrap();
    let flush_after_random_us = t_flush.elapsed().as_micros();
    let flush_puts = store.puts.load(Ordering::Relaxed) - puts_before;
    let flush_attempt_bytes = store.put_attempt_bytes.load(Ordering::Relaxed) - attempt_before;
    let flush_newly_stored_bytes = store.newly_stored_bytes.load(Ordering::Relaxed) - newly_before;
    let flush_reused_count = store.reused_objects.load(Ordering::Relaxed) - reused_before;

    let seq_attempt_before = store.put_attempt_bytes.load(Ordering::Relaxed);
    let seq_newly_before = store.newly_stored_bytes.load(Ordering::Relaxed);
    let t_seq = Instant::now();
    for i in 0..16_u64 {
        let offset = 32 * u64::from(EXTENT_BYTES) + i * u64::from(EXTENT_BYTES);
        let payload = vec![(i as u8).wrapping_add(1); EXTENT_BYTES as usize];
        vol.dispatch(BlockRequest::Write {
            offset,
            data: &payload,
            fua: i == 15,
        })
        .unwrap();
        app_write_bytes += u64::from(EXTENT_BYTES);
    }
    let seq_64k_with_final_fua_us = t_seq.elapsed().as_micros();
    let seq_attempt_bytes = store.put_attempt_bytes.load(Ordering::Relaxed) - seq_attempt_before;
    let seq_newly_stored_bytes =
        store.newly_stored_bytes.load(Ordering::Relaxed) - seq_newly_before;

    // Persist a sector at the end of the sparse volume and reopen without a read cache.
    let tail_offset = capacity_bytes - u64::from(LOGICAL_SECTOR_BYTES);
    let tail_data = [0xD7; LOGICAL_SECTOR_BYTES as usize];
    vol.dispatch(BlockRequest::Write {
        offset: tail_offset,
        data: &tail_data,
        fua: true,
    })
    .map_err(|err| err.to_string())?;
    app_write_bytes += u64::from(LOGICAL_SECTOR_BYTES);
    drop(vol);

    let gets_before_populated_open = store.gets.load(Ordering::Relaxed);
    let populated_open_start = Instant::now();
    let mut vol = open_volume()?;
    let populated_open_us = populated_open_start.elapsed().as_micros();
    let populated_open_gets = store.gets.load(Ordering::Relaxed) - gets_before_populated_open;
    assert_eq!(
        vol.dispatch(BlockRequest::Read {
            offset: tail_offset,
            length: u64::from(LOGICAL_SECTOR_BYTES),
        })
        .map_err(|err| err.to_string())?,
        BlockResponse::Read(tail_data.to_vec()),
    );

    // 2. Checkpoint modes: BlockCut vs FilesystemFrozen vs FilesystemCleanUnmount (no-change /
    //    small delta).
    let mut producers = NoopProducerGate;
    let mut coord = CheckpointCoordinator::new(
        FileCaptureJournal::open(dir.0.join("capture")).unwrap(),
        CaptureConfig::default(),
    );
    let mut raw_b = BlockCutOnlyBoundary;
    let t_bc = Instant::now();
    let g_bc = coord
        .checkpoint(
            &mut vol,
            &mut producers,
            &mut raw_b,
            &CheckpointRequest::attached(CaptureMode::BlockCut, 10_000),
            &[],
        )
        .unwrap();
    let block_cut_us = t_bc.elapsed().as_micros();

    let mut sim_b = SimulatedFreezeBoundary;
    let t_fz = Instant::now();
    let _g_fz = coord
        .checkpoint(
            &mut vol,
            &mut producers,
            &mut sim_b,
            &CheckpointRequest::attached(CaptureMode::FilesystemFrozen, 10_000),
            &[],
        )
        .unwrap();
    let simulated_freeze_us = t_fz.elapsed().as_micros();

    let t_cu = Instant::now();
    let _g_cu = coord
        .checkpoint(
            &mut vol,
            &mut producers,
            &mut sim_b,
            &CheckpointRequest::attached(CaptureMode::FilesystemCleanUnmount, 10_000),
            &[],
        )
        .unwrap();
    let simulated_unmount_us = t_cu.elapsed().as_micros();

    // 3. History & fan-out: 25 metadata-only branch forks.
    let gets_before_fork = store.gets.load(Ordering::Relaxed);
    let t_fork = Instant::now();
    for i in 0..25_u64 {
        ctrl.create_branch(
            next_op(),
            BranchId::from_bytes(id16(2000 + i)),
            &format!("fork-{i}"),
            g_bc.generation_id,
        )
        .unwrap();
    }
    let fork_25_us = t_fork.elapsed().as_micros();
    let fork_25_gets = store.gets.load(Ordering::Relaxed) - gets_before_fork;

    // 4. Cold vs warm WorkspaceObjectCache read.
    let cache =
        WorkspaceObjectCache::open(&cache_dir, ws, store.proof_scope(), 8 * 1024 * 1024).unwrap();
    let cached = CachedMapStore::new(store.clone(), cache).unwrap();
    let gen_rec = ctrl.get_generation(g_bc.generation_id).unwrap();
    let gets_before_cold = store.gets.load(Ordering::Relaxed);
    let t_cold = Instant::now();
    let _ = cached.get_ref(gen_rec.descriptor).unwrap().unwrap();
    let cold_descriptor_get_us = t_cold.elapsed().as_micros();
    let cold_backend_gets = store.gets.load(Ordering::Relaxed) - gets_before_cold;

    let gets_before_warm = store.gets.load(Ordering::Relaxed);
    let t_warm = Instant::now();
    let _ = cached.get_ref(gen_rec.descriptor).unwrap().unwrap();
    let warm_descriptor_get_us = t_warm.elapsed().as_micros();
    let warm_backend_gets = store.gets.load(Ordering::Relaxed) - gets_before_warm;

    // 5. Mark-only GC report.
    let t_rep = Instant::now();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let report = run_mark_only_report(
        &ctrl,
        &authority,
        &store.inner,
        rt.handle(),
        ws,
        next_op(),
        GcReportBudget::default(),
    )
    .unwrap();
    let _ = spill_dir;
    let gc_report_us = t_rep.elapsed().as_micros();

    println!(
        "{{\n  \"virtual_capacity_bytes\": {},\n  \"empty_open_us\": {},\n  \"empty_open_gets\": {},\n  \"populated_open_us\": {},\n  \"populated_open_gets\": {},\n  \"fork_25_gets\": {},\n  \"application_write_bytes\": {},\n  \"random_4k_volatile_128_us\": {},\n  \"flush_after_random_us\": {},\n  \"flush_object_puts\": {},\n  \"flush_object_put_attempt_bytes\": {},\n  \"flush_newly_stored_bytes\": {},\n  \"flush_reused_object_count\": {},\n  \"seq_64k_x16_non_dedup_with_fua_us\": {},\n  \"seq_object_put_attempt_bytes\": {},\n  \"seq_newly_stored_bytes\": {},\n  \"checkpoint_block_cut_us\": {},\n  \"checkpoint_simulated_freeze_us\": {},\n  \"checkpoint_simulated_unmount_us\": {},\n  \"fork_25_branches_us\": {},\n  \"cold_descriptor_get_us\": {},\n  \"cold_backend_gets\": {},\n  \"warm_descriptor_get_us\": {},\n  \"warm_backend_gets\": {},\n  \"gc_report_us\": {},\n  \"gc_report_observed_objects\": {},\n  \"gc_report_marked_objects\": {}\n}}",
        capacity_bytes,
        empty_open_us,
        empty_open_gets,
        populated_open_us,
        populated_open_gets,
        fork_25_gets,
        app_write_bytes,
        random_4k_volatile_us,
        flush_after_random_us,
        flush_puts,
        flush_attempt_bytes,
        flush_newly_stored_bytes,
        flush_reused_count,
        seq_64k_with_final_fua_us,
        seq_attempt_bytes,
        seq_newly_stored_bytes,
        block_cut_us,
        simulated_freeze_us,
        simulated_unmount_us,
        fork_25_us,
        cold_descriptor_get_us,
        cold_backend_gets,
        warm_descriptor_get_us,
        warm_backend_gets,
        gc_report_us,
        report.observed_objects,
        report.marked_objects,
    );
    Ok(())
}
