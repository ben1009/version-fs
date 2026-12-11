//! P11 integrated recovery and fault campaigns against real `ToyKvMetadataAuthority`
//! WAL persistence, `DirectoryObjectStore`, `FileBarrierJournal`, `FileCaptureJournal`,
//! `DurableVolume`, and `CheckpointCoordinator`.

#![cfg(unix)]

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use versionfs_core::{
    control::{
        ControlError, LiveRoots, OperationState, OwnerIncarnation, PreparationKind,
        PreparationRequest, WorkspaceControl, WriterGrant, start_authority_owner,
    },
    fault::{FailureInjector, FailurePoint, OneShotFailures},
    format::{
        CaptureMode, EXTENT_BYTES, ObjectRef, ObjectType, ProvenanceBinding, ProvenanceContext,
        VolumeGeometry, VolumeRoot, decode_generation_descriptor,
    },
    graph::verify_generation,
    identity::{
        AttachmentId, BranchId, GenerationId, ObjectId, ObjectStoreScopeId, OperationId,
        PrincipalId, ProtectionId, VolumeBoundaryId, WorkspaceId,
    },
    persistent_map::{DurableObjectStore, MapObjectStore},
    time::{Clock, MonotonicTime},
    views::VolumeExtentMap,
};
use versionfs_sdk::{
    barrier::{DurableVolume, FileBarrierJournal, initialize_empty_workspace},
    capture::{
        BlockCutOnlyBoundary, CaptureConfig, CaptureJournal, CheckpointCoordinator,
        CheckpointRequest, FileCaptureJournal, FilesystemBoundary, NoopProducerGate, ProducerGate,
    },
    volume::{BlockDevice, BlockError, BlockRequest, BlockResponse},
};
use versionfs_service::{
    object_store::{DirectoryObjectStore, ObjectStore, ObjectStoreError},
    toy_kv_metadata::ToyKvMetadataAuthority,
};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "versionfs-fault-campaigns-{}-{nanos}-{id}",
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

#[derive(Default)]
struct TestClock(AtomicU64);

impl TestClock {
    fn new(nanos: u64) -> Self {
        Self(AtomicU64::new(nanos))
    }

    fn advance_nanos(&self, delta: u64) {
        self.0.fetch_add(delta, Ordering::SeqCst);
    }
}

impl Clock for TestClock {
    fn now(&self) -> MonotonicTime {
        MonotonicTime::from_nanos(self.0.load(Ordering::SeqCst))
    }
}

fn id16(tag: u8) -> [u8; 16] {
    let mut bytes = [0u8; 16];
    bytes[0] = tag;
    bytes[15] = tag;
    bytes
}

fn dir_object_path(obj_dir: &Path, ws: WorkspaceId, reference: ObjectRef) -> PathBuf {
    obj_dir
        .join(ws.to_string())
        .join(format!("{:04x}", reference.object_type as u16))
        .join(format!("{}.obj", reference.object_id))
}

#[derive(Clone)]
struct FaultyDirStore {
    rt: Arc<tokio::runtime::Runtime>,
    inner: Arc<DirectoryObjectStore>,
    ws: WorkspaceId,
    scope: ObjectStoreScopeId,
    typed_gets: Arc<AtomicU64>,
    durable_put_bytes: Arc<AtomicU64>,
    durable_put_nanos: Arc<AtomicU64>,
    failures: Arc<OneShotFailures>,
    arm_on_type_put: Arc<Mutex<Option<(ObjectType, FailurePoint)>>>,
}

impl FaultyDirStore {
    fn new(dir: &Path, ws: WorkspaceId, failures: Arc<OneShotFailures>) -> Self {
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
            typed_gets: Arc::new(AtomicU64::new(0)),
            durable_put_bytes: Arc::new(AtomicU64::new(0)),
            durable_put_nanos: Arc::new(AtomicU64::new(0)),
            failures,
            arm_on_type_put: Arc::new(Mutex::new(None)),
        }
    }
}

impl MapObjectStore for FaultyDirStore {
    fn proof_scope(&self) -> ObjectStoreScopeId {
        self.scope
    }

    fn get(&self, _id: ObjectId) -> Result<Option<Vec<u8>>, String> {
        Ok(None)
    }

    fn get_ref(&self, reference: ObjectRef) -> Result<Option<Vec<u8>>, String> {
        self.typed_gets.fetch_add(1, Ordering::Relaxed);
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
        self.rt
            .block_on(self.inner.put(self.ws, &bytes))
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

impl DurableObjectStore for FaultyDirStore {
    fn put_durable(&mut self, reference: ObjectRef, encoded: &[u8]) -> Result<(), String> {
        self.failures
            .check(FailurePoint::ObjectUploadBeforeRequest)
            .map_err(|e| e.to_string())?;
        let started = std::time::Instant::now();
        self.rt
            .block_on(self.inner.put(self.ws, encoded))
            .map(|_| ())
            .map_err(|e| e.to_string())?;
        self.durable_put_nanos
            .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        self.durable_put_bytes
            .fetch_add(encoded.len() as u64, Ordering::Relaxed);
        let armed = {
            let mut guard = self.arm_on_type_put.lock().unwrap();
            if guard
                .as_ref()
                .is_some_and(|(ty, _)| *ty == reference.object_type)
            {
                guard.take().map(|(_, point)| point)
            } else {
                None
            }
        };
        if let Some(point) = armed {
            self.failures.arm(point);
        }
        self.failures
            .check(FailurePoint::ObjectUploadAfterCommitBeforeReply)
            .map_err(|e| e.to_string())?;
        Ok(())
    }
}

fn initialize_campaign_volume(
    store: &mut impl DurableObjectStore,
    control: &WorkspaceControl<ToyKvMetadataAuthority>,
    branch_id: BranchId,
    attachment_id: AttachmentId,
    capacity_bytes: u64,
) -> WriterGrant {
    initialize_empty_workspace(
        store,
        control,
        OperationId::from_bytes(id16(11)),
        GenerationId::from_bytes(id16(12)),
        VolumeBoundaryId::from_bytes(id16(13)),
        VolumeGeometry::new(capacity_bytes).unwrap(),
        1_700_000_000_000,
        branch_id,
        "main",
        60_000,
        OperationId::from_bytes(id16(14)),
        OperationId::from_bytes(id16(16)),
        attachment_id,
        ProtectionId::from_bytes(id16(17)),
    )
    .unwrap()
    .writer_grant
}

struct CampaignEnv<M = FaultyDirStore> {
    dir: TempDir,
    meta_dir: PathBuf,
    obj_dir: PathBuf,
    clock: Arc<TestClock>,
    failures: Arc<OneShotFailures>,
    authority: Option<Arc<ToyKvMetadataAuthority>>,
    owner: OwnerIncarnation,
    ws: WorkspaceId,
    principal: PrincipalId,
    branch_id: BranchId,
    store: M,
    grant: WriterGrant,
    attachment_id: AttachmentId,
}

impl CampaignEnv {
    fn new(tag: u8) -> Self {
        Self::new_with_capacity(tag, 4 * u64::from(EXTENT_BYTES))
    }

    fn new_with_capacity(tag: u8, capacity_bytes: u64) -> Self {
        Self::with_store(tag, capacity_bytes, FaultyDirStore::new)
    }

    fn open_volume(
        &self,
        worker_name: &str,
        max_dirty_bytes: usize,
    ) -> DurableVolume<FaultyDirStore, WorkspaceControl<ToyKvMetadataAuthority>, FileBarrierJournal>
    {
        self.open_volume_with_store(worker_name, max_dirty_bytes, self.store.clone())
    }

    fn reattach_fresh_worker(
        &mut self,
        worker_name: &str,
        op_base: u8,
    ) -> DurableVolume<FaultyDirStore, WorkspaceControl<ToyKvMetadataAuthority>, FileBarrierJournal>
    {
        let fresh_store = FaultyDirStore::new(&self.obj_dir, self.ws, Arc::clone(&self.failures));
        self.reattach_with_store(worker_name, op_base, fresh_store)
    }
}

impl<M: DurableObjectStore> CampaignEnv<M> {
    fn with_store(
        tag: u8,
        capacity_bytes: u64,
        make_store: impl FnOnce(&Path, WorkspaceId, Arc<OneShotFailures>) -> M,
    ) -> Self {
        let dir = TempDir::new();
        let meta_dir = dir.0.join("meta");
        let obj_dir = dir.0.join("objects");
        let clock = Arc::new(TestClock::new(1_000_000_000));
        let failures = Arc::new(OneShotFailures::default());
        let authority = Arc::new(
            ToyKvMetadataAuthority::open_with(
                &meta_dir,
                Arc::clone(&clock) as Arc<dyn Clock>,
                Arc::clone(&failures) as Arc<dyn FailureInjector>,
            )
            .unwrap(),
        );
        let ws = WorkspaceId::from_bytes(id16(tag));
        let principal = PrincipalId::from_bytes(id16(tag.wrapping_add(1)));
        let owner =
            start_authority_owner(authority.as_ref(), OperationId::from_bytes(id16(250))).unwrap();
        let mut store = make_store(&obj_dir, ws, Arc::clone(&failures));
        let control = WorkspaceControl::new(
            Arc::clone(&authority),
            ws,
            store.proof_scope(),
            principal,
            owner,
        );
        let branch_id = BranchId::from_bytes(id16(10));
        let attachment_id = AttachmentId::from_bytes(id16(15));
        let grant = initialize_campaign_volume(
            &mut store,
            &control,
            branch_id,
            attachment_id,
            capacity_bytes,
        );

        Self {
            dir,
            meta_dir,
            obj_dir,
            clock,
            failures,
            authority: Some(authority),
            owner,
            ws,
            principal,
            branch_id,
            store,
            grant,
            attachment_id,
        }
    }

    fn authority(&self) -> Arc<ToyKvMetadataAuthority> {
        Arc::clone(self.authority.as_ref().expect("authority is open"))
    }

    fn control(&self) -> WorkspaceControl<ToyKvMetadataAuthority> {
        WorkspaceControl::new(
            self.authority(),
            self.ws,
            self.store.proof_scope(),
            self.principal,
            self.owner,
        )
    }

    fn open_volume_with_store(
        &self,
        worker_name: &str,
        max_dirty_bytes: usize,
        store: M,
    ) -> DurableVolume<M, WorkspaceControl<ToyKvMetadataAuthority>, FileBarrierJournal> {
        let journal = FileBarrierJournal::open_with(
            self.dir.0.join(format!("barrier-{worker_name}")),
            Arc::clone(&self.failures) as Arc<dyn FailureInjector>,
        )
        .unwrap();
        DurableVolume::open(
            store,
            self.control(),
            journal,
            self.branch_id,
            self.grant,
            self.attachment_id,
            max_dirty_bytes,
        )
        .unwrap()
    }

    fn coordinator(&self, worker_name: &str) -> CheckpointCoordinator<FileCaptureJournal> {
        let journal = FileCaptureJournal::open_with(
            self.dir.0.join(format!("capture-{worker_name}")),
            Arc::clone(&self.failures) as Arc<dyn FailureInjector>,
        )
        .unwrap();
        CheckpointCoordinator::with_failures(
            journal,
            CaptureConfig::default(),
            Arc::clone(&self.failures) as Arc<dyn FailureInjector>,
        )
    }

    /// Shuts down the existing `ToyKvMetadataAuthority` instance completely (verifying
    /// `strong_count == 1` so no worker/controller holds a stale handle) before reopening from WAL.
    fn restart_authority(&mut self, op_tag: u8) {
        let old = self.authority.take().expect("authority already closed");
        assert_eq!(
            Arc::strong_count(&old),
            1,
            "all old worker/control handles must be dropped before authority restart"
        );
        drop(old);
        let new_auth = Arc::new(
            ToyKvMetadataAuthority::open_with(
                &self.meta_dir,
                Arc::clone(&self.clock) as Arc<dyn Clock>,
                Arc::clone(&self.failures) as Arc<dyn FailureInjector>,
            )
            .unwrap(),
        );
        self.owner =
            start_authority_owner(new_auth.as_ref(), OperationId::from_bytes(id16(op_tag)))
                .unwrap();
        self.authority = Some(new_auth);
    }

    fn reattach_with_store(
        &mut self,
        worker_name: &str,
        op_base: u8,
        fresh_store: M,
    ) -> DurableVolume<M, WorkspaceControl<ToyKvMetadataAuthority>, FileBarrierJournal> {
        self.clock.advance_nanos(31_000_000_000);
        let ctrl = self.control();
        let branch = ctrl.get_branch(self.branch_id).unwrap();
        let fresh_grant = ctrl
            .acquire_writer(
                OperationId::from_bytes(id16(op_base)),
                self.branch_id,
                branch.revision,
                branch.writer_epoch,
            )
            .unwrap();
        let fresh_att = AttachmentId::from_bytes(id16(op_base + 1));
        ctrl.attach_volume(
            OperationId::from_bytes(id16(op_base + 2)),
            self.branch_id,
            branch.revision,
            fresh_grant,
            fresh_att,
            ProtectionId::from_bytes(id16(op_base + 3)),
        )
        .unwrap();
        let fresh_journal = FileBarrierJournal::open_with(
            self.dir.0.join(format!("barrier-{worker_name}")),
            Arc::clone(&self.failures) as Arc<dyn FailureInjector>,
        )
        .unwrap();
        DurableVolume::open(
            fresh_store,
            ctrl,
            fresh_journal,
            self.branch_id,
            fresh_grant,
            fresh_att,
            4 * EXTENT_BYTES as usize,
        )
        .unwrap()
    }
}

struct ScriptedBoundary {
    mode: CaptureMode,
    journal_write: Option<(u64, Vec<u8>)>,
    frozen: bool,
    unmounted: bool,
    thaw_calls: usize,
}

impl ScriptedBoundary {
    fn frozen(journal_write: Option<(u64, Vec<u8>)>) -> Self {
        Self {
            mode: CaptureMode::FilesystemFrozen,
            journal_write,
            frozen: false,
            unmounted: false,
            thaw_calls: 0,
        }
    }

    fn clean_unmount(journal_write: Option<(u64, Vec<u8>)>) -> Self {
        Self {
            mode: CaptureMode::FilesystemCleanUnmount,
            journal_write,
            frozen: false,
            unmounted: false,
            thaw_calls: 0,
        }
    }
}

impl FilesystemBoundary for ScriptedBoundary {
    fn freeze(&mut self, device: &mut dyn BlockDevice) -> Result<(), String> {
        assert_eq!(self.mode, CaptureMode::FilesystemFrozen);
        if let Some((offset, bytes)) = self.journal_write.clone() {
            device
                .dispatch(BlockRequest::Write {
                    offset,
                    data: &bytes,
                    fua: false,
                })
                .map_err(|e| e.to_string())?;
            device
                .dispatch(BlockRequest::Flush)
                .map_err(|e| e.to_string())?;
        }
        self.frozen = true;
        Ok(())
    }

    fn thaw(&mut self) -> Result<(), String> {
        self.frozen = false;
        self.thaw_calls += 1;
        Ok(())
    }

    fn clean_unmount(&mut self, device: &mut dyn BlockDevice) -> Result<(), String> {
        assert_eq!(self.mode, CaptureMode::FilesystemCleanUnmount);
        if let Some((offset, bytes)) = self.journal_write.clone() {
            device
                .dispatch(BlockRequest::Write {
                    offset,
                    data: &bytes,
                    fua: false,
                })
                .map_err(|e| e.to_string())?;
            device
                .dispatch(BlockRequest::Flush)
                .map_err(|e| e.to_string())?;
        }
        self.unmounted = true;
        Ok(())
    }
}

// Campaign 1 (RFC-002 16.2):
// Ordinary writes + FLUSH + FUA-tagged write + post-FUA volatile write -> worker loss ->
// fresh worker with empty cache and no shared in-memory state recovers both flushed and FUA-tagged
// payloads while losing only volatile post-FUA writes. Also tests lost FUA commit reply + child
// barrier survival when parent checkpoint aborts.
#[test]
fn campaign_worker_loss_recovers_flush_and_fua_and_child_barrier_survives_parent_abort() {
    let mut env = CampaignEnv::new(20);
    let mut vol = env.open_volume("worker-a", 4 * EXTENT_BYTES as usize);

    // 1. Ordinary write + FLUSH.
    vol.dispatch(BlockRequest::Write {
        offset: 0,
        data: &[0x11; 4096],
        fua: false,
    })
    .unwrap();
    vol.dispatch(BlockRequest::Flush).unwrap();

    // 2. Write distinct earlier volatile data (extent 1) AND a FUA-tagged payload (extent 2).
    vol.dispatch(BlockRequest::Write {
        offset: u64::from(EXTENT_BYTES),
        data: &[0x22; 4096],
        fua: false,
    })
    .unwrap();
    vol.dispatch(BlockRequest::Write {
        offset: 2 * u64::from(EXTENT_BYTES),
        data: &[0x33; 4096],
        fua: true,
    })
    .unwrap();

    // 3. Subsequent volatile write (extent 3) without FLUSH/FUA.
    vol.dispatch(BlockRequest::Write {
        offset: 3 * u64::from(EXTENT_BYTES),
        data: &[0x44; 4096],
        fua: false,
    })
    .unwrap();

    // Destroy worker-a local state and reattach on fresh worker-b with empty cache.
    drop(vol);
    let _ = std::fs::remove_dir_all(env.dir.0.join("barrier-worker-a"));

    let mut vol_b = env.reattach_fresh_worker("worker-b", 200);
    assert_eq!(
        vol_b
            .dispatch(BlockRequest::Read {
                offset: 0,
                length: 4096,
            })
            .unwrap(),
        BlockResponse::Read(vec![0x11; 4096])
    );
    assert_eq!(
        vol_b
            .dispatch(BlockRequest::Read {
                offset: u64::from(EXTENT_BYTES),
                length: 4096,
            })
            .unwrap(),
        BlockResponse::Read(vec![0x22; 4096])
    );
    assert_eq!(
        vol_b
            .dispatch(BlockRequest::Read {
                offset: 2 * u64::from(EXTENT_BYTES),
                length: 4096,
            })
            .unwrap(),
        BlockResponse::Read(vec![0x33; 4096])
    );
    // Volatile extent 3 was never flushed, so it remains zero on worker-b.
    assert_eq!(
        vol_b
            .dispatch(BlockRequest::Read {
                offset: 3 * u64::from(EXTENT_BYTES),
                length: 4096,
            })
            .unwrap(),
        BlockResponse::Read(vec![0x00; 4096])
    );

    // 4. Fail a FUA reply at AuthorityCommitOutcomeUnknownWithoutCommit, retry/flush, and verify
    // a committed child barrier remains valid even if a subsequent parent checkpoint aborts.
    env.failures
        .arm(FailurePoint::AuthorityCommitOutcomeUnknownWithoutCommit);
    let fua_err = vol_b
        .dispatch(BlockRequest::Write {
            offset: 3 * u64::from(EXTENT_BYTES),
            data: &[0x55; 4096],
            fua: true,
        })
        .expect_err("unknown authority commit must not acknowledge FUA");
    let _ = fua_err;
    vol_b.flush().unwrap();
    assert_eq!(
        vol_b
            .dispatch(BlockRequest::Read {
                offset: 3 * u64::from(EXTENT_BYTES),
                length: 4096,
            })
            .unwrap(),
        BlockResponse::Read(vec![0x55; 4096])
    );

    // Start a frozen checkpoint that writes a child barrier then fails at FilesystemFreezeAfter;
    // the parent checkpoint aborts, but the committed child barrier stays durable.
    let mut coord = env.coordinator("worker-b");
    let mut producers = NoopProducerGate;
    let mut boundary = ScriptedBoundary::frozen(Some((4096, vec![0x66; 4096])));
    env.failures.arm(FailurePoint::FilesystemFreezeAfter);
    let _cap_err = coord
        .checkpoint(
            &mut vol_b,
            &mut producers,
            &mut boundary,
            &CheckpointRequest::attached(CaptureMode::FilesystemFrozen, 10_000),
            &[],
        )
        .expect_err("freeze failure must abort capture");
    let recovered = coord
        .recover_pending_capture(&mut vol_b, &mut producers, &mut boundary)
        .unwrap();
    assert!(!boundary.frozen);
    let _ = recovered;

    // Child barrier data [0x66; 4096] at offset 4096 remains visible on a fresh worker.
    drop(vol_b);
    let mut vol_c = env.reattach_fresh_worker("worker-c", 210);
    assert_eq!(
        vol_c
            .dispatch(BlockRequest::Read {
                offset: 4096,
                length: 4096,
            })
            .unwrap(),
        BlockResponse::Read(vec![0x66; 4096])
    );
}

// Campaign 2 (RFC-002 16.2):
// Upload lost reply (`ObjectUploadAfterCommitBeforeReply`) after committing Extent 0 blocks
// overtaking writes (`PendingBarrier`), and retry completes the uncontaminated sealed cut.
#[test]
fn campaign_upload_lost_reply_blocks_overtaking_write_without_contaminating_cut() {
    let mut env = CampaignEnv::new(40);
    let mut vol = env.open_volume("worker-a", 4 * EXTENT_BYTES as usize);

    vol.dispatch(BlockRequest::Write {
        offset: 0,
        data: &[0xAA; 4096],
        fua: false,
    })
    .unwrap();

    // Arm ObjectUploadAfterCommitBeforeReply after the Extent object is uploaded to
    // DirectoryObjectStore, so the flush pauses mid-upload with the Extent already on disk.
    *env.store.arm_on_type_put.lock().unwrap() = Some((
        ObjectType::Extent,
        FailurePoint::ObjectUploadAfterCommitBeforeReply,
    ));
    let _err = vol
        .dispatch(BlockRequest::Flush)
        .expect_err("paused upload must fail flush");
    assert!(vol.pending_barrier_operation_id().is_some());

    // Subsequent writes to the same offset cannot overwrite or contaminate the pending sealed cut.
    let _write_err = vol
        .dispatch(BlockRequest::Write {
            offset: 0,
            data: &[0xBB; 4096],
            fua: false,
        })
        .expect_err("writes must not overtake pending barrier");

    vol.flush().unwrap();
    drop(vol);

    let mut vol_b = env.reattach_fresh_worker("worker-b", 215);
    assert_eq!(
        vol_b
            .dispatch(BlockRequest::Read {
                offset: 0,
                length: 4096,
            })
            .unwrap(),
        BlockResponse::Read(vec![0xAA; 4096])
    );
}

// Campaign 3 (RFC-002 16.2):
// Authority crash/restart around commit (`AuthorityAfterCommitBeforeReply`), full shutdown of old
// authority & worker handles before WAL reopen, exact operation/Generation reconciliation, old
// Generation immutability against journal-replay writes, and all three CaptureMode boundaries.
#[test]
fn campaign_authority_restart_around_commit_reconciles_and_persists_exact_capture_modes() {
    #[derive(Default)]
    struct TrackingProducerGate {
        reopened: usize,
    }

    impl ProducerGate for TrackingProducerGate {
        fn close_admission(&mut self) -> Result<(), String> {
            Ok(())
        }

        fn drain_producers(&mut self) -> Result<(), String> {
            Ok(())
        }

        fn reopen_admission(&mut self) -> Result<(), String> {
            self.reopened += 1;
            Ok(())
        }
    }

    let mut env = CampaignEnv::new(60);
    let initial_branch = env.control().get_branch(env.branch_id).unwrap();
    let initial_gen_id = initial_branch.head;

    let mut vol = env.open_volume("worker-a", 4 * EXTENT_BYTES as usize);
    vol.dispatch(BlockRequest::Write {
        offset: 0,
        data: &[0x7A; 4096],
        fua: false,
    })
    .unwrap();

    let mut coord = env.coordinator("worker-a");
    let mut producers = TrackingProducerGate::default();
    let mut boundary = ScriptedBoundary::frozen(Some((4096, vec![0x7B; 4096])));

    // Arm AuthorityAfterCommitBeforeReply on the GenerationDescriptor upload so `publish_capture`
    // commits in toy-kv WAL and loses the reply.
    *env.store.arm_on_type_put.lock().unwrap() = Some((
        ObjectType::GenerationDescriptor,
        FailurePoint::AuthorityAfterCommitBeforeReply,
    ));
    let _err = coord
        .checkpoint(
            &mut vol,
            &mut producers,
            &mut boundary,
            &CheckpointRequest::attached(CaptureMode::FilesystemFrozen, 10_000),
            &[],
        )
        .expect_err("lost publish_capture reply must surface error before thaw");
    assert!(boundary.frozen);
    let reopened_before_recovery = producers.reopened;

    // Truly destroy old worker, coordinator, and authority handles before reopening from WAL.
    drop(vol);
    drop(coord);
    let old_owner = env.owner;
    let pending_capture = FileCaptureJournal::open(env.dir.0.join("capture-worker-a"))
        .unwrap()
        .load_pending()
        .unwrap()
        .expect("pending capture journal must record capture_id before publish");
    env.restart_authority(251);

    let stale_ctrl = WorkspaceControl::new(
        env.authority(),
        env.ws,
        env.store.proof_scope(),
        env.principal,
        old_owner,
    );
    assert!(matches!(
        stale_ctrl.acquire_writer(OperationId::from_bytes(id16(210)), env.branch_id, 1, 1,),
        Err(ControlError::Fenced)
    ));
    drop(stale_ctrl);

    // Reopen the old coordinator's capture journal and run detached recovery to reconcile the
    // committed publication, thaw the boundary, and reopen producer admission without duplicating
    // publication.
    let ctrl = env.control();
    let op_state = ctrl.get_operation(pending_capture.capture_id).unwrap();
    assert!(matches!(op_state, OperationState::Committed(_)));
    let mut recovery_coord = CheckpointCoordinator::new(
        FileCaptureJournal::open(env.dir.0.join("capture-worker-a")).unwrap(),
        CaptureConfig::default(),
    );
    recovery_coord
        .recover_pending_capture_detached(&ctrl, &mut producers, &mut boundary)
        .unwrap();
    assert!(!boundary.frozen);
    assert!(producers.reopened > reopened_before_recovery);
    assert!(recovery_coord.pending_capture().unwrap().is_none());
    assert_eq!(
        ctrl.get_operation(pending_capture.capture_id).unwrap(),
        op_state
    );
    let branch_after = ctrl.get_branch(env.branch_id).unwrap();
    assert_eq!(branch_after.head, pending_capture.generation_id);
    assert_ne!(branch_after.head, initial_gen_id);

    // Fresh worker with zero shared in-memory state recovers the committed Generation cleanly.
    let mut vol_b = env.reattach_fresh_worker("worker-b", 220);
    assert_eq!(
        vol_b
            .dispatch(BlockRequest::Read {
                offset: 0,
                length: 4096,
            })
            .unwrap(),
        BlockResponse::Read(vec![0x7A; 4096])
    );
    assert_eq!(
        vol_b
            .dispatch(BlockRequest::Read {
                offset: 4096,
                length: 4096,
            })
            .unwrap(),
        BlockResponse::Read(vec![0x7B; 4096])
    );
    let gen_rec = ctrl.get_generation(branch_after.head).unwrap();
    let fresh_store = FaultyDirStore::new(&env.obj_dir, env.ws, Arc::clone(&env.failures));
    let desc_bytes = fresh_store.get_ref(gen_rec.descriptor).unwrap().unwrap();
    let desc = decode_generation_descriptor(&desc_bytes).unwrap();
    assert_eq!(desc.capture_mode(), CaptureMode::FilesystemFrozen);

    // Old immutable Generation `initial_gen_id` must remain untouched (zeros at 0 and 4096) and
    // never absorb journal-replay writes.
    let old_gen_rec = ctrl.get_generation(initial_gen_id).unwrap();
    let old_desc_bytes = fresh_store
        .get_ref(old_gen_rec.descriptor)
        .unwrap()
        .unwrap();
    let old_desc = decode_generation_descriptor(&old_desc_bytes).unwrap();
    let old_vol_root = VolumeRoot::decode(
        &fresh_store
            .get_ref(old_desc.volume_root())
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let old_map = VolumeExtentMap::from_root(old_vol_root).unwrap();
    assert_eq!(
        old_map.read_range(&fresh_store, 0, 8192).unwrap(),
        vec![0u8; 8192]
    );

    // Part B: Verify BlockCut and FilesystemCleanUnmount persist their exact declared modes.
    let mut coord_b = CheckpointCoordinator::new(
        FileCaptureJournal::open(env.dir.0.join("capture-worker-b")).unwrap(),
        CaptureConfig::default(),
    );
    let mut raw_boundary = BlockCutOnlyBoundary;
    let res_raw = coord_b
        .checkpoint(
            &mut vol_b,
            &mut producers,
            &mut raw_boundary,
            &CheckpointRequest::attached(CaptureMode::BlockCut, 10_000),
            &[],
        )
        .unwrap();
    let raw_gen = ctrl.get_generation(res_raw.generation_id).unwrap();
    let raw_desc_bytes = fresh_store.get_ref(raw_gen.descriptor).unwrap().unwrap();
    assert_eq!(
        decode_generation_descriptor(&raw_desc_bytes)
            .unwrap()
            .capture_mode(),
        CaptureMode::BlockCut
    );

    let mut coord_c = CheckpointCoordinator::new(
        FileCaptureJournal::open(env.dir.0.join("capture-worker-c")).unwrap(),
        CaptureConfig::default(),
    );
    let mut unmount_boundary = ScriptedBoundary::clean_unmount(Some((8192, vec![0x7C; 4096])));
    let res_unmount = coord_c
        .checkpoint(
            &mut vol_b,
            &mut producers,
            &mut unmount_boundary,
            &CheckpointRequest::attached(CaptureMode::FilesystemCleanUnmount, 10_000),
            &[],
        )
        .unwrap();
    assert!(unmount_boundary.unmounted);
    let unmount_gen = ctrl.get_generation(res_unmount.generation_id).unwrap();
    let unmount_desc_bytes = fresh_store
        .get_ref(unmount_gen.descriptor)
        .unwrap()
        .unwrap();
    assert_eq!(
        decode_generation_descriptor(&unmount_desc_bytes)
            .unwrap()
            .capture_mode(),
        CaptureMode::FilesystemCleanUnmount
    );
}

// Campaign 4 (RFC-002 16.2):
// Slow >10-minute preparation renewed every 3 minutes, lost renewal reply replayed without double
// extension, and preparation expiry while writer & attachment remain valid rejecting final commit
// with `ControlError::Expired` and unchanged live roots/revision.
#[test]
fn campaign_slow_preparation_renewals_idempotent_replay_and_expiry_rejection() {
    let env = CampaignEnv::new(80);
    let ctrl = env.control();
    let branch = ctrl.get_branch(env.branch_id).unwrap();

    let live_roots = LiveRoots {
        volume: branch.volume_root,
        logs: branch.logs_root,
        artifacts: branch.artifacts_root,
    };
    let prep_op = OperationId::from_bytes(id16(120));
    let prep_prot = ProtectionId::from_bytes(id16(121));
    let att_prot = branch.attachment.unwrap().protection_id;
    let _initial_state = ctrl
        .begin_preparation(PreparationRequest {
            operation_id: prep_op,
            branch_id: env.branch_id,
            expected_revision: branch.revision,
            grant: env.grant,
            attachment_id: env.attachment_id,
            volume_epoch: branch.volume_epoch,
            protection_id: prep_prot,
            kind: PreparationKind::VolumeBarrier,
            expected_roots: Some(live_roots),
            dependencies: Vec::new(),
        })
        .unwrap();

    // Renew writer every 20s and attachment+preparation every 3m past 10m (12m total).
    let twenty_secs_ns = 20 * 1_000_000_000_u64;
    let mut grant = env.grant;
    let mut last_deadline = env.clock.now();
    let mut op_seq = 130_u8;
    for cycle in 0..4 {
        for _tick in 0..9 {
            env.clock.advance_nanos(twenty_secs_ns);
            op_seq += 1;
            grant = ctrl
                .renew_writer(OperationId::from_bytes(id16(op_seq)), grant)
                .unwrap();
        }
        op_seq += 1;
        ctrl.renew_attachment_base(
            OperationId::from_bytes(id16(op_seq)),
            env.branch_id,
            env.attachment_id,
            branch.volume_epoch,
            att_prot,
            grant,
        )
        .unwrap();

        op_seq += 1;
        let renew_prep_op = OperationId::from_bytes(id16(op_seq));
        // On cycle 0, inject AuthorityAfterCommitBeforeReply so the replay tests an actual lost
        // reply.
        if cycle == 0 {
            env.failures
                .arm(FailurePoint::AuthorityAfterCommitBeforeReply);
            let err = ctrl
                .renew_preparation(renew_prep_op, prep_op, grant)
                .expect_err("lost renewal reply must surface error");
            let _ = err;
        }
        let renewed = ctrl
            .renew_preparation(renew_prep_op, prep_op, grant)
            .unwrap();
        assert!(renewed > last_deadline);

        // Second replay with identical operation_id returns the exact same deadline without
        // extending twice.
        let replayed = ctrl
            .renew_preparation(renew_prep_op, prep_op, grant)
            .unwrap();
        assert_eq!(replayed, renewed);
        last_deadline = renewed;
    }

    // Keep writer & attachment valid while advancing just past `last_deadline` so ONLY the
    // preparation expires (not the writer or attachment).
    while env.clock.now() <= last_deadline {
        env.clock.advance_nanos(twenty_secs_ns);
        op_seq += 1;
        grant = ctrl
            .renew_writer(OperationId::from_bytes(id16(op_seq)), grant)
            .unwrap();
        op_seq += 1;
        ctrl.renew_attachment_base(
            OperationId::from_bytes(id16(op_seq)),
            env.branch_id,
            env.attachment_id,
            branch.volume_epoch,
            att_prot,
            grant,
        )
        .unwrap();
    }

    let commit_err = ctrl
        .commit_live_roots(prep_op, branch.revision, grant, live_roots, None)
        .expect_err("expired preparation must reject final commit");
    assert!(matches!(commit_err, ControlError::Expired));

    let after_branch = ctrl.get_branch(env.branch_id).unwrap();
    assert_eq!(after_branch.revision, branch.revision);
    assert_eq!(after_branch.volume_root, branch.volume_root);
}

// Campaign 5 (RFC-002 16.2):
// Absent-operation abort tombstone wins against delayed execution; committed operation cannot be
// undone by abort and still resolves to its exact original result after branch creation,
// deletion, and name reuse.
#[test]
fn campaign_abort_tombstone_wins_absent_op_while_committed_op_survives_abort_and_name_reuse() {
    let env = CampaignEnv::new(100);
    let ctrl = env.control();
    let branch = ctrl.get_branch(env.branch_id).unwrap();
    let live_roots = LiveRoots {
        volume: branch.volume_root,
        logs: branch.logs_root,
        artifacts: branch.artifacts_root,
    };

    // 1. Abort an absent operation ID, then deliver a delayed `begin_preparation` with that ID.
    let absent_op = OperationId::from_bytes(id16(160));
    ctrl.abort_operation(absent_op).unwrap();
    let delayed_err = ctrl
        .begin_preparation(PreparationRequest {
            operation_id: absent_op,
            branch_id: env.branch_id,
            expected_revision: branch.revision,
            grant: env.grant,
            attachment_id: env.attachment_id,
            volume_epoch: branch.volume_epoch,
            protection_id: ProtectionId::from_bytes(id16(161)),
            kind: PreparationKind::VolumeBarrier,
            expected_roots: Some(live_roots),
            dependencies: Vec::new(),
        })
        .expect_err("abort tombstone must block delayed execution");
    assert!(matches!(delayed_err, ControlError::Aborted));

    // 2. Commit a preparation, then abort the same operation ID -> committed op stays committed.
    let committed_op = OperationId::from_bytes(id16(162));
    ctrl.begin_preparation(PreparationRequest {
        operation_id: committed_op,
        branch_id: env.branch_id,
        expected_revision: branch.revision,
        grant: env.grant,
        attachment_id: env.attachment_id,
        volume_epoch: branch.volume_epoch,
        protection_id: ProtectionId::from_bytes(id16(163)),
        kind: PreparationKind::VolumeBarrier,
        expected_roots: Some(live_roots),
        dependencies: Vec::new(),
    })
    .unwrap();
    let committed_branch = ctrl
        .commit_live_roots(committed_op, branch.revision, env.grant, live_roots, None)
        .unwrap();
    let original_op_state = ctrl.get_operation(committed_op).unwrap();
    let abort_state = ctrl.abort_operation(committed_op).unwrap();
    assert_eq!(abort_state, original_op_state);

    // 3. Create another branch, detach & delete `"main"`, then recreate `"main"` with
    // a new BranchId: original committed operation still resolves to its exact original result.
    let alt_branch = BranchId::from_bytes(id16(164));
    ctrl.create_branch(
        OperationId::from_bytes(id16(165)),
        alt_branch,
        "alt",
        committed_branch.head,
    )
    .unwrap();
    ctrl.detach_volume(
        OperationId::from_bytes(id16(166)),
        env.branch_id,
        env.attachment_id,
        committed_branch.volume_epoch,
        committed_branch.attachment.unwrap().protection_id,
        env.grant,
    )
    .unwrap();
    ctrl.delete_branch(
        OperationId::from_bytes(id16(167)),
        env.branch_id,
        committed_branch.revision,
        env.grant,
        false,
    )
    .unwrap();
    let reused_branch = BranchId::from_bytes(id16(168));
    ctrl.create_branch(
        OperationId::from_bytes(id16(169)),
        reused_branch,
        "main",
        committed_branch.head,
    )
    .unwrap();
    assert_eq!(ctrl.get_operation(committed_op).unwrap(), original_op_state);
}

// Campaign 6 (RFC-002 16.2):
// Corrupt Generation descriptor and corrupt allocated extent in `DirectoryObjectStore` fail
// explicitly on `verify_generation` and fresh `DurableVolume` read instead of zero-fill.
#[test]
fn campaign_corrupt_objects_and_provenance_integrity_fail_explicitly_without_zero_fill() {
    let mut env = CampaignEnv::new(120);
    let mut vol = env.open_volume("worker-a", 4 * EXTENT_BYTES as usize);

    vol.dispatch(BlockRequest::Write {
        offset: 0,
        data: &[0xE1; 4096],
        fua: false,
    })
    .unwrap();
    let mut coord = env.coordinator("worker-a");
    let mut producers = NoopProducerGate;
    let mut boundary = BlockCutOnlyBoundary;

    let initial_branch = env.control().get_branch(env.branch_id).unwrap();
    let ctx = ProvenanceContext {
        recording_principal: env.principal,
        actor: Some("worker-a".to_owned()),
        execution_id: None,
        session_id: Some("sess-6".to_owned()),
        thread_id: None,
        task_id: Some("task-6".to_owned()),
        workflow_operation_id: None,
        reason: Some("campaign-6".to_owned()),
        trace_id: None,
        span_id: None,
        parent_span_id: None,
        required_logs_root: initial_branch.logs_root,
        required_artifacts_root: initial_branch.artifacts_root,
        optional_links: vec!["https://example.invalid/opt-link".to_owned()],
    };
    let ctx_bytes = ctx.encode().unwrap();
    let ctx_ref = ObjectRef::from_encoded(&ctx_bytes).unwrap();
    env.store.clone().put_durable(ctx_ref, &ctx_bytes).unwrap();

    let mut req = CheckpointRequest::attached(CaptureMode::BlockCut, 10_000);
    req.provenance = ProvenanceBinding::Recorded {
        context_root: ctx_ref,
    };
    let published = coord
        .checkpoint(&mut vol, &mut producers, &mut boundary, &req, &[])
        .unwrap();

    let fresh_store = FaultyDirStore::new(&env.obj_dir, env.ws, Arc::clone(&env.failures));
    let gen_rec = env
        .control()
        .get_generation(published.generation_id)
        .unwrap();
    verify_generation(&fresh_store, gen_rec.descriptor).unwrap();

    // Corrupting the allocated extent object in DirectoryObjectStore must fail a fresh reader's
    // BlockRequest::Read rather than returning zeros.
    let desc_bytes = fresh_store.get_ref(gen_rec.descriptor).unwrap().unwrap();
    let desc = decode_generation_descriptor(&desc_bytes).unwrap();
    let vol_root =
        VolumeRoot::decode(&fresh_store.get_ref(desc.volume_root()).unwrap().unwrap()).unwrap();
    let map = VolumeExtentMap::from_root(vol_root).unwrap();
    let extent_ref = map
        .extent(&fresh_store, 0)
        .unwrap()
        .expect("extent 0 must exist");
    let extent_path = dir_object_path(&env.obj_dir, env.ws, extent_ref);
    assert!(
        extent_path.exists(),
        "extent object file must exist on disk"
    );
    let original_extent_bytes = std::fs::read(&extent_path).unwrap();
    std::fs::write(&extent_path, b"corrupt-extent").unwrap();

    drop(vol);
    let mut vol_b = env.reattach_fresh_worker("worker-b", 230);
    assert!(
        vol_b
            .dispatch(BlockRequest::Read {
                offset: 0,
                length: 4096,
            })
            .is_err(),
        "corrupt allocated extent must fail read instead of returning zeros"
    );

    // Restore the valid extent object before corrupting the Generation descriptor so the two
    // corruption checks are isolated.
    std::fs::write(&extent_path, &original_extent_bytes).unwrap();
    let desc_path = dir_object_path(&env.obj_dir, env.ws, gen_rec.descriptor);
    assert!(desc_path.exists(), "descriptor file must exist on disk");
    std::fs::write(&desc_path, b"corrupt-descriptor").unwrap();
    assert!(verify_generation(&fresh_store, gen_rec.descriptor).is_err());
}

// Campaign 7 (RFC-002 16.2):
// Capacity exhaustion (dirty limit) and unavailable authority fail safely without dirty eviction
// or weakened acknowledgement, and recover cleanly on a fresh worker with empty cache.
#[test]
fn campaign_capacity_exhaustion_and_backend_outages_preserve_recoverable_state() {
    let mut env = CampaignEnv::new(140);
    let mut vol = env.open_volume("worker-a", EXTENT_BYTES as usize);

    vol.dispatch(BlockRequest::Write {
        offset: 0,
        data: &[0xC1; 4096],
        fua: false,
    })
    .unwrap();
    let cap_err = vol
        .dispatch(BlockRequest::Write {
            offset: u64::from(EXTENT_BYTES),
            data: &[0xC2; 4096],
            fua: false,
        })
        .expect_err("dirty capacity exhaustion must fail");
    assert!(matches!(cap_err, BlockError::DirtyCapacityExceeded));
    assert_eq!(
        vol.dispatch(BlockRequest::Read {
            offset: 0,
            length: 4096,
        })
        .unwrap(),
        BlockResponse::Read(vec![0xC1; 4096])
    );

    // Unavailable authority during FLUSH must fail without acknowledging durability and keep
    // extent 0 dirty and recoverable once authority returns.
    env.failures.arm(FailurePoint::AuthorityBeforeCommit);
    let _auth_err = vol
        .dispatch(BlockRequest::Flush)
        .expect_err("unavailable authority must fail flush");

    // Retry once authority is back -> flush completes and fresh worker recovers [0xC1; 4096].
    vol.flush().unwrap();
    assert_eq!(vol.dirty_extent_count(), 0);
    drop(vol);
    let _ = std::fs::remove_dir_all(env.dir.0.join("barrier-worker-a"));

    let mut vol_b = env.reattach_fresh_worker("worker-b", 240);
    assert_eq!(
        vol_b
            .dispatch(BlockRequest::Read {
                offset: 0,
                length: 4096,
            })
            .unwrap(),
        BlockResponse::Read(vec![0xC1; 4096])
    );
}

#[test]
#[ignore = "measures partial writes with a Persistent Disk-backed object cache"]
fn partial_extent_cache_comparison() {
    use std::time::Instant;
    use versionfs_sdk::object_cache::{CachedMapStore, WorkspaceObjectCache};

    fn cached_store(
        object_dir: &Path,
        cache_name: &str,
        ws: WorkspaceId,
        failures: Arc<OneShotFailures>,
    ) -> CachedMapStore<FaultyDirStore> {
        let backing = FaultyDirStore::new(object_dir, ws, failures);
        let cache = WorkspaceObjectCache::open(
            object_dir.parent().unwrap().join(cache_name),
            ws,
            backing.proof_scope(),
            4 * 1024 * 1024,
        )
        .unwrap();
        CachedMapStore::new(backing, cache).unwrap()
    }

    const SAMPLES: usize = 10;
    const SECTOR: usize = 4096;
    const EXTENT: usize = EXTENT_BYTES as usize;
    let original = vec![0x61; EXTENT];
    let patch = [0x72; SECTOR];
    let mut expected = original.clone();
    expected[SECTOR..2 * SECTOR].copy_from_slice(&patch);

    for sample in 0..SAMPLES {
        for warm in [sample % 2 == 1, sample % 2 == 0] {
            let mut env =
                CampaignEnv::with_store(93, 4 * EXTENT_BYTES as u64, |dir, ws, errors| {
                    cached_store(dir, "cache-initial", ws, errors)
                });
            let mut seed = env.open_volume_with_store(
                "cache-initial",
                4 * EXTENT,
                cached_store(
                    &env.obj_dir,
                    "cache-seed",
                    env.ws,
                    Arc::clone(&env.failures),
                ),
            );
            seed.dispatch(BlockRequest::Write {
                offset: 0,
                data: &original,
                fua: true,
            })
            .unwrap();
            drop(seed);

            let store = cached_store(
                &env.obj_dir,
                "cache-measurement",
                env.ws,
                Arc::clone(&env.failures),
            );
            let gets = Arc::clone(&store.backing().typed_gets);
            let mut worker = env.reattach_with_store("cache-measurement", 220, store);
            if warm {
                assert_eq!(
                    worker
                        .dispatch(BlockRequest::Read {
                            offset: 0,
                            length: u64::from(EXTENT_BYTES),
                        })
                        .unwrap(),
                    BlockResponse::Read(original.clone()),
                );
            }
            let before = gets.load(Ordering::Relaxed);
            let started = Instant::now();
            let result = worker.dispatch(BlockRequest::Write {
                offset: SECTOR as u64,
                data: &patch,
                fua: false,
            });
            let write_us = started.elapsed().as_micros();
            assert_eq!(result.unwrap(), BlockResponse::Written(SECTOR));
            let backing_gets = gets.load(Ordering::Relaxed) - before;
            if warm {
                assert_eq!(backing_gets, 0);
            } else {
                assert!(backing_gets > 0);
            }
            let started = Instant::now();
            worker.dispatch(BlockRequest::Flush).unwrap();
            let flush_us = started.elapsed().as_micros();
            drop(worker);

            let store = cached_store(
                &env.obj_dir,
                "cache-verification",
                env.ws,
                Arc::clone(&env.failures),
            );
            let mut replacement = env.reattach_with_store("cache-verification", 230, store);
            assert_eq!(
                replacement
                    .dispatch(BlockRequest::Read {
                        offset: 0,
                        length: u64::from(EXTENT_BYTES),
                    })
                    .unwrap(),
                BlockResponse::Read(expected.clone()),
            );
            let state = if warm { "warm" } else { "cold" };
            eprintln!(
                "{state} sample {}: {write_us} us write, {flush_us} us flush, {backing_gets} backing GETs",
                sample + 1
            );
        }
    }
}

#[test]
#[ignore = "measures native log and mark-only report scale on Persistent Disk"]
fn native_log_and_report_scale() {
    let batch_sizes: &[u64] = match std::env::var("VERSIONFS_DIRECTORY_LOG_BATCH_SIZE").as_deref() {
        Err(std::env::VarError::NotPresent) => &[1000, 100],
        Ok("1") => &[1],
        _ => panic!("unset VERSIONFS_DIRECTORY_LOG_BATCH_SIZE or set it to 1"),
    };
    for &batch_size in batch_sizes {
        let env = CampaignEnv::new(92);
        exercise_native_log_and_report_scale(
            batch_size,
            &env,
            || FaultyDirStore::new(&env.obj_dir, env.ws, Arc::clone(&env.failures)),
            &env.store.inner,
            env.store.rt.handle(),
            batch_size != 1,
        );
    }
}

#[test]
#[ignore = "measures native logs and mark-only reporting against a dedicated real S3 test bucket"]
fn native_log_and_report_scale_on_s3() {
    let batch_size = match std::env::var("VERSIONFS_S3_LOG_BATCH_SIZE").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("1000") => 1000,
        Ok("100") => 100,
        Ok("1") => 1,
        _ => panic!("set VERSIONFS_S3_LOG_BATCH_SIZE to 1, 100, or 1000"),
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let backend = Arc::new(
        versionfs_service::object_store::S3ObjectStore::connect(real_s3_test_config()).unwrap(),
    );
    let adapter =
        |ws| BlockingS3MapObjectStore::new(Arc::clone(&backend), ws, runtime.handle().clone());
    let env = CampaignEnv::with_store(86, 4 * u64::from(EXTENT_BYTES), |_, ws, _| adapter(ws));
    exercise_native_log_and_report_scale(
        batch_size,
        &env,
        || adapter(env.ws),
        &backend,
        runtime.handle(),
        true,
    );
}

fn exercise_native_log_and_report_scale<M, O>(
    batch_size: u64,
    env: &CampaignEnv<M>,
    make_store: impl Fn() -> M,
    inventory_store: &Arc<O>,
    runtime: &tokio::runtime::Handle,
    report_enabled: bool,
) where
    M: DurableObjectStore,
    O: ObjectStore + Send + Sync + 'static,
{
    use std::time::Instant;
    use versionfs_core::{
        gc::{GcReportBudget, GcReportCompleteness},
        identity::LogId,
    };
    use versionfs_sdk::{
        artifacts::{read_attachment_object, store_durable_artifact_payload},
        logs::{LogClient, LogError, NativeWriteContext, read_log_from_root},
    };
    use versionfs_service::gc_report::run_mark_only_report;

    const RECORDS: u64 = 100_000;
    const NAME: &str = "events";

    fn record(seq: u64) -> Vec<u8> {
        let mut bytes = vec![0x41; 1024];
        bytes[..8].copy_from_slice(&seq.to_le_bytes());
        bytes
    }

    let ctrl = env.control();
    let worker = env.open_volume_with_store("log-seed", 4 * EXTENT_BYTES as usize, make_store());
    let ctx = NativeWriteContext {
        branch_id: env.branch_id,
        grant: env.grant,
        attachment_id: env.attachment_id,
        volume_epoch: worker.volume_epoch(),
    };
    drop(worker);
    let mut store = make_store();
    let logs = LogClient::new();
    let mut next = 0_u64;
    let mut id = || {
        next += 1;
        let mut bytes = [0u8; 16];
        bytes[0] = 254;
        bytes[8..].copy_from_slice(&next.to_le_bytes());
        bytes
    };
    let (stream, _) = logs
        .create_log(
            &mut store,
            &ctrl,
            ctx,
            OperationId::from_bytes(id()),
            ProtectionId::from_bytes(id()),
            NAME,
            LogId::from_bytes(id16(1)),
            || OperationId::from_bytes(id()),
        )
        .unwrap();
    let payload = b"first-batch attachment retained after live trim";
    let attachment = store_durable_artifact_payload(&mut store, payload).unwrap();
    let started = Instant::now();
    for batch in 0..RECORDS / batch_size {
        let first = batch * batch_size;
        let records = (first..first + batch_size).map(record).collect();
        let attachments = if batch == 0 {
            attachment.payload_refs.clone()
        } else {
            Vec::new()
        };
        let receipt = logs
            .append(
                &mut store,
                &ctrl,
                ctx,
                NAME,
                stream,
                first,
                OperationId::from_bytes(id()),
                ProtectionId::from_bytes(id()),
                records,
                attachments,
                || OperationId::from_bytes(id()),
            )
            .unwrap();
        assert_eq!(
            (receipt.start_seq, receipt.end_seq),
            (first, first + batch_size)
        );
        if receipt.end_seq.is_multiple_of(10_000) {
            eprintln!(
                "batch {batch_size}: appended {} of {RECORDS} records",
                receipt.end_seq
            );
        }
    }
    let append = started.elapsed();
    eprintln!(
        "batch {batch_size}: append completed in {:.3}s",
        append.as_secs_f64()
    );
    let live = ctrl.get_branch(env.branch_id).unwrap();

    let mut volume =
        env.open_volume_with_store("log-capture", 4 * EXTENT_BYTES as usize, make_store());
    let started = Instant::now();
    let cut = env
        .coordinator("log-capture")
        .checkpoint(
            &mut volume,
            &mut NoopProducerGate,
            &mut BlockCutOnlyBoundary,
            &CheckpointRequest::attached(CaptureMode::BlockCut, 1_700_000_000_001),
            &[],
        )
        .unwrap();
    let checkpoint = started.elapsed();
    eprintln!(
        "batch {batch_size}: checkpoint published in {:.3}s",
        checkpoint.as_secs_f64()
    );
    drop(volume);
    assert_eq!(cut.branch.logs_root, live.logs_root);

    let started = Instant::now();
    let fork = ctrl
        .create_branch(
            OperationId::from_bytes(id()),
            BranchId::from_bytes(id16(70)),
            "log-fork",
            cut.generation_id,
        )
        .unwrap();
    let fork_time = started.elapsed();
    assert_eq!(fork.logs_root, cut.branch.logs_root);
    let trim_seq = RECORDS / 2;
    let started = Instant::now();
    let (trimmed, trimmed_branch) = logs
        .trim_log(
            &mut store,
            &ctrl,
            ctx,
            NAME,
            stream,
            trim_seq,
            OperationId::from_bytes(id()),
            ProtectionId::from_bytes(id()),
            || OperationId::from_bytes(id()),
        )
        .unwrap();
    let trim = started.elapsed();
    eprintln!(
        "batch {batch_size}: live trim completed in {:.3}s",
        trim.as_secs_f64()
    );
    assert_eq!((trimmed.first_seq, trimmed.next_seq), (trim_seq, RECORDS));
    assert!(matches!(
        read_log_from_root(&store, trimmed_branch.logs_root, NAME, 0, 1),
        Err(LogError::CursorExpired { first_seq, .. }) if first_seq == trim_seq
    ));

    let started = Instant::now();
    let reader = make_store();
    let mut seq = 0;
    while seq < RECORDS {
        let (view, batches) = read_log_from_root(&reader, fork.logs_root, NAME, seq, 8).unwrap();
        assert_eq!((view.first_seq, view.next_seq), (0, RECORDS));
        assert!(!batches.is_empty());
        for batch in batches {
            assert_eq!(batch.first_seq, seq);
            if seq == 0 {
                assert_eq!(batch.attachments, attachment.payload_refs);
                assert_eq!(
                    read_attachment_object(&reader, batch.attachments[0]).unwrap(),
                    payload
                );
            }
            for bytes in batch.records {
                assert_eq!(bytes, record(seq));
                seq += 1;
                if seq.is_multiple_of(10_000) {
                    eprintln!("batch {batch_size}: verified {seq} of {RECORDS} records");
                }
            }
            assert_eq!(batch.end_seq, seq);
        }
    }
    assert_eq!(seq, RECORDS);
    let verify = started.elapsed();
    if !report_enabled {
        eprintln!(
            "batch {batch_size}: append {:.3}s, checkpoint {:.3}s, fork {:.3}s, trim {:.3}s, verify {:.3}s",
            append.as_secs_f64(),
            checkpoint.as_secs_f64(),
            fork_time.as_secs_f64(),
            trim.as_secs_f64(),
            verify.as_secs_f64()
        );
        return;
    }

    let started = Instant::now();
    let summary = run_mark_only_report(
        &ctrl,
        &env.authority(),
        inventory_store,
        runtime,
        env.ws,
        OperationId::from_bytes(id()),
        GcReportBudget::default(),
    )
    .unwrap();
    let report = started.elapsed();
    match summary.completeness {
        GcReportCompleteness::Complete => {}
        GcReportCompleteness::Incomplete {
            missing_or_corrupt_objects: 0,
            uncertain_preparations: 0,
            budget_exhausted: true,
            missing_metadata: 0,
        } if batch_size == 1 => {
            eprintln!("batch 1: report candidate detail exceeded the configured budget");
        }
        other => panic!("unexpected mark-only report completeness: {other:?}"),
    }
    assert!(summary.marked_objects >= RECORDS / batch_size);
    assert!(summary.observed_objects >= summary.marked_objects);
    eprintln!(
        "batch {batch_size}: append {:.3}s, checkpoint {:.3}s, fork {:.3}s, trim {:.3}s, verify {:.3}s, report {:.3}s; {} marked, {} observed, {} encoded bytes",
        append.as_secs_f64(),
        checkpoint.as_secs_f64(),
        fork_time.as_secs_f64(),
        trim.as_secs_f64(),
        verify.as_secs_f64(),
        report.as_secs_f64(),
        summary.marked_objects,
        summary.observed_objects,
        summary.observed_bytes
    );
}

#[test]
#[ignore = "measures Generation history and branch fan-out on Persistent Disk"]
fn generation_history_and_fanout() {
    use std::time::Instant;

    const SECTOR: usize = 4096;
    let env = CampaignEnv::new(91);
    let ctrl = env.control();
    let mut source = env.open_volume("history-source", 4 * EXTENT_BYTES as usize);
    source
        .dispatch(BlockRequest::Write {
            offset: 0,
            data: &[0x61; SECTOR],
            fua: true,
        })
        .unwrap();
    let source_root = source.live_roots().volume;
    let mut coord = env.coordinator("history-source");
    let mut parent = ctrl.get_branch(env.branch_id).unwrap().head;
    let original = parent;
    let mut history = 0;
    let mut forks = Vec::new();
    let mut id_counter = 0_u64;
    let mut id = || {
        id_counter += 1;
        let mut bytes = [0; 16];
        bytes[0] = 253;
        bytes[8..].copy_from_slice(&id_counter.to_le_bytes());
        bytes
    };
    for (target, fanout) in [(10, 1), (100, 10), (1000, 100)] {
        let count = target - history;
        let mut checkpoint_times = Vec::with_capacity(count);
        for step in history..target {
            let started = Instant::now();
            let cut = coord
                .checkpoint(
                    &mut source,
                    &mut NoopProducerGate,
                    &mut BlockCutOnlyBoundary,
                    &CheckpointRequest::attached(CaptureMode::BlockCut, step as u64 + 1000),
                    &[],
                )
                .unwrap();
            checkpoint_times.push(started.elapsed().as_micros());
            assert_eq!(cut.branch.volume_root, source_root);
            let record = ctrl.get_generation(cut.generation_id).unwrap();
            let bytes = env.store.get_ref(record.descriptor).unwrap().unwrap();
            let descriptor = decode_generation_descriptor(&bytes).unwrap();
            assert_eq!(descriptor.parent_generation_id(), Some(parent));
            parent = cut.generation_id;
        }
        history = target;
        checkpoint_times.sort_unstable();
        let before_gets = env.store.typed_gets.load(Ordering::Relaxed);
        let started = Instant::now();
        for index in 0..fanout {
            let fork = ctrl
                .create_branch(
                    OperationId::from_bytes(id()),
                    BranchId::from_bytes(id()),
                    &format!("history-{target}-{index}"),
                    parent,
                )
                .unwrap();
            assert_eq!(fork.volume_root, source_root);
            forks.push(fork);
        }
        let fork_us = started.elapsed().as_micros();
        let gets = env.store.typed_gets.load(Ordering::Relaxed) - before_gets;
        assert_eq!(gets, 0);
        eprintln!(
            "{target} checkpoints, {fanout} new forks: {count} checkpoint samples, median {} us, min {} us, max {} us; fork batch {fork_us} us, {gets} backing GETs",
            checkpoint_times[count / 2],
            checkpoint_times[0],
            checkpoint_times[count - 1]
        );
    }
    drop(source);
    drop(coord);

    let verify_sector = |root, byte| {
        let encoded = env.store.get_ref(root).unwrap().unwrap();
        let map = VolumeExtentMap::from_root(VolumeRoot::decode(&encoded).unwrap()).unwrap();
        let data = map.read_range(&env.store, 0, SECTOR as u64).unwrap();
        assert_eq!(data, vec![byte; SECTOR]);
    };

    let started = Instant::now();
    let mut roots = Vec::new();
    let mut last_worker = None;
    for (index, fork) in forks.iter().enumerate() {
        let attachment = AttachmentId::from_bytes(id());
        let grant = ctrl
            .acquire_writer(
                OperationId::from_bytes(id()),
                fork.branch_id,
                fork.revision,
                fork.writer_epoch,
            )
            .unwrap();
        ctrl.attach_volume(
            OperationId::from_bytes(id()),
            fork.branch_id,
            fork.revision,
            grant,
            attachment,
            ProtectionId::from_bytes(id()),
        )
        .unwrap();
        let journal =
            FileBarrierJournal::open(env.dir.0.join(format!("history-fork-{index}"))).unwrap();
        let mut worker = DurableVolume::open(
            env.store.clone(),
            env.control(),
            journal,
            fork.branch_id,
            grant,
            attachment,
            4 * EXTENT_BYTES as usize,
        )
        .unwrap();
        let byte = u8::try_from(index + 128).unwrap();
        worker
            .dispatch(BlockRequest::Write {
                offset: 0,
                data: &[byte; SECTOR],
                fua: true,
            })
            .unwrap();
        roots.push((worker.live_roots().volume, byte));
        if index + 1 == forks.len() {
            last_worker = Some(worker);
        }
    }
    let write_us = started.elapsed().as_micros();
    for (root, byte) in roots {
        verify_sector(root, byte);
    }
    verify_sector(ctrl.get_branch(env.branch_id).unwrap().volume_root, 0x61);

    let mut last_worker = last_worker.unwrap();
    let cut = env
        .coordinator("history-promote")
        .checkpoint(
            &mut last_worker,
            &mut NoopProducerGate,
            &mut BlockCutOnlyBoundary,
            &CheckpointRequest::attached(CaptureMode::BlockCut, 3000),
            &[],
        )
        .unwrap();
    drop(last_worker);
    let main = ctrl.get_branch(env.branch_id).unwrap();
    let started = Instant::now();
    let promoted = ctrl
        .promote(
            OperationId::from_bytes(id()),
            cut.branch.branch_id,
            cut.branch.revision,
            main.branch_id,
            main.revision,
            env.grant,
            false,
        )
        .unwrap();
    let promote_us = started.elapsed().as_micros();
    assert_eq!(promoted.head, cut.generation_id);
    verify_sector(
        promoted.volume_root,
        u8::try_from(forks.len() - 1 + 128).unwrap(),
    );

    let grant = ctrl
        .acquire_writer(
            OperationId::from_bytes(id()),
            main.branch_id,
            promoted.revision,
            promoted.writer_epoch,
        )
        .unwrap();
    let started = Instant::now();
    let reset = ctrl
        .move_head(
            OperationId::from_bytes(id()),
            main.branch_id,
            promoted.revision,
            original,
            grant,
            false,
        )
        .unwrap();
    let reset_us = started.elapsed().as_micros();
    assert_eq!(reset.head, original);
    verify_sector(reset.volume_root, 0);
    assert_eq!(ctrl.get_generation(parent).unwrap().generation_id, parent);
    eprintln!(
        "{} independent fork attaches and FUA writes: {write_us} us; promote {promote_us} us; reset {reset_us} us",
        forks.len()
    );
}

#[test]
#[ignore = "measures checkpoint reads and full-image export on Persistent Disk"]
fn checkpoint_recovery_working_set_and_export() {
    use std::{
        io::{Read, Write},
        time::Instant,
    };
    use versionfs_sdk::object_cache::{CachedMapStore, WorkspaceObjectCache};

    const MIB: u64 = 1 << 20;
    const CAPACITY: u64 = 64 * MIB;
    const EXTENT: u64 = EXTENT_BYTES as u64;
    const SECTOR: u64 = 4096;

    fn extent_payload(index: u64, data: &mut [u8]) {
        if index.is_multiple_of(4) {
            data.fill(0x5a);
            data[..8].copy_from_slice(&index.to_le_bytes());
        } else {
            data.fill(0);
        }
    }

    let env = CampaignEnv::new_with_capacity(90, CAPACITY);
    let mut worker = env.open_volume("export-seed", 8 * MIB as usize);
    let mut extent = vec![0; EXTENT as usize];
    for (number, index) in (0..CAPACITY / EXTENT).step_by(4).enumerate() {
        extent_payload(index, &mut extent);
        worker
            .dispatch(BlockRequest::Write {
                offset: index * EXTENT,
                data: &extent,
                fua: false,
            })
            .unwrap();
        if (number + 1).is_multiple_of(64) {
            worker.dispatch(BlockRequest::Flush).unwrap();
        }
    }
    let cut = env
        .coordinator("export-seed")
        .checkpoint(
            &mut worker,
            &mut NoopProducerGate,
            &mut BlockCutOnlyBoundary,
            &CheckpointRequest::attached(CaptureMode::BlockCut, 1000),
            &[],
        )
        .unwrap();
    drop(worker);
    let ctrl = env.control();
    let generation = ctrl.get_generation(cut.generation_id).unwrap();
    let descriptor = env.store.get_ref(generation.descriptor).unwrap().unwrap();
    let descriptor = decode_generation_descriptor(&descriptor).unwrap();
    let root = descriptor.volume_root();
    assert_eq!(root, cut.branch.volume_root);

    let cached = |name| {
        let backing = FaultyDirStore::new(&env.obj_dir, env.ws, Arc::clone(&env.failures));
        let cache = WorkspaceObjectCache::open(
            env.dir.0.join(name),
            env.ws,
            backing.proof_scope(),
            32 * MIB,
        )
        .unwrap();
        CachedMapStore::new(backing, cache).unwrap()
    };
    let load_map = |store: &CachedMapStore<FaultyDirStore>| {
        let encoded = store.get_ref(root).unwrap().unwrap();
        VolumeExtentMap::from_root(VolumeRoot::decode(&encoded).unwrap()).unwrap()
    };
    let working = cached("recovery-working-cache");
    for state in ["cold", "primed"] {
        let gets_before = working.backing().typed_gets.load(Ordering::Relaxed);
        let started = Instant::now();
        let map = load_map(&working);
        let first = map.read_range(&working, 0, SECTOR).unwrap();
        let first_us = started.elapsed().as_micros();
        let first_gets = working.backing().typed_gets.load(Ordering::Relaxed) - gets_before;
        extent_payload(0, &mut extent);
        assert_eq!(first, extent[..SECTOR as usize]);
        let started = Instant::now();
        for index in (4..128).step_by(4) {
            let read = map.read_range(&working, index * EXTENT, SECTOR).unwrap();
            extent_payload(index, &mut extent);
            assert_eq!(read, extent[..SECTOR as usize]);
        }
        let remaining_us = started.elapsed().as_micros();
        let remaining_gets =
            working.backing().typed_gets.load(Ordering::Relaxed) - gets_before - first_gets;
        if state == "cold" {
            assert!(first_gets > 0 && remaining_gets > 0);
        } else {
            assert_eq!((first_gets, remaining_gets), (0, 0));
        }
        eprintln!(
            "{state}: first sector {first_us} us / {first_gets} backing GETs; remaining 31 sectors {remaining_us} us / {remaining_gets} backing GETs"
        );
    }

    let export_store = cached("recovery-export-cache");
    let path = env.dir.0.join("recovery.img");
    let mut output = std::fs::File::create(&path).unwrap();
    let started = Instant::now();
    let map = load_map(&export_store);
    for offset in (0..CAPACITY).step_by(MIB as usize) {
        output
            .write_all(&map.read_range(&export_store, offset, MIB).unwrap())
            .unwrap();
    }
    output.sync_all().unwrap();
    let export_us = started.elapsed().as_micros();
    let gets = export_store.backing().typed_gets.load(Ordering::Relaxed);
    assert!(gets >= 256);
    drop(output);

    let mut image = std::fs::File::open(path).unwrap();
    assert_eq!(image.metadata().unwrap().len(), CAPACITY);
    let mut actual = vec![0; EXTENT as usize];
    for index in 0..CAPACITY / EXTENT {
        image.read_exact(&mut actual).unwrap();
        extent_payload(index, &mut extent);
        assert!(actual == extent, "image differs at extent {index}");
    }
    eprintln!("64 MiB full export and sync: {export_us} us / {gets} backing GETs");
}

#[test]
#[ignore = "measures retained metadata outcomes for mixed workloads on Persistent Disk"]
fn authority_outcomes_survive_lifetime_growth() {
    use std::{num::NonZeroUsize, time::Instant};
    use versionfs_core::{identity::LogId, metadata::MetadataAuthority};
    use versionfs_sdk::{
        barrier::{BarrierIds, BarrierJournal, PendingBarrier},
        logs::{LogClient, NativeWriteContext},
    };

    struct TrackingJournal {
        journal: FileBarrierJournal,
        finished: Arc<Mutex<Vec<OperationId>>>,
    }

    impl BarrierJournal for TrackingJournal {
        fn reserve_barrier_ids(&mut self) -> Result<BarrierIds, String> {
            self.journal.reserve_barrier_ids()
        }

        fn reserve_operation_id(&mut self) -> Result<OperationId, String> {
            self.journal.reserve_operation_id()
        }

        fn load_pending(&mut self) -> Result<Option<PendingBarrier>, String> {
            self.journal.load_pending()
        }

        fn persist_pending(&mut self, barrier: &PendingBarrier) -> Result<(), String> {
            self.journal.persist_pending(barrier)
        }

        fn replace_pending(
            &mut self,
            expected: OperationId,
            replacement: &PendingBarrier,
        ) -> Result<(), String> {
            self.journal.replace_pending(expected, replacement)
        }

        fn finish_pending(&mut self, operation: OperationId) -> Result<(), String> {
            self.journal.finish_pending(operation)?;
            self.finished.lock().unwrap().push(operation);
            Ok(())
        }
    }

    fn logical_metadata(authority: &ToyKvMetadataAuthority) -> (usize, usize) {
        let snapshot = authority.snapshot().unwrap();
        let mut cursor = None;
        let mut records = 0;
        let mut bytes = 0;
        loop {
            let page = authority
                .scan_prefix(
                    &snapshot,
                    b"",
                    cursor.as_ref(),
                    NonZeroUsize::new(256).unwrap(),
                )
                .unwrap();
            records += page.entries.len();
            bytes += page
                .entries
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>();
            cursor = page.next_cursor;
            if cursor.is_none() {
                return (records, bytes);
            }
        }
    }

    const CYCLES: u64 = 1000;
    let mut env = CampaignEnv::new(85);
    let mut ctx = NativeWriteContext {
        branch_id: env.branch_id,
        grant: env.grant,
        attachment_id: env.attachment_id,
        volume_epoch: 0,
    };
    let ctrl = env.control();
    let mut store = env.store.clone();
    let finished = Arc::new(Mutex::new(Vec::new()));
    let journal = TrackingJournal {
        journal: FileBarrierJournal::open(env.dir.0.join("lifetime-barrier")).unwrap(),
        finished: Arc::clone(&finished),
    };
    let mut worker = DurableVolume::open(
        env.store.clone(),
        env.control(),
        journal,
        env.branch_id,
        env.grant,
        env.attachment_id,
        4 * EXTENT_BYTES as usize,
    )
    .unwrap();
    ctx.volume_epoch = worker.volume_epoch();
    let attachment_protection = ctrl
        .get_branch(env.branch_id)
        .unwrap()
        .attachment
        .unwrap()
        .protection_id;
    let mut sequence = 0_u64;
    let mut next_id = || {
        sequence += 1;
        let mut bytes = [0; 16];
        bytes[0] = 251;
        bytes[8..].copy_from_slice(&sequence.to_le_bytes());
        bytes
    };
    let logs = LogClient::new();
    let (stream, _) = logs
        .create_log(
            &mut store,
            &ctrl,
            ctx,
            OperationId::from_bytes(next_id()),
            ProtectionId::from_bytes(next_id()),
            "events",
            LogId::from_bytes(id16(1)),
            || OperationId::from_bytes(next_id()),
        )
        .unwrap();
    let mut operation_ids = Vec::new();
    let started = Instant::now();
    for cycle in 0..=CYCLES {
        if matches!(cycle, 0 | 100 | 500 | 1000) {
            let (records, bytes) = logical_metadata(&env.authority());
            eprintln!(
                "{cycle} cycles: {records} metadata records, {bytes} logical key/value bytes, {:.3}s elapsed",
                started.elapsed().as_secs_f64()
            );
        }
        if cycle == CYCLES {
            break;
        }
        env.clock.advance_nanos(1_000_000);
        let writer_op = OperationId::from_bytes(next_id());
        ctx.grant = ctrl.renew_writer(writer_op, ctx.grant).unwrap();
        let attachment_op = OperationId::from_bytes(next_id());
        ctrl.renew_attachment_base(
            attachment_op,
            ctx.branch_id,
            ctx.attachment_id,
            ctx.volume_epoch,
            attachment_protection,
            ctx.grant,
        )
        .unwrap();
        let mut data = [0x51; 4096];
        data[..8].copy_from_slice(&cycle.to_le_bytes());
        worker
            .dispatch(BlockRequest::Write {
                offset: 0,
                data: &data,
                fua: true,
            })
            .unwrap();
        let append_op = OperationId::from_bytes(next_id());
        let receipt = logs
            .append(
                &mut store,
                &ctrl,
                ctx,
                "events",
                stream,
                cycle,
                append_op,
                ProtectionId::from_bytes(next_id()),
                vec![cycle.to_le_bytes().to_vec()],
                vec![],
                || OperationId::from_bytes(next_id()),
            )
            .unwrap();
        assert_eq!((receipt.start_seq, receipt.end_seq), (cycle, cycle + 1));
        operation_ids.extend([writer_op, attachment_op, append_op]);
    }
    assert_eq!(worker.committed_barriers(), CYCLES);
    assert_eq!(finished.lock().unwrap().len() as u64, CYCLES);
    operation_ids.extend(finished.lock().unwrap().iter().copied());
    let outcomes: Vec<_> = operation_ids
        .iter()
        .map(|&id| {
            let outcome = ctrl.get_operation(id).unwrap();
            assert!(matches!(outcome, OperationState::Committed(_)));
            (id, outcome)
        })
        .collect();
    drop(worker);
    drop(ctrl);

    env.clock.advance_nanos(86_400_000_000_000);
    let restarted = Instant::now();
    env.restart_authority(249);
    let authority_reopen = restarted.elapsed();
    let ctrl = env.control();
    let verify_started = Instant::now();
    for (id, expected) in outcomes {
        assert_eq!(ctrl.get_operation(id).unwrap(), expected);
    }
    eprintln!(
        "{} exact outcomes verified after WAL reopen and a one-day clock advance; reopen {:.3}s, verify {:.3}s",
        operation_ids.len(),
        authority_reopen.as_secs_f64(),
        verify_started.elapsed().as_secs_f64(),
    );
}

fn real_s3_test_config() -> versionfs_service::object_store::S3ObjectStoreConfig {
    let bucket = std::env::var("VERSIONFS_S3_CONFORMANCE_BUCKET").unwrap();
    let prefix = std::env::var("VERSIONFS_S3_CONFORMANCE_PREFIX").unwrap();
    assert!(
        bucket.starts_with("versionfs-test-"),
        "requires a disposable test bucket"
    );
    assert!(
        prefix.starts_with("versionfs-conformance/"),
        "requires a conformance prefix"
    );
    for (name, _) in std::env::vars_os() {
        if let Some(name) = name.to_str() {
            assert!(
                !matches!(
                    name.to_ascii_lowercase().as_str(),
                    "aws_endpoint"
                        | "aws_endpoint_url"
                        | "aws_endpoint_url_s3"
                        | "versionfs_s3_emulator_endpoint"
                ),
                "unset {name} for real S3"
            );
        }
    }
    versionfs_service::object_store::S3ObjectStoreConfig::new(bucket, prefix)
}

use versionfs_service::object_store::BlockingS3MapObjectStore;

struct InterruptUpload {
    inner: BlockingS3MapObjectStore,
    arm: Arc<std::sync::atomic::AtomicBool>,
    offline: PathBuf,
}

impl MapObjectStore for InterruptUpload {
    fn proof_scope(&self) -> ObjectStoreScopeId {
        self.inner.proof_scope()
    }

    fn get(&self, id: ObjectId) -> Result<Option<Vec<u8>>, String> {
        self.inner.get(id)
    }

    fn get_ref(&self, reference: ObjectRef) -> Result<Option<Vec<u8>>, String> {
        self.inner.get_ref(reference)
    }

    fn put(&mut self, id: ObjectId, encoded: Vec<u8>) -> Result<(), String> {
        self.inner.put(id, encoded)
    }
}

impl DurableObjectStore for InterruptUpload {
    fn put_durable(&mut self, reference: ObjectRef, encoded: &[u8]) -> Result<(), String> {
        if self.arm.swap(false, Ordering::Relaxed) {
            std::fs::write(&self.offline, b"interrupt upload transport")
                .expect("signal the test tunnel to cut the connection");
        }
        self.inner.put_durable(reference, encoded)
    }
}

type OutageWorker =
    DurableVolume<InterruptUpload, WorkspaceControl<ToyKvMetadataAuthority>, FileBarrierJournal>;

enum OutageIo<'a> {
    Sdk(&'a Mutex<OutageWorker>),
    #[cfg(all(target_os = "linux", feature = "ublk-qualification"))]
    Kernel {
        device: &'a Path,
        directory: &'a Path,
    },
}

#[derive(Debug)]
enum OutageIoError {
    Sdk(BlockError),
    #[cfg(all(target_os = "linux", feature = "ublk-qualification"))]
    Kernel(std::process::Output),
}

impl OutageIo<'_> {
    fn write(&self, offset: u64, data: &[u8]) -> Result<(), OutageIoError> {
        match self {
            Self::Sdk(worker) => worker
                .lock()
                .unwrap()
                .dispatch(BlockRequest::Write {
                    offset,
                    data,
                    fua: false,
                })
                .map(|_| ())
                .map_err(OutageIoError::Sdk),
            #[cfg(all(target_os = "linux", feature = "ublk-qualification"))]
            Self::Kernel { device, directory } => {
                let input = directory.join("outage-sector");
                std::fs::write(&input, data).unwrap();
                let sector = offset / 4096;
                outage_dd(
                    device,
                    &[
                        format!("if={}", input.display()),
                        "count=1".into(),
                        format!("seek={sector}"),
                    ],
                )
            }
        }
    }

    fn flush(&self) -> Result<(), OutageIoError> {
        match self {
            Self::Sdk(worker) => worker
                .lock()
                .unwrap()
                .dispatch(BlockRequest::Flush)
                .map(|_| ())
                .map_err(OutageIoError::Sdk),
            #[cfg(all(target_os = "linux", feature = "ublk-qualification"))]
            Self::Kernel { device, .. } => outage_dd(
                device,
                &[
                    "if=/dev/null".into(),
                    "count=0".into(),
                    "conv=fdatasync".into(),
                ],
            ),
        }
    }
}

#[cfg(all(target_os = "linux", feature = "ublk-qualification"))]
fn outage_dd(device: &Path, args: &[String]) -> Result<(), OutageIoError> {
    let output = std::process::Command::new("timeout")
        .args(["--kill-after=5s", "200s", "dd", "bs=4096", "oflag=direct"])
        .arg(format!("of={}", device.display()))
        .args(args)
        .env("LC_ALL", "C")
        .output()
        .expect("run coreutils timeout and dd");
    if output.status.success() {
        Ok(())
    } else {
        Err(OutageIoError::Kernel(output))
    }
}

#[cfg(all(target_os = "linux", feature = "ublk-qualification"))]
fn assert_kernel_io_error(output: &std::process::Output, operation: &str) {
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{diagnostic}");
    assert!(
        diagnostic.contains(operation) && diagnostic.contains("Input/output error"),
        "{diagnostic}"
    );
}

#[test]
#[ignore = "requires real Amazon S3 and scripts/s3-transport-gate.py"]
fn s3_transport_outage_preserves_and_retries_the_pending_barrier() {
    exercise_s3_transport_outage(false);
}

#[cfg(all(target_os = "linux", feature = "ublk-qualification"))]
#[test]
#[ignore = "requires privileged ublk, real Amazon S3, and scripts/s3-transport-gate.py --kernel"]
fn ublk_s3_transport_outage_preserves_and_retries_the_pending_barrier() {
    exercise_s3_transport_outage(true);
}

fn exercise_s3_transport_outage(use_kernel: bool) {
    use sha2::{Digest, Sha256};
    use std::{fs, sync::atomic::AtomicBool, time::Instant};
    use versionfs_service::object_store::S3ObjectStore;

    let gate = PathBuf::from(
        std::env::var_os("VERSIONFS_TEST_S3_GATE_DIRECTORY")
            .expect("launch this test through scripts/s3-transport-gate.py"),
    );
    let offline = gate.join("offline");
    let interrupted = gate.join("interrupted");
    assert!(
        !offline.exists() && !interrupted.exists(),
        "requires a fresh tunnel"
    );

    let directory = TempDir::new();
    let digest = Sha256::digest(directory.0.as_os_str().as_encoded_bytes());
    let workspace = WorkspaceId::from_bytes(digest[..16].try_into().unwrap());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let new_store = || {
        BlockingS3MapObjectStore::new(
            Arc::new(S3ObjectStore::connect(real_s3_test_config()).unwrap()),
            workspace,
            runtime.handle().clone(),
        )
    };
    let arm = Arc::new(AtomicBool::new(false));
    let mut store = InterruptUpload {
        inner: new_store(),
        arm: Arc::clone(&arm),
        offline: offline.clone(),
    };
    let authority = Arc::new(
        ToyKvMetadataAuthority::open_with(
            directory.0.join("meta"),
            Arc::new(TestClock::new(1_000_000_000)),
            Arc::new(OneShotFailures::default()),
        )
        .unwrap(),
    );
    let owner =
        start_authority_owner(authority.as_ref(), OperationId::from_bytes(id16(250))).unwrap();
    let principal = PrincipalId::from_bytes(id16(91));
    let scope = store.proof_scope();
    let control =
        || WorkspaceControl::new(Arc::clone(&authority), workspace, scope, principal, owner);
    let branch_id = BranchId::from_bytes(id16(10));
    let attachment = AttachmentId::from_bytes(id16(15));
    let grant = initialize_campaign_volume(
        &mut store,
        &control(),
        branch_id,
        attachment,
        4 * u64::from(EXTENT_BYTES),
    );
    let before = control().get_branch(branch_id).unwrap();
    let journal = directory.0.join("barrier");
    let worker = Arc::new(Mutex::new(
        DurableVolume::open(
            store,
            control(),
            FileBarrierJournal::open(&journal).unwrap(),
            branch_id,
            grant,
            attachment,
            4 * EXTENT_BYTES as usize,
        )
        .unwrap(),
    ));

    let payload = vec![0x93; 4096];
    let exercise = |io: OutageIo<'_>| {
        io.write(0, &payload).expect("write the volatile sector");
        arm.store(true, Ordering::Relaxed);
        let started = Instant::now();
        let error = io
            .flush()
            .expect_err("no durable acknowledgement during transport outage");
        let outage_elapsed = started.elapsed();
        match error {
            OutageIoError::Sdk(BlockError::Barrier(message)) => {
                assert!(
                    message.starts_with("durable object-store write failed"),
                    "{message}"
                );
            }
            #[cfg(all(target_os = "linux", feature = "ublk-qualification"))]
            OutageIoError::Kernel(output) => assert_kernel_io_error(&output, "fdatasync"),
            other => panic!("unexpected flush error: {other:?}"),
        }
        assert!(
            interrupted.is_file(),
            "the tunnel must observe and cut the upload"
        );
        let pending_id = worker
            .lock()
            .unwrap()
            .pending_barrier_operation_id()
            .expect("retain the prepared barrier");
        assert!(matches!(
            control().get_operation(pending_id).unwrap(),
            OperationState::Preparing { .. }
        ));
        let during = control().get_branch(branch_id).unwrap();
        assert_eq!(during.volume_root, before.volume_root);
        assert_eq!(during.revision, before.revision);
        assert_eq!(worker.lock().unwrap().dirty_extent_count(), 1);
        match io
            .write(4096, &[0x22; 4096])
            .expect_err("later write must fail while barrier is unresolved")
        {
            OutageIoError::Sdk(BlockError::BarrierUnresolved) => {}
            #[cfg(all(target_os = "linux", feature = "ublk-qualification"))]
            OutageIoError::Kernel(output) => assert_kernel_io_error(&output, "writing"),
            other => panic!("unexpected later write error: {other:?}"),
        }
        fs::remove_file(&offline).unwrap();
        io.flush()
            .expect("retry the same barrier after restoring transport");
        (pending_id, outage_elapsed)
    };
    let (pending_id, outage_elapsed) = if use_kernel {
        #[cfg(all(target_os = "linux", feature = "ublk-qualification"))]
        {
            kernel_worker_loss::with_ublk_device(Arc::clone(&worker), |device| {
                exercise(OutageIo::Kernel {
                    device,
                    directory: &directory.0,
                })
            })
        }
        #[cfg(not(all(target_os = "linux", feature = "ublk-qualification")))]
        unreachable!("kernel qualification is disabled")
    } else {
        exercise(OutageIo::Sdk(&worker))
    };
    assert!(!worker.lock().unwrap().has_pending_barrier());
    assert!(matches!(
        control().get_operation(pending_id).unwrap(),
        OperationState::Committed(_)
    ));
    let after = control().get_branch(branch_id).unwrap();
    assert_eq!(after.revision, before.revision + 1);
    assert_ne!(after.volume_root, before.volume_root);
    assert_eq!(after.head, before.head);
    drop(worker);
    fs::remove_dir_all(&journal).unwrap();

    let mut replacement = DurableVolume::open(
        new_store(),
        control(),
        FileBarrierJournal::open(directory.0.join("fresh")).unwrap(),
        branch_id,
        grant,
        attachment,
        4 * EXTENT_BYTES as usize,
    )
    .unwrap();
    assert_eq!(
        replacement
            .dispatch(BlockRequest::Read {
                offset: 0,
                length: 4096
            })
            .unwrap(),
        BlockResponse::Read(payload),
    );
    eprintln!(
        "S3 transport interrupted for {:.3}s; recovered workspace {workspace}, barrier {pending_id}",
        outage_elapsed.as_secs_f64()
    );
}

#[cfg(all(target_os = "linux", feature = "ublk-qualification"))]
mod kernel_worker_loss {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::{
        fs,
        os::unix::{fs::FileTypeExt, process::ExitStatusExt},
        process::{Child, Command},
        sync::mpsc,
        thread,
        time::{Duration, Instant},
    };
    use versionfs_core::format::LOGICAL_SECTOR_BYTES;
    use versionfs_sdk::ublk::run_device;
    use versionfs_service::object_store::{BlockingS3MapObjectStore, S3ObjectStore};

    const CHILD_DIR: &str = "VERSIONFS_TEST_UBLK_WORKER_DIRECTORY";
    const SECTOR: u64 = LOGICAL_SECTOR_BYTES as u64;

    struct WorkerProcess(Child);

    impl Drop for WorkerProcess {
        fn drop(&mut self) {
            if matches!(self.0.try_wait(), Ok(None)) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }

    struct RecordNativeFua<D> {
        inner: D,
        marker: PathBuf,
    }

    impl<D: BlockDevice> BlockDevice for RecordNativeFua<D> {
        fn geometry(&self) -> VolumeGeometry {
            self.inner.geometry()
        }

        fn supports_fua(&self) -> bool {
            self.inner.supports_fua()
        }

        fn dispatch(&mut self, request: BlockRequest<'_>) -> Result<BlockResponse, BlockError> {
            let tagged = matches!(request, BlockRequest::Write { offset, fua: true, .. } if offset == 2 * SECTOR);
            let response = self.inner.dispatch(request)?;
            if tagged {
                // The marker is observed before killing the worker. Recovery uses the WAL and
                // objects.
                fs::write(&self.marker, b"native FUA completed").unwrap();
            }
            Ok(response)
        }
    }

    fn ublk_disks() -> Vec<PathBuf> {
        fs::read_dir("/sys/block")
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .filter(|name| {
                name.to_str()
                    .and_then(|name| name.strip_prefix("ublkb"))
                    .is_some_and(|suffix| suffix.parse::<u32>().is_ok())
            })
            .map(|name| Path::new("/dev").join(name))
            .collect()
    }

    pub(super) fn with_ublk_device<D: BlockDevice + Send + 'static, T>(
        worker: Arc<Mutex<D>>,
        exercise: impl FnOnce(&Path) -> T,
    ) -> T {
        assert!(
            Path::new("/dev/ublk-control").exists(),
            "load the ublk driver first"
        );
        assert!(ublk_disks().is_empty(), "requires exclusive ublk access");
        thread::scope(|scope| {
            let (shutdown, receiver) = mpsc::channel();
            let server =
                scope.spawn(move || run_device("versionfs-qualification", worker, receiver));
            let device = wait_for_ublk_disk(|| {
                assert!(!server.is_finished(), "worker exited during ublk startup")
            });
            let result = exercise(&device);
            shutdown.send(()).unwrap();
            server.join().unwrap().expect("stop the ublk device");
            result
        })
    }

    #[test]
    #[ignore = "formats a disposable ublk device and mounts ext4 on an exclusive privileged Linux host"]
    fn ublk_ext4_fsync_and_freeze_survive_fresh_worker_mount() {
        use versionfs_sdk::linux_fs::{format_ext4, mount_ext4, unmount_ext4};

        fn checked(program: &str, args: &[&std::ffi::OsStr]) {
            let output = Command::new(program).args(args).output().unwrap();
            assert!(
                output.status.success(),
                "{program} failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }

        struct Mount<'a> {
            path: &'a Path,
            mounted: bool,
            frozen: bool,
        }

        impl Drop for Mount<'_> {
            fn drop(&mut self) {
                if self.frozen {
                    let _ = Command::new("fsfreeze")
                        .arg("--unfreeze")
                        .arg(self.path)
                        .status();
                }
                if self.mounted {
                    let _ = unmount_ext4(self.path);
                }
            }
        }

        fn verify_durable_file(env: &CampaignEnv, root: ObjectRef, name: &str, expected: &[u8]) {
            use std::io::Write;

            const MIB: u64 = 1 << 20;
            let store =
                FaultyDirStore::new(&env.obj_dir, env.ws, Arc::new(OneShotFailures::default()));
            let encoded = store.get_ref(root).unwrap().unwrap();
            let map = VolumeExtentMap::from_root(VolumeRoot::decode(&encoded).unwrap()).unwrap();
            let image = env.dir.0.join(format!("{name}.ext4"));
            let mut file = fs::File::create(&image).unwrap();
            for offset in (0..64 * MIB).step_by(MIB as usize) {
                file.write_all(&map.read_range(&store, offset, MIB).unwrap())
                    .unwrap();
            }
            drop(file);
            // Replay only committed journal transactions, on the disposable image.
            checked(
                "e2fsck",
                &[
                    "-y".as_ref(),
                    "-E".as_ref(),
                    "journal_only".as_ref(),
                    image.as_os_str(),
                ],
            );
            let read = Command::new("debugfs")
                .args(["-R", &format!("cat /{name}")])
                .arg(&image)
                .output()
                .unwrap();
            assert!(read.status.success(), "debugfs failed for {name}");
            assert_eq!(read.stdout, expected, "file {name} at the durable cut");
        }

        // The external runner puts this test in a private mount namespace.
        let mut env = CampaignEnv::new_with_capacity(95, 64 * 1024 * 1024);
        let mount_point = env.dir.0.join("mount");
        let worker_journal = env.dir.0.join("barrier-ext4");
        fs::create_dir(&mount_point).unwrap();
        let fsync_payload = vec![0x71; 128 * 1024];
        let freeze_payload = vec![0x92; 96 * 1024];
        let initial = env.control().get_branch(env.branch_id).unwrap();

        with_ublk_device(
            Arc::new(Mutex::new(env.open_volume("ext4", 64 * 1024 * 1024))),
            |device| {
                format_ext4(device, true).expect("format only the disposable test volume");
                mount_ext4(device, &mount_point).unwrap();
                let mut mount = Mount {
                    path: &mount_point,
                    mounted: true,
                    frozen: false,
                };
                let synced_revision = {
                    use std::io::Write;
                    let before = env.control().get_branch(env.branch_id).unwrap();
                    let mut file = fs::File::create(mount_point.join("synced")).unwrap();
                    file.write_all(&fsync_payload).unwrap();
                    file.sync_all().expect("ext4 fsync through ublk");
                    let after = env.control().get_branch(env.branch_id).unwrap();
                    assert!(
                        after.revision > before.revision,
                        "fsync must advance durable live state"
                    );
                    assert_eq!(after.head, initial.head);
                    verify_durable_file(&env, after.volume_root, "synced", &fsync_payload);
                    after.revision
                };
                fs::write(mount_point.join("frozen"), &freeze_payload).unwrap();
                checked("fsfreeze", &["--freeze".as_ref(), mount_point.as_os_str()]);
                mount.frozen = true;
                let frozen = env.control().get_branch(env.branch_id).unwrap();
                assert!(
                    frozen.revision > synced_revision,
                    "freeze must persist the later filesystem writes"
                );
                assert_eq!(frozen.head, initial.head);
                verify_durable_file(&env, frozen.volume_root, "frozen", &freeze_payload);
                checked(
                    "fsfreeze",
                    &["--unfreeze".as_ref(), mount_point.as_os_str()],
                );
                mount.frozen = false;
                unmount_ext4(&mount_point)
                    .expect("cleanly unmount before stopping the first device");
                mount.mounted = false;
            },
        );

        let before_reopen = env.control().get_branch(env.branch_id).unwrap();
        assert_eq!(before_reopen.head, initial.head);
        fs::remove_dir_all(worker_journal).unwrap();
        let recovered = env.reattach_fresh_worker("ext4-replacement", 230);
        assert_eq!(recovered.revision(), before_reopen.revision);
        with_ublk_device(Arc::new(Mutex::new(recovered)), |device| {
            checked(
                "mount",
                &[
                    "-t".as_ref(),
                    "ext4".as_ref(),
                    "-o".as_ref(),
                    "ro,noload".as_ref(),
                    device.as_os_str(),
                    mount_point.as_os_str(),
                ],
            );
            let mut mount = Mount {
                path: &mount_point,
                mounted: true,
                frozen: false,
            };
            assert_eq!(fs::read(mount_point.join("synced")).unwrap(), fsync_payload);
            assert_eq!(
                fs::read(mount_point.join("frozen")).unwrap(),
                freeze_payload
            );
            unmount_ext4(&mount_point).unwrap();
            mount.mounted = false;
        });
    }

    #[test]
    #[ignore = "requires real ext4, ublk, and tracefs on a disposable privileged Linux host"]
    fn ublk_ext4_combined_preflush_and_fua_preserves_both_cuts() {
        use std::io::Write;
        use versionfs_sdk::linux_fs::{format_ext4, mount_ext4, unmount_ext4};

        const PAYLOAD_BYTE: u8 = 0x5b;

        #[derive(Clone, Copy)]
        struct Cut {
            revision: u64,
            root: ObjectRef,
        }

        enum ObservedIo {
            FileData {
                offset: u64,
                length: u64,
            },
            Flush {
                before: Cut,
                after: Cut,
            },
            Fua {
                offset: u64,
                data: Vec<u8>,
                before: Cut,
                after: Cut,
            },
        }

        type Worker = DurableVolume<
            FaultyDirStore,
            WorkspaceControl<ToyKvMetadataAuthority>,
            FileBarrierJournal,
        >;

        struct ObserveBarrier {
            volume: Worker,
            enabled: bool,
            events: Vec<ObservedIo>,
        }

        impl ObserveBarrier {
            fn cut(&self) -> Cut {
                Cut {
                    revision: self.volume.revision(),
                    root: self.volume.live_roots().volume,
                }
            }
        }

        impl BlockDevice for ObserveBarrier {
            fn geometry(&self) -> VolumeGeometry {
                self.volume.geometry()
            }

            fn supports_fua(&self) -> bool {
                self.volume.supports_fua()
            }

            fn dispatch(&mut self, request: BlockRequest<'_>) -> Result<BlockResponse, BlockError> {
                let before = self.cut();
                // Capture the inputs before dispatch and the new durable root before
                // returning success to the production ublk request handler.
                let observation = if self.enabled {
                    match &request {
                        BlockRequest::Write {
                            offset,
                            data,
                            fua: true,
                        } => Some(ObservedIo::Fua {
                            offset: *offset,
                            data: data.to_vec(),
                            before,
                            after: before,
                        }),
                        BlockRequest::Write {
                            offset,
                            data,
                            fua: false,
                        } if data.iter().all(|&byte| byte == PAYLOAD_BYTE) => {
                            Some(ObservedIo::FileData {
                                offset: *offset,
                                length: data.len() as u64,
                            })
                        }
                        BlockRequest::Flush => Some(ObservedIo::Flush {
                            before,
                            after: before,
                        }),
                        _ => None,
                    }
                } else {
                    None
                };
                let result = self.volume.dispatch(request)?;
                if let Some(mut observation) = observation {
                    if let ObservedIo::Flush { after, .. } | ObservedIo::Fua { after, .. } =
                        &mut observation
                    {
                        *after = self.cut();
                    }
                    self.events.push(observation);
                }
                Ok(result)
            }
        }

        struct BioTrace(PathBuf);

        impl Drop for BioTrace {
            fn drop(&mut self) {
                let _ = fs::write(self.0.join("tracing_on"), b"0");
                let _ = fs::write(self.0.join("events/block/block_bio_queue/enable"), b"0");
                let _ = fs::remove_dir(&self.0);
            }
        }

        let instance = Path::new("/sys/kernel/tracing/instances")
            .join(format!("versionfs-preflush-{}", std::process::id()));
        fs::create_dir(&instance).expect("mount tracefs and run on a privileged test host");
        let trace = BioTrace(instance);
        fs::write(trace.0.join("tracing_on"), b"0").unwrap();
        fs::write(trace.0.join("events/block/block_bio_queue/enable"), b"1").unwrap();

        let env = CampaignEnv::new_with_capacity(97, 64 * 1024 * 1024);
        let mount = env.dir.0.join("mount");
        fs::create_dir(&mount).unwrap();
        let worker = Arc::new(Mutex::new(ObserveBarrier {
            volume: env.open_volume("preflush", 64 * 1024 * 1024),
            enabled: false,
            events: Vec::new(),
        }));

        let device_number = with_ublk_device(Arc::clone(&worker), |device| {
            let sys_disk = Path::new("/sys/block").join(device.file_name().unwrap());
            let device_number = fs::read_to_string(sys_disk.join("dev"))
                .unwrap()
                .trim()
                .replace(':', ",");
            format_ext4(device, true).unwrap();
            mount_ext4(device, &mount).unwrap();
            let result = (|| -> std::io::Result<_> {
                fs::File::open(&mount)?.sync_all()?;
                worker.lock().unwrap().enabled = true;
                fs::write(trace.0.join("tracing_on"), b"1")?;
                let mut file = fs::File::create(mount.join("ordered"))?;
                file.write_all(&vec![PAYLOAD_BYTE; 128 * 1024])?;
                file.sync_all()
            })();
            let stopped = fs::write(trace.0.join("tracing_on"), b"0");
            worker.lock().unwrap().enabled = false;
            unmount_ext4(&mount).unwrap();
            stopped.unwrap();
            result.expect("ext4 fsync through ublk");
            device_number
        });
        let records = fs::read_to_string(trace.0.join("trace")).unwrap();
        let combined = records
            .lines()
            .filter_map(|line| {
                let (_, fields) = line.split_once("block_bio_queue:")?;
                let mut fields = fields.split_whitespace();
                let dev = fields.next()?;
                let flags = fields.next()?;
                if dev != device_number || !flags.starts_with("FWF") {
                    return None;
                }
                let offset = fields.next()?.parse::<u64>().ok()? * 512;
                if fields.next()? != "+" {
                    return None;
                }
                let length = fields.next()?.parse::<u64>().ok()? * 512;
                Some((offset, length, line))
            })
            .collect::<Vec<_>>();
        assert!(
            !combined.is_empty(),
            "expected a combined ext4 preflush/FUA bio: {records}"
        );

        let worker = worker.lock().unwrap();
        let (tagged_index, trace_line) = worker
            .events
            .iter()
            .enumerate()
            .find_map(|(index, event)| {
                let ObservedIo::Fua { offset, data, .. } = event else {
                    return None;
                };
                combined
                    .iter()
                    .find(|(bio_offset, bio_length, _)| {
                        bio_offset == offset && *bio_length == data.len() as u64
                    })
                    .map(|(_, _, line)| (index, *line))
            })
            .expect("match the combined kernel bio to a native FUA write delivered to ublk");
        let ObservedIo::Fua {
            offset,
            data,
            before,
            after,
        } = &worker.events[tagged_index]
        else {
            unreachable!();
        };
        let (flush_index, before_preflush, preflush) = worker.events[..tagged_index]
            .iter()
            .enumerate()
            .rev()
            .find_map(|(index, event)| match event {
                ObservedIo::Flush { before, after } if after.revision > before.revision => {
                    Some((index, *before, *after))
                }
                _ => None,
            })
            .expect("a durable preflush must complete before executing the tagged write");
        assert_eq!(preflush.revision, before.revision);
        assert_eq!(preflush.root, before.root);
        assert!(after.revision > before.revision);

        // The directory backend has no reclamation. Independently read the two
        // immutable cuts captured by the worker, with no shared worker cache.
        let fresh = FaultyDirStore::new(&env.obj_dir, env.ws, Arc::new(OneShotFailures::default()));
        let read = |root, offset, length| {
            let bytes = fresh.get_ref(root).unwrap().unwrap();
            VolumeExtentMap::from_root(VolumeRoot::decode(&bytes).unwrap())
                .unwrap()
                .read_range(&fresh, offset, length)
                .unwrap()
        };
        let earlier_writes = worker.events[..flush_index]
            .iter()
            .filter_map(|event| match event {
                ObservedIo::FileData { offset, length } => Some((*offset, *length)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert!(
            !earlier_writes.is_empty(),
            "ext4 file data must reach ublk before preflush"
        );
        assert!(
            earlier_writes.iter().any(|&(offset, length)| {
                read(before_preflush.root, offset, length) != vec![PAYLOAD_BYTE; length as usize]
            }),
            "preflush must make earlier file data durable"
        );
        for (offset, length) in earlier_writes {
            assert_eq!(
                read(before.root, offset, length),
                vec![PAYLOAD_BYTE; length as usize]
            );
        }
        assert_ne!(read(before.root, *offset, data.len() as u64), *data);
        assert_eq!(read(after.root, *offset, data.len() as u64), *data);
        eprintln!(
            "{trace_line}\npreflush revision {} -> {}; tagged FUA revision {}",
            before_preflush.revision, before.revision, after.revision
        );
    }

    type DeviceJob = Box<dyn FnOnce(&mut dyn BlockDevice) + Send>;

    // The coordinator owns the durable worker. The kernel transport submits requests
    // to that owner, which continues dispatching while a filesystem helper runs.
    struct QueuedBlockDevice {
        geometry: VolumeGeometry,
        requests: mpsc::Sender<DeviceJob>,
    }

    impl QueuedBlockDevice {
        fn submit(
            &self,
            request: impl FnOnce(&mut dyn BlockDevice) -> Result<BlockResponse, BlockError>
            + Send
            + 'static,
        ) -> Result<BlockResponse, BlockError> {
            let (reply, response) = mpsc::sync_channel(1);
            self.requests
                .send(Box::new(move |volume| {
                    let _ = reply.send(request(volume));
                }))
                .map_err(|_| BlockError::Barrier("test request queue closed".into()))?;
            response
                .recv()
                .map_err(|_| BlockError::Barrier("test response queue closed".into()))?
        }
    }

    impl BlockDevice for QueuedBlockDevice {
        fn geometry(&self) -> VolumeGeometry {
            self.geometry
        }

        fn supports_fua(&self) -> bool {
            true
        }

        fn dispatch(&mut self, request: BlockRequest<'_>) -> Result<BlockResponse, BlockError> {
            match request {
                BlockRequest::Read { offset, length } => self
                    .submit(move |volume| volume.dispatch(BlockRequest::Read { offset, length })),
                BlockRequest::Write { offset, data, fua } => {
                    let data = data.to_vec();
                    self.submit(move |volume| {
                        volume.dispatch(BlockRequest::Write {
                            offset,
                            data: &data,
                            fua,
                        })
                    })
                }
                BlockRequest::Flush => self.submit(|volume| volume.dispatch(BlockRequest::Flush)),
                BlockRequest::Unsupported(opcode) => Err(BlockError::UnsupportedOperation(opcode)),
            }
        }
    }

    struct MountedCheckpoint<'a> {
        mount: &'a Path,
        requests: &'a mpsc::Receiver<DeviceJob>,
        boundary_time: Duration,
        thaw_time: Duration,
    }

    impl MountedCheckpoint<'_> {
        fn drive<T: Send>(
            &self,
            volume: &mut dyn BlockDevice,
            helper: impl FnOnce() -> T + Send,
        ) -> T {
            thread::scope(|scope| {
                let helper = scope.spawn(helper);
                while !helper.is_finished() {
                    match self.requests.recv_timeout(Duration::from_millis(5)) {
                        Ok(job) => job(volume),
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                        Err(mpsc::RecvTimeoutError::Disconnected) => {
                            panic!("ublk queue disconnected")
                        }
                    }
                }
                helper.join().unwrap()
            })
        }
    }

    impl FilesystemBoundary for MountedCheckpoint<'_> {
        fn freeze(&mut self, device: &mut dyn BlockDevice) -> Result<(), String> {
            let started = Instant::now();
            let result = self.drive(device, || {
                let result = Command::new("fsfreeze")
                    .arg("--freeze")
                    .arg(self.mount)
                    .output()
                    .map_err(|error| error.to_string())?;
                if result.status.success() {
                    Ok(())
                } else {
                    Err(String::from_utf8_lossy(&result.stderr).into_owned())
                }
            });
            self.boundary_time = started.elapsed();
            result
        }

        fn thaw(&mut self) -> Result<(), String> {
            versionfs_sdk::linux_fs::LinuxFilesystemBoundary::new(self.mount).thaw()
        }

        fn thaw_with_device(&mut self, device: &mut dyn BlockDevice) -> Result<(), String> {
            let started = Instant::now();
            let result = self.drive(device, || {
                versionfs_sdk::linux_fs::LinuxFilesystemBoundary::new(self.mount).thaw()
            });
            self.thaw_time = started.elapsed();
            result
        }

        fn clean_unmount(&mut self, device: &mut dyn BlockDevice) -> Result<(), String> {
            let started = Instant::now();
            let result = self.drive(device, || {
                versionfs_sdk::linux_fs::unmount_ext4(self.mount).map_err(|error| error.to_string())
            });
            self.boundary_time = started.elapsed();
            result
        }
    }

    #[test]
    #[ignore = "requires disposable privileged Linux ublk and an isolated mount namespace"]
    fn ublk_ext4_frozen_checkpoint_survives_writable_fork() {
        exercise_ext4_checkpoint(CaptureMode::FilesystemFrozen, false);
    }

    #[test]
    #[ignore = "requires disposable privileged Linux ublk and an isolated mount namespace"]
    fn ublk_ext4_clean_unmount_checkpoint_survives_writable_fork() {
        exercise_ext4_checkpoint(CaptureMode::FilesystemCleanUnmount, false);
    }

    #[test]
    #[ignore = "requires privileged ublk, ext4, and a private mount namespace"]
    fn ublk_ext4_checkpoint_mode_comparison() {
        for mode in [
            CaptureMode::BlockCut,
            CaptureMode::FilesystemFrozen,
            CaptureMode::FilesystemCleanUnmount,
        ] {
            for _ in 0..3 {
                exercise_ext4_checkpoint(mode, true);
            }
        }
    }

    fn exercise_ext4_checkpoint(mode: CaptureMode, presync: bool) {
        let env = CampaignEnv::new_with_capacity(96, 64 * 1024 * 1024);
        let volume = env.open_volume("source", 64 * 1024 * 1024);
        let puts = Arc::clone(&env.store.durable_put_nanos);
        exercise_ext4_checkpoint_with_store(mode, presync, env, volume, Some(&puts), |env| {
            FaultyDirStore::new(&env.obj_dir, env.ws, Arc::clone(&env.failures))
        });
    }

    #[test]
    #[ignore = "requires privileged Linux ublk, ext4, and a dedicated real Amazon S3 test bucket"]
    fn ublk_ext4_filesystem_checkpoints_on_s3() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let adapter = |workspace| {
            BlockingS3MapObjectStore::new(
                Arc::new(S3ObjectStore::connect(real_s3_test_config()).unwrap()),
                workspace,
                runtime.handle().clone(),
            )
        };
        for (tag, mode) in [
            (87, CaptureMode::FilesystemFrozen),
            (88, CaptureMode::FilesystemCleanUnmount),
        ] {
            let env = CampaignEnv::with_store(tag, 64 << 20, |_, ws, _| adapter(ws));
            let volume = env.open_volume_with_store("source", 64 << 20, adapter(env.ws));
            let started = Instant::now();
            exercise_ext4_checkpoint_with_store(mode, false, env, volume, None, |env| {
                adapter(env.ws)
            });
            eprintln!(
                "{mode:?}: writable-fork qualification {:.3}s",
                started.elapsed().as_secs_f64()
            );
        }
    }

    fn exercise_ext4_checkpoint_with_store<M: DurableObjectStore + Send + 'static>(
        mode: CaptureMode,
        presync: bool,
        mut env: CampaignEnv<M>,
        mut volume: FilesystemWorker<M>,
        put_nanos: Option<&AtomicU64>,
        fresh_store: impl FnOnce(&CampaignEnv<M>) -> M,
    ) {
        use versionfs_sdk::linux_fs::{format_ext4, mount_ext4, unmount_ext4};

        let put_time = || put_nanos.map_or(0, |counter| counter.load(Ordering::Relaxed));
        let source = env.branch_id;
        let mount = env.dir.0.join("mount");
        fs::create_dir(&mount).unwrap();
        let content = vec![0x93; 128 * 1024];
        let mut coordinator = env.coordinator("source");
        let (sender, receiver) = mpsc::channel();
        let published = with_ublk_device(
            Arc::new(Mutex::new(QueuedBlockDevice {
                geometry: volume.geometry(),
                requests: sender,
            })),
            |device| {
                let mut boundary = MountedCheckpoint {
                    mount: &mount,
                    requests: &receiver,
                    boundary_time: Duration::ZERO,
                    thaw_time: Duration::ZERO,
                };
                boundary.drive(&mut volume, || {
                    format_ext4(device, true).unwrap();
                    mount_ext4(device, &mount).unwrap();
                    fs::write(mount.join("captured"), &content).unwrap();
                });
                let sync_started = Instant::now();
                if presync {
                    boundary.drive(&mut volume, || {
                        assert!(
                            Command::new("sync")
                                .arg("-f")
                                .arg(&mount)
                                .status()
                                .unwrap()
                                .success()
                        );
                    });
                }
                let sync_time = sync_started.elapsed();
                let put_before = put_time();
                let barriers_before = volume.committed_barriers();
                let capture_started = Instant::now();
                let result = coordinator.checkpoint(
                    &mut volume,
                    &mut NoopProducerGate,
                    &mut boundary,
                    &CheckpointRequest::attached(mode, 1_700_000_000_001),
                    &[],
                );
                let capture_time = capture_started.elapsed();
                let capture_barriers = volume.committed_barriers() - barriers_before;
                let put_ns = put_time() - put_before;
                if presync {
                    eprintln!(
                        "{mode:?}: pre-sync {} us, capture {} us, boundary {} us, object puts {} us, thaw {} us, child barriers {capture_barriers}",
                        sync_time.as_micros(),
                        capture_time.as_micros(),
                        boundary.boundary_time.as_micros(),
                        put_ns / 1000,
                        boundary.thaw_time.as_micros(),
                    );
                } else if put_nanos.is_none() {
                    eprintln!(
                        "{mode:?}: capture {} us, boundary {} us, thaw {} us, child barriers {capture_barriers}",
                        capture_time.as_micros(),
                        boundary.boundary_time.as_micros(),
                        boundary.thaw_time.as_micros(),
                    );
                }
                if result.is_err() {
                    let _ = boundary.thaw_with_device(&mut volume);
                }
                let mount_status = Command::new("mountpoint")
                    .args(["--quiet", "--"])
                    .arg(&mount)
                    .status()
                    .unwrap();
                let still_mounted = match mount_status.code() {
                    Some(0) => true,
                    Some(32) => false,
                    status => panic!("unexpected mountpoint exit: {status:?}"),
                };
                if still_mounted {
                    boundary
                        .clean_unmount(&mut volume)
                        .expect("unmount source before shutting down its device");
                }
                drop(receiver);
                let published = result.expect("publish through the selected ext4 boundary");
                assert_eq!(still_mounted, mode != CaptureMode::FilesystemCleanUnmount);
                if !presync {
                    assert!(capture_barriers > 0, "capture must service ext4 writeback");
                }
                published
            },
        );
        drop(volume);
        drop(coordinator);
        fs::remove_dir_all(env.dir.0.join("barrier-source")).unwrap();
        fs::remove_dir_all(env.dir.0.join("capture-source")).unwrap();

        assert!(published.head_advanced);
        let control = env.control();
        let source_live = control.get_branch(source).unwrap().volume_root;
        let record = control.get_generation(published.generation_id).unwrap();
        let descriptor = env.store.get_ref(record.descriptor).unwrap().unwrap();
        assert_eq!(
            decode_generation_descriptor(&descriptor)
                .unwrap()
                .capture_mode(),
            mode
        );
        let fork = BranchId::from_bytes(id16(226));
        control
            .create_branch(
                OperationId::from_bytes(id16(227)),
                fork,
                "ext4-fork",
                published.generation_id,
            )
            .unwrap();
        env.branch_id = fork;
        let store = fresh_store(&env);
        let fork_volume = env.reattach_with_store("checkpoint-fork", 230, store);
        with_ublk_device(Arc::new(Mutex::new(fork_volume)), |device| {
            if mode == CaptureMode::FilesystemCleanUnmount {
                let output = Command::new("dumpe2fs")
                    .arg("-h")
                    .arg(device)
                    .env("LC_ALL", "C")
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "read the fork superblock before mount"
                );
                let header = String::from_utf8_lossy(&output.stdout);
                let state = header
                    .lines()
                    .find_map(|line| line.strip_prefix("Filesystem state:"))
                    .expect("ext4 reports the filesystem state");
                let features = header
                    .lines()
                    .find_map(|line| line.strip_prefix("Filesystem features:"))
                    .expect("ext4 reports the filesystem features");
                assert_eq!(state.trim(), "clean");
                assert!(
                    !features
                        .split_whitespace()
                        .any(|feature| feature == "needs_recovery")
                );
            }
            mount_ext4(device, &mount).unwrap();
            let result = (|| -> std::io::Result<_> {
                let captured = fs::read(mount.join("captured"))?;
                fs::write(mount.join("fork-only"), b"written on writable fork")?;
                fs::File::open(mount.join("fork-only"))?.sync_all()?;
                Ok(captured)
            })();
            unmount_ext4(&mount).expect("unmount fork before shutting down its device");
            assert_eq!(result.unwrap(), content);
        });
        assert_eq!(control.get_branch(source).unwrap().volume_root, source_live);
        assert_eq!(
            control.get_branch(source).unwrap().head,
            published.generation_id
        );
        assert_eq!(
            control
                .get_generation(published.generation_id)
                .unwrap()
                .descriptor,
            record.descriptor
        );
        assert_ne!(
            control.get_branch(fork).unwrap().volume_root,
            published.branch.volume_root
        );
    }

    #[test]
    #[ignore = "requires privileged Linux ublk and a dedicated real Amazon S3 test bucket"]
    fn ublk_s3_sparse_capacity_matrix() {
        use std::os::unix::fs::FileExt;

        struct CountedS3 {
            adapter: BlockingS3MapObjectStore,
            gets: Arc<AtomicU64>,
        }

        impl MapObjectStore for CountedS3 {
            fn proof_scope(&self) -> ObjectStoreScopeId {
                self.adapter.proof_scope()
            }

            fn get(&self, id: ObjectId) -> Result<Option<Vec<u8>>, String> {
                self.adapter.get(id)
            }

            fn get_ref(&self, reference: ObjectRef) -> Result<Option<Vec<u8>>, String> {
                self.gets.fetch_add(1, Ordering::Relaxed);
                self.adapter.get_ref(reference)
            }

            fn put(&mut self, id: ObjectId, bytes: Vec<u8>) -> Result<(), String> {
                self.adapter.put(id, bytes)
            }
        }

        impl DurableObjectStore for CountedS3 {
            fn put_durable(&mut self, reference: ObjectRef, bytes: &[u8]) -> Result<(), String> {
                self.adapter.put_durable(reference, bytes)
            }
        }

        let populated_gib = match std::env::var("VERSIONFS_S3_POPULATED_CAPACITY_GIB").as_deref() {
            Err(std::env::VarError::NotPresent) => None,
            Ok("1") => Some(1),
            Ok("100") => Some(100),
            Ok("1000") => Some(1000),
            _ => panic!("set VERSIONFS_S3_POPULATED_CAPACITY_GIB to 1, 100, or 1000"),
        };
        let (extents, forks) = if populated_gib.is_some() {
            (2048, 25)
        } else {
            (16, 1)
        };
        let sector = |index: u64| {
            let mut bytes = [0; SECTOR as usize];
            bytes[..8].copy_from_slice(&(index + 1).to_le_bytes());
            bytes
        };
        const EXTENT: u64 = EXTENT_BYTES as u64;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let adapter = |workspace| CountedS3 {
            adapter: BlockingS3MapObjectStore::new(
                Arc::new(S3ObjectStore::connect(real_s3_test_config()).unwrap()),
                workspace,
                runtime.handle().clone(),
            ),
            gets: Arc::new(AtomicU64::new(0)),
        };

        for (tag, gib) in [(82, 1_u64), (83, 100), (84, 1000)]
            .into_iter()
            .filter(|(_, gib)| populated_gib.is_none_or(|selected| *gib == selected))
        {
            let capacity = gib << 30;
            let mut env = CampaignEnv::with_store(tag, capacity, |_, ws, _| adapter(ws));
            let source = env.branch_id;
            let store = adapter(env.ws);
            let first_gets = Arc::clone(&store.gets);
            let started = Instant::now();
            let worker = env.open_volume_with_store("s3-capacity", 16 << 20, store);
            let empty_open_us = started.elapsed().as_micros();
            let empty_gets = first_gets.load(Ordering::Relaxed);
            assert!(empty_gets <= 4);
            let offset = |index| {
                let extent = index * (capacity / EXTENT - 1) / (extents - 1);
                let within = if index == extents - 1 {
                    EXTENT - SECTOR
                } else {
                    0
                };
                extent * EXTENT + within
            };
            let check_geometry = |device: &Path| {
                let sectors = fs::read_to_string(
                    Path::new("/sys/block")
                        .join(device.file_name().unwrap())
                        .join("size"),
                )
                .unwrap()
                .trim()
                .parse::<u64>()
                .unwrap();
                assert_eq!(sectors * 512, capacity);
            };

            let worker = Arc::new(Mutex::new(worker));
            let started = Instant::now();
            with_ublk_device(Arc::clone(&worker), |device| {
                check_geometry(device);
                let file = fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(device)
                    .unwrap();
                let mut read = [0; SECTOR as usize];
                file.read_exact_at(&mut read, capacity - SECTOR).unwrap();
                assert_eq!(read, [0; SECTOR as usize]);
                for index in 0..extents {
                    file.write_all_at(&sector(index), offset(index)).unwrap();
                    if (index + 1).is_multiple_of(128) {
                        file.sync_all().unwrap();
                    }
                }
                file.sync_all().unwrap();
            });
            let populate_us = started.elapsed().as_micros();
            let cut = env
                .coordinator("s3-capacity")
                .checkpoint(
                    &mut worker.lock().unwrap(),
                    &mut NoopProducerGate,
                    &mut BlockCutOnlyBoundary,
                    &CheckpointRequest::attached(CaptureMode::BlockCut, 1000),
                    &[],
                )
                .unwrap();
            drop(worker);
            fs::remove_dir_all(env.dir.0.join("barrier-s3-capacity")).unwrap();

            let ctrl = env.control();
            let started = Instant::now();
            for index in 0..forks {
                let fork = ctrl
                    .create_branch(
                        OperationId::from_bytes(id16(150 + index)),
                        BranchId::from_bytes(id16(100 + index)),
                        &format!("s3-capacity-fork-{index}"),
                        cut.generation_id,
                    )
                    .unwrap();
                assert_eq!(fork.volume_root, cut.branch.volume_root);
            }
            let fork_us = started.elapsed().as_micros();
            env.branch_id = BranchId::from_bytes(id16(100));
            let store = adapter(env.ws);
            let fresh_gets = Arc::clone(&store.gets);
            let started = Instant::now();
            let worker = env.reattach_with_store("s3-capacity-fork", 220, store);
            let attach_us = started.elapsed().as_micros();
            let attach_gets = fresh_gets.load(Ordering::Relaxed);
            assert!(attach_gets <= 16);
            let started = Instant::now();
            with_ublk_device(Arc::new(Mutex::new(worker)), |device| {
                check_geometry(device);
                let file = fs::File::open(device).unwrap();
                let mut read = [0; SECTOR as usize];
                for index in 0..extents {
                    file.read_exact_at(&mut read, offset(index)).unwrap();
                    assert_eq!(read, sector(index));
                }
                file.read_exact_at(&mut read, EXTENT).unwrap();
                assert_eq!(read, [0; SECTOR as usize]);
            });
            let readback_us = started.elapsed().as_micros();
            assert_eq!(
                ctrl.get_branch(source).unwrap().volume_root,
                cut.branch.volume_root
            );
            eprintln!(
                "{gib} GiB: empty open {empty_open_us} us / {empty_gets} GETs; populate {extents} extents {populate_us} us; {forks} forks {fork_us} us; fresh attach {attach_us} us / {attach_gets} GETs; readback {readback_us} us"
            );
        }
    }

    #[test]
    #[ignore = "requires privileged Linux ublk and an exclusive disposable host"]
    fn ublk_capacity_matrix_preserves_sparse_and_populated_maps() {
        use std::os::unix::fs::FileExt;

        const EXTENTS: u64 = 2048;
        const BATCH: u64 = 128;
        const FORKS: u8 = 25;
        let extent_bytes = u64::from(EXTENT_BYTES);

        for capacity_gib in [1_u64, 100, 1000] {
            let capacity = capacity_gib << 30;
            let mut env = CampaignEnv::new_with_capacity(98, capacity);
            let source = env.branch_id;
            let offset = |index| {
                let extent = index * (capacity / extent_bytes - 1) / (EXTENTS - 1);
                let within = if index == EXTENTS - 1 {
                    extent_bytes - SECTOR
                } else {
                    0
                };
                extent * extent_bytes + within
            };
            let sector = |index: u64| {
                let mut data = [0u8; LOGICAL_SECTOR_BYTES as usize];
                data[..8].copy_from_slice(&(index + 1).to_le_bytes());
                data
            };
            let check_capacity = |device: &Path| {
                let sectors = fs::read_to_string(
                    Path::new("/sys/block")
                        .join(device.file_name().unwrap())
                        .join("size"),
                )
                .unwrap()
                .trim()
                .parse::<u64>()
                .unwrap();
                assert_eq!(sectors * 512, capacity);
            };

            let reads_before = env.store.typed_gets.load(Ordering::Relaxed);
            let started = Instant::now();
            let worker = Arc::new(Mutex::new(env.open_volume("capacity", 16 * 1024 * 1024)));
            let empty_open_us = started.elapsed().as_micros();
            let empty_gets = env.store.typed_gets.load(Ordering::Relaxed) - reads_before;
            assert!(
                empty_gets <= 4,
                "opening the empty map should need bounded object reads"
            );
            let initial = env.control().get_branch(source).unwrap();
            let map = |root| {
                let encoded = env.store.get_ref(root).unwrap().unwrap();
                VolumeExtentMap::from_root(VolumeRoot::decode(&encoded).unwrap()).unwrap()
            };
            assert!(
                map(initial.volume_root)
                    .entries(&env.store)
                    .unwrap()
                    .is_empty()
            );

            let started = Instant::now();
            with_ublk_device(Arc::clone(&worker), |device| {
                check_capacity(device);
                let file = fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(device)
                    .unwrap();
                let mut tail = [0; LOGICAL_SECTOR_BYTES as usize];
                file.read_exact_at(&mut tail, capacity - SECTOR).unwrap();
                assert_eq!(tail, [0; LOGICAL_SECTOR_BYTES as usize]);
                for index in 0..EXTENTS {
                    file.write_all_at(&sector(index), offset(index)).unwrap();
                    if (index + 1).is_multiple_of(BATCH) {
                        file.sync_data().unwrap();
                    }
                }
            });
            let populate_us = started.elapsed().as_micros();

            let control = env.control();
            let live = control.get_branch(source).unwrap();
            assert_eq!(live.head, initial.head);
            assert_eq!(live.revision, initial.revision + EXTENTS / BATCH);
            let allocated = map(live.volume_root).entries(&env.store).unwrap();
            assert_eq!(allocated.len(), EXTENTS as usize);
            assert_eq!(allocated.last().unwrap().0, capacity / extent_bytes - 1);
            let published = env
                .coordinator("capacity")
                .checkpoint(
                    &mut worker.lock().unwrap(),
                    &mut NoopProducerGate,
                    &mut BlockCutOnlyBoundary,
                    &CheckpointRequest::attached(CaptureMode::BlockCut, 1_700_000_000_001),
                    &[],
                )
                .unwrap();
            drop(worker);
            fs::remove_dir_all(env.dir.0.join("barrier-capacity")).unwrap();
            fs::remove_dir_all(env.dir.0.join("capture-capacity")).unwrap();

            let reads_before = env.store.typed_gets.load(Ordering::Relaxed);
            let started = Instant::now();
            for index in 0..FORKS {
                let fork = control
                    .create_branch(
                        OperationId::from_bytes(id16(150 + index)),
                        BranchId::from_bytes(id16(100 + index)),
                        &format!("capacity-fork-{index}"),
                        published.generation_id,
                    )
                    .unwrap();
                assert_eq!(fork.volume_root, live.volume_root);
            }
            let fork_us = started.elapsed().as_micros();
            let fork_gets = env.store.typed_gets.load(Ordering::Relaxed) - reads_before;
            assert_eq!(fork_gets, 0);

            env.branch_id = BranchId::from_bytes(id16(100));
            let fresh_store = FaultyDirStore::new(&env.obj_dir, env.ws, Arc::clone(&env.failures));
            let fresh_gets = Arc::clone(&fresh_store.typed_gets);
            let started = Instant::now();
            let recovered = env.reattach_with_store("capacity-fork", 230, fresh_store);
            let populated_open_us = started.elapsed().as_micros();
            let populated_gets = fresh_gets.load(Ordering::Relaxed);
            assert!(
                populated_gets <= 16,
                "opening the populated map should not fetch extents"
            );
            assert_eq!(recovered.live_roots().volume, live.volume_root);

            let started = Instant::now();
            with_ublk_device(Arc::new(Mutex::new(recovered)), |device| {
                check_capacity(device);
                let file = fs::File::open(device).unwrap();
                let mut read = [0; LOGICAL_SECTOR_BYTES as usize];
                for index in 0..EXTENTS {
                    file.read_exact_at(&mut read, offset(index)).unwrap();
                    assert_eq!(
                        read,
                        sector(index),
                        "fork sector {index} at {capacity_gib} GiB"
                    );
                }
                file.read_exact_at(&mut read, SECTOR).unwrap();
                assert_eq!(read, [0; LOGICAL_SECTOR_BYTES as usize], "unwritten sector");
                file.read_exact_at(&mut read, extent_bytes).unwrap();
                assert_eq!(
                    read, [0; LOGICAL_SECTOR_BYTES as usize],
                    "unallocated extent"
                );
            });
            let readback_us = started.elapsed().as_micros();
            eprintln!(
                "{capacity_gib} GiB: empty open {empty_open_us} us / {empty_gets} GETs;                  {EXTENTS} extents populated in {populate_us} us;                  {FORKS} forks {fork_us} us / {fork_gets} GETs;                  populated fork attach {populated_open_us} us / {populated_gets} GETs;                  kernel fork readback {readback_us} us"
            );
        }
    }

    #[test]
    #[ignore = "requires privileged Linux ublk, ext4, Git, and Python on a disposable host"]
    fn ublk_ext4_filesystem_scale() {
        exercise_ext4_filesystem_scale(
            FaultyDirStore::new,
            |env| env.open_volume("filesystem-scale", 64 * 1024 * 1024),
            |env| env.reattach_fresh_worker("filesystem-scale-replacement", 230),
            |env, cursor| {
                env.store
                    .rt
                    .block_on(env.store.inner.inventory_page(env.ws, cursor, 256))
            },
        );
    }

    #[test]
    #[ignore = "requires privileged Linux ublk and a dedicated real Amazon S3 test bucket"]
    fn ublk_ext4_filesystem_scale_on_s3() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let store = Arc::new(S3ObjectStore::connect(real_s3_test_config()).unwrap());
        let adapter =
            |store, ws| BlockingS3MapObjectStore::new(store, ws, runtime.handle().clone());
        exercise_ext4_filesystem_scale(
            |_, ws, _| adapter(Arc::clone(&store), ws),
            |env| {
                env.open_volume_with_store(
                    "filesystem-scale",
                    64 * 1024 * 1024,
                    adapter(Arc::clone(&store), env.ws),
                )
            },
            |env| {
                let fresh_store = Arc::new(S3ObjectStore::connect(real_s3_test_config()).unwrap());
                env.reattach_with_store(
                    "filesystem-scale-replacement",
                    230,
                    adapter(fresh_store, env.ws),
                )
            },
            |env, cursor| runtime.block_on(store.inventory_page(env.ws, cursor, 256)),
        );
    }

    type FilesystemWorker<M> =
        DurableVolume<M, WorkspaceControl<ToyKvMetadataAuthority>, FileBarrierJournal>;

    fn exercise_ext4_filesystem_scale<M: DurableObjectStore + Send + 'static>(
        make_store: impl FnOnce(&Path, WorkspaceId, Arc<OneShotFailures>) -> M,
        open: impl FnOnce(&CampaignEnv<M>) -> FilesystemWorker<M>,
        reattach: impl FnOnce(&mut CampaignEnv<M>) -> FilesystemWorker<M>,
        inventory: impl Fn(
            &CampaignEnv<M>,
            Option<&versionfs_service::object_store::InventoryCursor>,
        )
            -> Result<versionfs_service::object_store::InventoryPage, ObjectStoreError>,
    ) {
        use std::os::unix::fs::FileExt;
        use versionfs_sdk::linux_fs::{mount_ext4, unmount_ext4};

        fn run(command: &mut Command) -> String {
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "{command:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap()
        }

        fn git(path: &Path) -> Command {
            let mut command = Command::new("git");
            command
                .arg("-C")
                .arg(path)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_OPTIONAL_LOCKS", "0");
            command
        }

        fn contents(index: u64) -> [u8; 4096] {
            let mut bytes = [0x6a; 4096];
            bytes[..8].copy_from_slice(&index.to_le_bytes());
            bytes
        }

        let count = std::env::var("VERSIONFS_EXT4_FILE_COUNT")
            .expect("set VERSIONFS_EXT4_FILE_COUNT to 1000, 100000, or 1000000")
            .parse::<u64>()
            .unwrap();
        assert!(matches!(count, 1000 | 100_000 | 1_000_000));
        let (capacity_gib, inodes) = if count == 1_000_000 {
            (16_u64, "1100000")
        } else {
            (4_u64, "262144")
        };
        let mut env = CampaignEnv::with_store(99, capacity_gib << 30, make_store);
        let mount = env.dir.0.join("mount");
        fs::create_dir(&mount).unwrap();
        let fanout = mount.join("fanout");
        let tree = mount.join("git-fixture");
        let sparse = mount.join("sparse");
        let renamed = fanout.join("renamed");
        let path_for = |index| fanout.join(format!("{index:07}"));
        let worker = Arc::new(Mutex::new(open(&env)));
        let (populate, clean_unmount, git_head) = with_ublk_device(worker, |device| {
            run(Command::new("mkfs.ext4")
                .args([
                    "-F",
                    "-b",
                    "4096",
                    "-N",
                    inodes,
                    "-E",
                    "nodiscard,lazy_itable_init=1,lazy_journal_init=1",
                ])
                .arg(device));
            mount_ext4(device, &mount).unwrap();
            let started = Instant::now();
            fs::create_dir(&fanout).unwrap();
            for index in 0..count {
                fs::write(path_for(index), contents(index)).unwrap();
                if (index + 1).is_multiple_of(2048) {
                    run(Command::new("sync").arg("-f").arg(&mount));
                    if (index + 1).is_multiple_of(10_240) {
                        eprintln!("created and synced {} of {count} files", index + 1);
                    }
                }
            }
            fs::rename(path_for(0), &renamed).unwrap();
            fs::remove_file(path_for(1)).unwrap();

            run(Command::new("python3")
                .args(["-c", "import mmap,sys; f=open(sys.argv[1],'r+b'); m=mmap.mmap(f.fileno(),4096); m[:8]=b'MMAPEDIT'; m.flush(); m.close(); f.close()"])
                .arg(&renamed));
            let sparse_file = fs::File::create(&sparse).unwrap();
            let sparse_len = 1_u64 << 30;
            sparse_file.set_len(sparse_len).unwrap();
            sparse_file
                .write_all_at(&contents(count), sparse_len - SECTOR)
                .unwrap();
            drop(sparse_file);

            fs::create_dir(&tree).unwrap();
            run(git(&tree).args(["init", "--quiet"]));
            fs::write(tree.join("tracked.txt"), b"versionfs ext4 scale fixture").unwrap();
            run(git(&tree).args(["add", "tracked.txt"]));
            run(git(&tree).args([
                "-c",
                "user.name=VersionFS Qualification",
                "-c",
                "user.email=versionfs@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "--quiet",
                "-m",
                "fixture",
            ]));
            let git_head = run(git(&tree).args(["rev-parse", "HEAD"]));
            run(Command::new("sync").arg("-f").arg(&mount));
            let populate = started.elapsed();
            let started = Instant::now();
            unmount_ext4(&mount).expect("cleanly unmount before removing the ublk device");
            (populate, started.elapsed(), git_head)
        });

        fs::remove_dir_all(env.dir.0.join("barrier-filesystem-scale")).unwrap();
        let started = Instant::now();
        let replacement = reattach(&mut env);
        let reopen = started.elapsed();
        let (remount, verify) = with_ublk_device(Arc::new(Mutex::new(replacement)), |device| {
            let started = Instant::now();
            run(Command::new("mount")
                .args(["-t", "ext4", "-o", "ro,noload"])
                .arg(device)
                .arg(&mount));
            let remount = started.elapsed();
            let started = Instant::now();
            let check = (|| -> std::io::Result<()> {
                assert_eq!(fs::read_dir(&fanout)?.count() as u64, count - 1);
                assert!(!path_for(0).exists() && !path_for(1).exists());
                let mut mmap_contents = contents(0);
                mmap_contents[..8].copy_from_slice(b"MMAPEDIT");
                assert_eq!(fs::read(&renamed)?, mmap_contents);
                for index in 2..count {
                    assert_eq!(fs::read(path_for(index))?, contents(index), "file {index}");
                    if index.is_multiple_of(10_000) {
                        eprintln!("verified {index} of {} surviving files", count - 1);
                    }
                }
                let file = fs::File::open(&sparse)?;
                let metadata = file.metadata()?;
                use std::os::unix::fs::MetadataExt;
                assert_eq!(metadata.len(), 1 << 30);
                assert!(
                    metadata.blocks() * 512 < 1024 * 1024,
                    "file must remain sparse"
                );
                let mut bytes = [0; 4096];
                file.read_exact_at(&mut bytes, 0)?;
                assert_eq!(bytes, [0; 4096]);
                file.read_exact_at(&mut bytes, metadata.len() - SECTOR)?;
                assert_eq!(bytes, contents(count));
                assert_eq!(run(git(&tree).args(["rev-parse", "HEAD"])), git_head);
                assert_eq!(run(git(&tree).args(["status", "--porcelain"])), "");
                Ok(())
            })();
            let verify = started.elapsed();
            unmount_ext4(&mount).expect("unmount the recovered volume");
            check.expect("verify the recovered filesystem");
            (remount, verify)
        });

        let mut cursor = None;
        let mut objects = 0;
        let mut encoded_bytes = 0;
        loop {
            let page = inventory(&env, cursor.as_ref()).unwrap();
            objects += page.entries.len();
            encoded_bytes += page
                .entries
                .iter()
                .map(|entry| entry.observed_encoded_len)
                .sum::<u64>();
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        eprintln!(
            "{count} files, {capacity_gib} GiB: populate/sync {:.3}s, unmount {:.3}s, fresh attach {:.3}s, read-only mount {:.3}s, verify {:.3}s; {objects} objects, {encoded_bytes} encoded bytes",
            populate.as_secs_f64(),
            clean_unmount.as_secs_f64(),
            reopen.as_secs_f64(),
            remount.as_secs_f64(),
            verify.as_secs_f64()
        );
    }

    #[test]
    #[ignore = "requires privileged Linux ublk and an exclusive disposable host"]
    fn ublk_raw_write_sizes() {
        use std::os::unix::fs::FileExt;

        const MIB: usize = 1 << 20;
        const EXTENT: usize = EXTENT_BYTES as usize;
        const REGION_BYTES: usize = 16 * MIB;

        for (tag, name, write_size, stride) in [
            (94, "shuffled 4 KiB", 4096, EXTENT),
            (95, "sequential 64 KiB", EXTENT, EXTENT),
            (96, "sequential 1 MiB", MIB, MIB),
        ] {
            let mut env = CampaignEnv::new_with_capacity(tag, 64 * MIB as u64);
            let worker = env.open_volume("raw-write", 32 * MIB);
            let mut expected = vec![0; REGION_BYTES];
            let offsets: Vec<_> = (0..MIB / write_size)
                .map(|index| {
                    let slot = if stride != write_size {
                        (index * 101) % (MIB / write_size)
                    } else {
                        index
                    };
                    slot * stride
                })
                .collect();
            for (index, &offset) in offsets.iter().enumerate() {
                for (sector, data) in expected[offset..offset + write_size]
                    .as_chunks_mut::<4096>()
                    .0
                    .iter_mut()
                    .enumerate()
                {
                    data.fill(0xc4);
                    data[..8].copy_from_slice(&((index * 256 + sector) as u64).to_le_bytes());
                }
            }

            let submitted_before = env.store.durable_put_bytes.load(Ordering::Relaxed);
            let (write, flush, device_writes, device_bytes) =
                with_ublk_device(Arc::new(Mutex::new(worker)), |device| {
                    let stat = Path::new("/sys/block")
                        .join(device.file_name().unwrap())
                        .join("stat");
                    let device_counters = || {
                        let stat = fs::read_to_string(&stat).unwrap();
                        let mut fields = stat.split_whitespace();
                        let writes = fields.nth(4).unwrap().parse::<u64>().unwrap();
                        let sectors = fields.nth(1).unwrap().parse::<u64>().unwrap();
                        (writes, sectors * 512)
                    };
                    let file = fs::OpenOptions::new().write(true).open(device).unwrap();
                    let before = device_counters();
                    let started = Instant::now();
                    for &offset in &offsets {
                        file.write_all_at(&expected[offset..offset + write_size], offset as u64)
                            .unwrap();
                    }
                    let write = started.elapsed();
                    let started = Instant::now();
                    file.sync_all().unwrap();
                    let flush = started.elapsed();
                    let after = device_counters();
                    (write, flush, after.0 - before.0, after.1 - before.1)
                });

            assert_eq!(device_bytes, MIB as u64);
            let submitted = env.store.durable_put_bytes.load(Ordering::Relaxed) - submitted_before;
            fs::remove_dir_all(env.dir.0.join("barrier-raw-write")).unwrap();
            let replacement = env.reattach_fresh_worker("raw-write-replacement", 230);
            with_ublk_device(Arc::new(Mutex::new(replacement)), |device| {
                let file = fs::File::open(device).unwrap();
                let mut actual = vec![0; MIB];
                for (index, chunk) in expected.as_chunks::<MIB>().0.iter().enumerate() {
                    file.read_exact_at(&mut actual, (index * MIB) as u64)
                        .unwrap();
                    assert!(actual == chunk, "{name}: mismatch at MiB {index}");
                }
            });
            eprintln!(
                "{name}: {} application writes, {device_writes} completed device writes, {device_bytes} device bytes, {} us write, {} us sync, {submitted} submitted encoded bytes",
                offsets.len(),
                write.as_micros(),
                flush.as_micros()
            );
        }
    }

    #[test]
    #[ignore = "requires privileged Linux ublk and an isolated ext4 mount on a disposable host"]
    fn ublk_ext4_large_content() {
        let file_gib = large_content_gib();
        let capacity_gib = if file_gib == 100 { 128 } else { 4 };
        let env = CampaignEnv::new_with_capacity(97, capacity_gib << 30);
        let worker = env.open_volume("large-content", 64 << 20);
        let uploads = Arc::clone(&env.store.durable_put_bytes);
        exercise_ext4_large_content(env, worker, file_gib, &uploads, |env| {
            FaultyDirStore::new(&env.obj_dir, env.ws, Arc::clone(&env.failures))
        });
    }

    #[test]
    #[ignore = "requires privileged Linux ublk, ext4, and a dedicated real Amazon S3 test bucket"]
    fn ublk_ext4_large_content_on_s3() {
        struct MeasuredS3 {
            inner: BlockingS3MapObjectStore,
            uploaded: Arc<AtomicU64>,
        }

        impl MapObjectStore for MeasuredS3 {
            fn proof_scope(&self) -> ObjectStoreScopeId {
                self.inner.proof_scope()
            }

            fn get(&self, id: ObjectId) -> Result<Option<Vec<u8>>, String> {
                self.inner.get(id)
            }

            fn get_ref(&self, reference: ObjectRef) -> Result<Option<Vec<u8>>, String> {
                self.inner.get_ref(reference)
            }

            fn put(&mut self, id: ObjectId, bytes: Vec<u8>) -> Result<(), String> {
                self.inner.put(id, bytes)
            }
        }

        impl DurableObjectStore for MeasuredS3 {
            fn put_durable(&mut self, reference: ObjectRef, bytes: &[u8]) -> Result<(), String> {
                self.inner.put_durable(reference, bytes)?;
                self.uploaded
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                Ok(())
            }
        }

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let uploaded = Arc::new(AtomicU64::new(0));
        let adapter = |workspace| MeasuredS3 {
            inner: BlockingS3MapObjectStore::new(
                Arc::new(S3ObjectStore::connect(real_s3_test_config()).unwrap()),
                workspace,
                runtime.handle().clone(),
            ),
            uploaded: Arc::clone(&uploaded),
        };
        let file_gib = large_content_gib();
        let capacity_gib = if file_gib == 100 { 128 } else { 4 };
        let env = CampaignEnv::with_store(81, capacity_gib << 30, |_, ws, _| adapter(ws));
        let worker = env.open_volume_with_store("large-content", 64 << 20, adapter(env.ws));
        exercise_ext4_large_content(env, worker, file_gib, &uploaded, |env| adapter(env.ws));
    }

    fn large_content_gib() -> u64 {
        match std::env::var("VERSIONFS_EXT4_CONTENT_GIB").as_deref() {
            Err(std::env::VarError::NotPresent) | Ok("1") => 1,
            Ok("100") => 100,
            _ => panic!("set VERSIONFS_EXT4_CONTENT_GIB to 1 or 100"),
        }
    }

    fn exercise_ext4_large_content<M: DurableObjectStore + Send + 'static>(
        mut env: CampaignEnv<M>,
        volume: FilesystemWorker<M>,
        file_gib: u64,
        uploads: &AtomicU64,
        fresh_store: impl FnOnce(&CampaignEnv<M>) -> M,
    ) {
        use std::io::{Read, Write};
        use std::os::unix::fs::FileExt;
        use versionfs_sdk::linux_fs::{mount_ext4, unmount_ext4};

        const MIB: usize = 1 << 20;
        const MIB_PER_GIB: u64 = 1024;
        const EDIT: [u8; 4096] = [0xa5; 4096];
        const TAIL: [u8; 4096] = [0xb6; 4096];

        fn fill(chunk: &mut [u8], index: u64) {
            for (extent, data) in chunk
                .as_chunks_mut::<{ EXTENT_BYTES as usize }>()
                .0
                .iter_mut()
                .enumerate()
            {
                data[..8].copy_from_slice(
                    &(index * (MIB / EXTENT_BYTES as usize) as u64 + extent as u64).to_le_bytes(),
                );
            }
        }

        struct MeasuredVolume<M> {
            inner: FilesystemWorker<M>,
            write_bytes: u64,
            peak_dirty_extents: usize,
        }

        impl<M: DurableObjectStore> BlockDevice for MeasuredVolume<M> {
            fn geometry(&self) -> VolumeGeometry {
                self.inner.geometry()
            }

            fn supports_fua(&self) -> bool {
                self.inner.supports_fua()
            }

            fn dispatch(&mut self, request: BlockRequest<'_>) -> Result<BlockResponse, BlockError> {
                if let BlockRequest::Write { data, .. } = &request {
                    self.write_bytes += data.len() as u64;
                }
                let result = self.inner.dispatch(request);
                self.peak_dirty_extents =
                    self.peak_dirty_extents.max(self.inner.dirty_extent_count());
                result
            }
        }

        fn measure<M>(
            name: &str,
            application_bytes: u64,
            worker: &Mutex<MeasuredVolume<M>>,
            uploads: &AtomicU64,
            write: impl FnOnce(),
        ) {
            let before = {
                let mut worker = worker.lock().unwrap();
                worker.peak_dirty_extents = 0;
                worker.write_bytes
            };
            let uploaded_before = uploads.load(Ordering::Relaxed);
            let started = Instant::now();
            write();
            let elapsed = started.elapsed().as_secs_f64();
            let worker = worker.lock().unwrap();
            let device_bytes = worker.write_bytes - before;
            let dirty_bytes = worker.peak_dirty_extents * EXTENT_BYTES as usize;
            let upload_bytes = uploads.load(Ordering::Relaxed) - uploaded_before;
            assert!(device_bytes >= application_bytes);
            assert!(upload_bytes > 0);
            eprintln!(
                "{name}: {elapsed:.3}s, {application_bytes} application bytes, {device_bytes} device write bytes, {dirty_bytes} peak observed dirty bytes, {upload_bytes} submitted encoded bytes"
            );
        }

        let chunks = file_gib * MIB_PER_GIB;
        let mount = env.dir.0.join("mount");
        fs::create_dir(&mount).unwrap();
        let data_path = mount.join("large");
        let worker = Arc::new(Mutex::new(MeasuredVolume {
            inner: volume,
            write_bytes: 0,
            peak_dirty_extents: 0,
        }));
        with_ublk_device(Arc::clone(&worker), |device| {
            assert!(
                Command::new("mkfs.ext4")
                    .args([
                        "-F",
                        "-b",
                        "4096",
                        "-N",
                        "32768",
                        "-J",
                        "size=16",
                        "-E",
                        "nodiscard,lazy_itable_init=0,lazy_journal_init=0"
                    ])
                    .arg(device)
                    .status()
                    .unwrap()
                    .success()
            );
            mount_ext4(device, &mount).unwrap();
            let mut file = fs::File::create(&data_path).unwrap();
            measure("initial", chunks * MIB as u64, &worker, uploads, || {
                let mut chunk = vec![0x51; MIB];
                for index in 0..chunks {
                    fill(&mut chunk, index);
                    file.write_all(&chunk).unwrap();
                    if (index + 1).is_multiple_of(8) {
                        file.sync_all().unwrap();
                    }
                    if file_gib == 1 && (index + 1).is_multiple_of(128) {
                        eprintln!("written and synced {} MiB", index + 1);
                    }
                    if file_gib > 1 && (index + 1).is_multiple_of(5 * MIB_PER_GIB) {
                        eprintln!("written and synced {} GiB", (index + 1) / MIB_PER_GIB);
                    }
                }
            });
            measure("overwrite", EDIT.len() as u64, &worker, uploads, || {
                file.write_all_at(&EDIT, 0).unwrap();
                file.sync_all().unwrap();
            });
            drop(file);
            let mut file = fs::OpenOptions::new()
                .append(true)
                .open(&data_path)
                .unwrap();
            measure("append", TAIL.len() as u64, &worker, uploads, || {
                file.write_all(&TAIL).unwrap();
                file.sync_all().unwrap();
            });
            drop(file);
            unmount_ext4(&mount).unwrap();
        });
        drop(worker);
        fs::remove_dir_all(env.dir.0.join("barrier-large-content")).unwrap();

        let store = fresh_store(&env);
        let replacement = env.reattach_with_store("large-content-replacement", 230, store);
        with_ublk_device(Arc::new(Mutex::new(replacement)), |device| {
            assert!(
                Command::new("mount")
                    .args(["-t", "ext4", "-o", "ro,noload"])
                    .arg(device)
                    .arg(&mount)
                    .status()
                    .unwrap()
                    .success()
            );
            let started = Instant::now();
            let mut file = fs::File::open(&data_path).unwrap();
            assert_eq!(
                file.metadata().unwrap().len(),
                chunks * MIB as u64 + TAIL.len() as u64
            );
            let mut chunk = vec![0; MIB];
            let mut expected = vec![0x51; MIB];
            for index in 0..chunks {
                expected[..EDIT.len()].fill(0x51);
                fill(&mut expected, index);
                if index == 0 {
                    expected[..EDIT.len()].copy_from_slice(&EDIT);
                }
                file.read_exact(&mut chunk).unwrap();
                assert!(chunk == expected, "content mismatch at MiB {index}");
                if file_gib == 1 && (index + 1).is_multiple_of(128) {
                    eprintln!("verified {} MiB", index + 1);
                }
                if file_gib > 1 && (index + 1).is_multiple_of(5 * MIB_PER_GIB) {
                    eprintln!("verified {} GiB", (index + 1) / MIB_PER_GIB);
                }
            }
            let mut tail = [0; TAIL.len()];
            file.read_exact(&mut tail).unwrap();
            assert_eq!(tail, TAIL);
            drop(file);
            eprintln!(
                "full read-only verification: {:.3}s",
                started.elapsed().as_secs_f64()
            );
            unmount_ext4(&mount).unwrap();
        });
    }

    #[test]
    #[ignore = "requires privileged Linux ublk and an isolated ext4 mount on a disposable host"]
    fn ublk_ext4_checkpoint_mount_cache() {
        use versionfs_sdk::{
            linux_fs::{mount_ext4, unmount_ext4},
            object_cache::{CachedMapStore, WorkspaceObjectCache},
        };

        fn contents(index: u64) -> [u8; 16 * 1024] {
            let mut bytes = [0x72; 16 * 1024];
            bytes[..8].copy_from_slice(&index.to_le_bytes());
            bytes
        }

        let cache_adapter = |dir: &Path, ws, errors, name| {
            let backing = FaultyDirStore::new(dir, ws, errors);
            let cache = WorkspaceObjectCache::open(
                dir.parent().unwrap().join(name),
                ws,
                backing.proof_scope(),
                32 << 20,
            )
            .unwrap();
            CachedMapStore::new(backing, cache).unwrap()
        };
        let mut env = CampaignEnv::with_store(89, 4 << 30, |dir, ws, errors| {
            cache_adapter(dir, ws, errors, "setup-cache")
        });
        let mount = env.dir.0.join("mount");
        fs::create_dir(&mount).unwrap();
        let volume = env.open_volume_with_store(
            "mount-cache-seed",
            64 << 20,
            cache_adapter(
                &env.obj_dir,
                env.ws,
                Arc::clone(&env.failures),
                "seed-cache",
            ),
        );
        let worker = Arc::new(Mutex::new(volume));
        with_ublk_device(Arc::clone(&worker), |device| {
            assert!(
                Command::new("mkfs.ext4")
                    .args([
                        "-F",
                        "-b",
                        "4096",
                        "-N",
                        "32768",
                        "-J",
                        "size=16",
                        "-E",
                        "nodiscard,lazy_itable_init=0,lazy_journal_init=0"
                    ])
                    .arg(device)
                    .status()
                    .unwrap()
                    .success()
            );
            mount_ext4(device, &mount).unwrap();
            for index in 0..256 {
                fs::write(mount.join(format!("file-{index:03}")), contents(index)).unwrap();
            }
            unmount_ext4(&mount).unwrap();
        });
        let cut = env
            .coordinator("mount-cache-seed")
            .checkpoint(
                &mut worker.lock().unwrap(),
                &mut NoopProducerGate,
                &mut BlockCutOnlyBoundary,
                &CheckpointRequest::attached(CaptureMode::BlockCut, 1000),
                &[],
            )
            .unwrap();
        drop(worker);
        fs::remove_dir_all(env.dir.0.join("barrier-mount-cache-seed")).unwrap();

        let ctrl = env.control();
        let fork = ctrl
            .create_branch(
                OperationId::from_bytes(id16(180)),
                BranchId::from_bytes(id16(181)),
                "mount-cache-fork",
                cut.generation_id,
            )
            .unwrap();
        assert_eq!(fork.volume_root, cut.branch.volume_root);
        env.branch_id = fork.branch_id;
        let mut total_gets = [0; 2];
        for (index, (state, op)) in [("cold", 200), ("primed", 220)].into_iter().enumerate() {
            let store = cache_adapter(
                &env.obj_dir,
                env.ws,
                Arc::clone(&env.failures),
                "recovery-mount-cache",
            );
            let reads = Arc::clone(&store.backing().typed_gets);
            let started = Instant::now();
            let worker = env.reattach_with_store(state, op, store);
            let attach_us = started.elapsed().as_micros();
            let attach_gets = reads.load(Ordering::Relaxed);
            with_ublk_device(Arc::new(Mutex::new(worker)), |device| {
                let started = Instant::now();
                assert!(
                    Command::new("mount")
                        .args(["-t", "ext4", "-o", "ro,noload"])
                        .arg(device)
                        .arg(&mount)
                        .status()
                        .unwrap()
                        .success()
                );
                let mount_us = started.elapsed().as_micros();
                let after_mount = reads.load(Ordering::Relaxed);
                let started = Instant::now();
                let check = (|| -> std::io::Result<()> {
                    for file_index in (0..256).step_by(8) {
                        let bytes = fs::read(mount.join(format!("file-{file_index:03}")))?;
                        assert_eq!(bytes, contents(file_index));
                    }
                    Ok(())
                })();
                let read_us = started.elapsed().as_micros();
                let after_read = reads.load(Ordering::Relaxed);
                unmount_ext4(&mount).unwrap();
                check.unwrap();
                eprintln!(
                    "{state}: attach {attach_us} us / {attach_gets} GETs; mount {mount_us} us / {} GETs; read 32 files {read_us} us / {} GETs",
                    after_mount - attach_gets,
                    after_read - after_mount
                );
                total_gets[index] = after_read;
            });
        }
        assert!(total_gets[0] > total_gets[1]);
        assert_eq!(
            ctrl.get_branch(fork.branch_id).unwrap().volume_root,
            fork.volume_root
        );
    }

    fn wait_for_ublk_disk(mut check_running: impl FnMut()) -> PathBuf {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            check_running();
            let devices = ublk_disks();
            assert!(devices.len() <= 1, "requires exclusive ublk access");
            if let Some(device) = devices.into_iter().next()
                && fs::symlink_metadata(&device)
                    .is_ok_and(|metadata| metadata.file_type().is_block_device())
            {
                return device;
            }
            assert!(
                Instant::now() < deadline,
                "ublk block device did not appear"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn write_sector(directory: &Path, device: &Path, sector: u64, byte: u8, flags: &[&str]) {
        let input = directory.join("sector-input");
        fs::write(&input, vec![byte; SECTOR as usize]).unwrap();
        let output = Command::new("timeout")
            .args(["--kill-after=5s", "20s", "dd", "count=1"])
            .args(flags)
            .arg(format!("if={}", input.display()))
            .arg(format!("of={}", device.display()))
            .arg(format!("bs={SECTOR}"))
            .arg(format!("seek={sector}"))
            .output()
            .expect("run coreutils timeout and dd");
        assert!(
            output.status.success(),
            "kernel write at sector {sector} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    #[ignore = "kills a worker serving a disposable ublk device on an exclusive privileged Linux host"]
    fn ublk_sigkill_recovers_flushed_and_fua_sectors() {
        exercise_worker_loss(
            concat!(
                module_path!(),
                "::ublk_sigkill_recovers_flushed_and_fua_sectors"
            ),
            |directory, workspace| {
                FaultyDirStore::new(
                    &directory.join("objects"),
                    workspace,
                    Arc::new(OneShotFailures::default()),
                )
            },
        );
    }

    #[test]
    #[ignore = "requires privileged Linux ublk and a dedicated real Amazon S3 test bucket"]
    fn ublk_sigkill_recovers_flushed_and_fua_sectors_from_s3() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        exercise_worker_loss(
            concat!(
                module_path!(),
                "::ublk_sigkill_recovers_flushed_and_fua_sectors_from_s3"
            ),
            |_, workspace| {
                let store = S3ObjectStore::connect(real_s3_test_config()).unwrap();
                BlockingS3MapObjectStore::new(Arc::new(store), workspace, runtime.handle().clone())
            },
        );
    }

    #[test]
    #[ignore = "requires privileged Linux ublk and separate mount namespaces"]
    fn ublk_ext4_sigkill_after_freeze_recovers_capture_intent() {
        use versionfs_sdk::capture::RecoveredCapture;
        use versionfs_sdk::linux_fs::{
            LinuxFilesystemBoundary, format_ext4, mount_ext4, unmount_ext4,
        };

        struct StopAfterFreeze(PathBuf);

        impl FailureInjector for StopAfterFreeze {
            fn check(
                &self,
                point: FailurePoint,
            ) -> Result<(), versionfs_core::fault::InjectedFailure> {
                if point == FailurePoint::FilesystemFreezeAfter {
                    fs::write(&self.0, b"").unwrap();
                    loop {
                        thread::park();
                    }
                }
                Ok(())
            }
        }

        const CHILD: &str = "VERSIONFS_TEST_EXT4_FREEZE_CHILD";
        const PAYLOAD: &[u8] = b"ext4 write flushed during freeze";
        if let Some(path) = std::env::var_os(CHILD) {
            let parent = PathBuf::from(path);
            let env = CampaignEnv::new_with_capacity(96, 64 * 1024 * 1024);
            fs::write(
                parent.join("workspace"),
                env.dir.0.as_os_str().as_encoded_bytes(),
            )
            .unwrap();
            let mount = env.dir.0.join("mount");
            fs::create_dir(&mount).unwrap();
            let mut volume = env.open_volume("source", 64 * 1024 * 1024);
            let mut coordinator = CheckpointCoordinator::with_failures(
                FileCaptureJournal::open(env.dir.0.join("capture")).unwrap(),
                CaptureConfig::default(),
                Arc::new(StopAfterFreeze(parent.join("frozen"))),
            );
            let (sender, receiver) = mpsc::channel();
            with_ublk_device(
                Arc::new(Mutex::new(QueuedBlockDevice {
                    geometry: volume.geometry(),
                    requests: sender,
                })),
                |device| {
                    let mut boundary = MountedCheckpoint {
                        mount: &mount,
                        requests: &receiver,
                        boundary_time: Duration::ZERO,
                        thaw_time: Duration::ZERO,
                    };
                    boundary.drive(&mut volume, || {
                        format_ext4(device, true).unwrap();
                        mount_ext4(device, &mount).unwrap();
                        fs::write(mount.join("captured"), PAYLOAD).unwrap();
                    });
                    let result = coordinator.checkpoint(
                        &mut volume,
                        &mut NoopProducerGate,
                        &mut boundary,
                        &CheckpointRequest::attached(
                            CaptureMode::FilesystemFrozen,
                            1_700_000_000_001,
                        ),
                        &[],
                    );
                    panic!("capture returned before SIGKILL: {result:?}");
                },
            );
            return;
        }

        let parent = TempDir::new();
        let mut child = WorkerProcess(
            Command::new("unshare")
                .args(["--mount", "--propagation", "private"])
                .arg(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "--ignored",
                    "--nocapture",
                    "kernel_worker_loss::ublk_ext4_sigkill_after_freeze_recovers_capture_intent",
                ])
                .env(CHILD, &parent.0)
                .env("TMPDIR", &parent.0)
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        while !parent.0.join("frozen").exists() {
            assert!(
                child.0.try_wait().unwrap().is_none() && Instant::now() < deadline,
                "child did not reach real freeze"
            );
            thread::sleep(Duration::from_millis(20));
        }
        child.0.kill().unwrap();
        assert_eq!(child.0.wait().unwrap().signal(), Some(9));
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ublk_disks().is_empty() {
            assert!(Instant::now() < deadline, "stale ublk device after SIGKILL");
            thread::sleep(Duration::from_millis(20));
        }

        let directory = PathBuf::from(fs::read_to_string(parent.0.join("workspace")).unwrap());
        let authority = reopen_authority(&directory);
        let owner =
            start_authority_owner(authority.as_ref(), OperationId::from_bytes(id16(240))).unwrap();
        let workspace = WorkspaceId::from_bytes(id16(96));
        let store = FaultyDirStore::new(
            &directory.join("objects"),
            workspace,
            Arc::new(OneShotFailures::default()),
        );
        let control = WorkspaceControl::new(
            authority,
            workspace,
            store.proof_scope(),
            PrincipalId::from_bytes(id16(97)),
            owner,
        );
        let capture_path = directory.join("capture");
        let mut journal = FileCaptureJournal::open(&capture_path).unwrap();
        let pending = journal
            .load_pending()
            .unwrap()
            .expect("persisted freeze intent");
        assert!(pending.freeze_active);
        let mount = directory.join("mount");
        let mut coordinator = CheckpointCoordinator::new(journal, CaptureConfig::default());
        let recovered = coordinator
            .recover_pending_capture_detached(
                &control,
                &mut NoopProducerGate,
                &mut LinuxFilesystemBoundary::new(&mount),
            )
            .unwrap();
        assert!(
            matches!(recovered, RecoveredCapture::Aborted { capture_id, .. }
            if capture_id == pending.capture_id)
        );
        drop(coordinator);
        assert!(
            FileCaptureJournal::open(capture_path)
                .unwrap()
                .load_pending()
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            control.get_operation(pending.capture_id).unwrap(),
            OperationState::Aborted
        ));

        let branch_id = BranchId::from_bytes(id16(10));
        let branch = control.get_branch(branch_id).unwrap();
        assert_eq!(branch.head, GenerationId::from_bytes(id16(12)));
        assert!(branch.capture.is_none());
        let grant = control
            .force_acquire_writer(
                OperationId::from_bytes(id16(241)),
                branch_id,
                branch.revision,
                branch.writer_epoch,
            )
            .unwrap();
        let attachment = AttachmentId::from_bytes(id16(242));
        control
            .attach_volume(
                OperationId::from_bytes(id16(243)),
                branch_id,
                branch.revision,
                grant,
                attachment,
                ProtectionId::from_bytes(id16(244)),
            )
            .unwrap();
        let volume = DurableVolume::open(
            store,
            control,
            FileBarrierJournal::open(directory.join("replacement")).unwrap(),
            branch_id,
            grant,
            attachment,
            64 * 1024 * 1024,
        )
        .unwrap();
        with_ublk_device(Arc::new(Mutex::new(volume)), |device| {
            mount_ext4(device, &mount).unwrap();
            let bytes = fs::read(mount.join("captured"));
            unmount_ext4(&mount).unwrap();
            assert_eq!(bytes.unwrap(), PAYLOAD);
        });
    }

    fn crash_workspace(directory: &Path) -> WorkspaceId {
        let digest = Sha256::digest(directory.as_os_str().as_encoded_bytes());
        WorkspaceId::from_bytes(digest[..16].try_into().unwrap())
    }

    fn reopen_authority(directory: &Path) -> Arc<ToyKvMetadataAuthority> {
        Arc::new(
            ToyKvMetadataAuthority::open_with(
                directory.join("meta"),
                Arc::new(TestClock::new(1_000_000_000)),
                Arc::new(OneShotFailures::default()),
            )
            .unwrap(),
        )
    }

    fn exercise_worker_loss<M: DurableObjectStore + Send + 'static>(
        full_test_name: &str,
        make_store: impl FnOnce(&Path, WorkspaceId) -> M,
    ) {
        // libtest names include the module, but omit the integration crate name.
        let test_name = full_test_name.split_once("::").unwrap().1;
        let branch_id = BranchId::from_bytes(id16(10));
        let principal = PrincipalId::from_bytes(id16(91));
        assert!(
            Path::new("/dev/ublk-control").exists(),
            "load the ublk driver first"
        );
        assert!(ublk_disks().is_empty(), "requires exclusive ublk access");

        if let Some(path) = std::env::var_os(CHILD_DIR) {
            let directory = PathBuf::from(path);
            let workspace = crash_workspace(&directory);
            let mut store = make_store(&directory, workspace);
            let authority = reopen_authority(&directory);
            let owner =
                start_authority_owner(authority.as_ref(), OperationId::from_bytes(id16(250)))
                    .unwrap();
            let control =
                WorkspaceControl::new(authority, workspace, store.proof_scope(), principal, owner);
            let attachment = AttachmentId::from_bytes(id16(15));
            let grant = initialize_campaign_volume(
                &mut store,
                &control,
                branch_id,
                attachment,
                4 * u64::from(EXTENT_BYTES),
            );
            let initial = control.get_branch(branch_id).unwrap();
            fs::write(
                directory.join("initial-revision"),
                initial.revision.to_string(),
            )
            .unwrap();
            let volume = RecordNativeFua {
                inner: DurableVolume::open(
                    store,
                    control,
                    FileBarrierJournal::open(directory.join("barrier-crashed")).unwrap(),
                    branch_id,
                    grant,
                    attachment,
                    4 * EXTENT_BYTES as usize,
                )
                .unwrap(),
                marker: directory.join("native-fua"),
            };
            let (_shutdown, receiver) = mpsc::channel();
            let result = run_device("versionfs-sigkill", Arc::new(Mutex::new(volume)), receiver);
            panic!("ublk worker exited before SIGKILL: {result:?}");
        }

        let directory = TempDir::new();
        let mut worker = WorkerProcess(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "--ignored", "--nocapture", test_name])
                .env(CHILD_DIR, &directory.0)
                .spawn()
                .expect("spawn the crash-test worker"),
        );
        let device = wait_for_ublk_disk(|| {
            assert!(
                worker.0.try_wait().unwrap().is_none(),
                "worker exited during ublk startup"
            );
        });

        write_sector(
            &directory.0,
            &device,
            0,
            0x71,
            &["oflag=direct", "conv=fdatasync"],
        );
        write_sector(&directory.0, &device, 1, 0x92, &["oflag=direct"]);
        write_sector(&directory.0, &device, 2, 0xa3, &["oflag=direct,dsync"]);
        assert!(
            directory.0.join("native-fua").is_file(),
            "kernel did not send native FUA"
        );
        write_sector(&directory.0, &device, 3, 0xb2, &["oflag=direct"]);

        worker.0.kill().unwrap();
        assert_eq!(
            worker.0.wait().unwrap().signal(),
            Some(9),
            "expected SIGKILL"
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ublk_disks().is_empty() {
            assert!(
                Instant::now() < deadline,
                "ublk device survived worker death"
            );
            thread::sleep(Duration::from_millis(20));
        }
        fs::remove_dir_all(directory.0.join("barrier-crashed")).unwrap();

        let authority = reopen_authority(&directory.0);
        let owner =
            start_authority_owner(authority.as_ref(), OperationId::from_bytes(id16(240))).unwrap();
        let workspace = crash_workspace(&directory.0);
        let store = make_store(&directory.0, workspace);
        let control =
            WorkspaceControl::new(authority, workspace, store.proof_scope(), principal, owner);
        eprintln!("Verifying persisted workspace {workspace}");
        let persisted = control.get_branch(branch_id).unwrap();
        assert_eq!(persisted.head, GenerationId::from_bytes(id16(12)));
        let initial_revision: u64 = fs::read_to_string(directory.0.join("initial-revision"))
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(
            persisted.revision,
            initial_revision + 2,
            "only the FLUSH and FUA may move the live root"
        );
        let grant = control
            .force_acquire_writer(
                OperationId::from_bytes(id16(241)),
                branch_id,
                persisted.revision,
                persisted.writer_epoch,
            )
            .unwrap();
        let attachment = AttachmentId::from_bytes(id16(242));
        control
            .attach_volume(
                OperationId::from_bytes(id16(243)),
                branch_id,
                persisted.revision,
                grant,
                attachment,
                ProtectionId::from_bytes(id16(244)),
            )
            .unwrap();
        let mut recovered = DurableVolume::open(
            store,
            control,
            FileBarrierJournal::open(directory.0.join("barrier-replacement")).unwrap(),
            branch_id,
            grant,
            attachment,
            4 * EXTENT_BYTES as usize,
        )
        .unwrap();
        let expected = [0x71, 0x92, 0xa3, 0]
            .into_iter()
            .flat_map(|byte| std::iter::repeat_n(byte, SECTOR as usize))
            .collect::<Vec<_>>();
        assert_eq!(
            recovered
                .dispatch(BlockRequest::Read {
                    offset: 0,
                    length: 4 * SECTOR
                })
                .unwrap(),
            BlockResponse::Read(expected)
        );
    }
}
