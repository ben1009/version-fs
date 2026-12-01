//! P12 deterministic qualification tests for deferred P11 race and capacity gates:
//! - Concurrent mark-only GC report vs `pin_generation` / `open_generation` / `create_branch` with
//!   deterministic `Snapshot` pause proving snapshot isolation and zero deletions
//! - `GcSpillBudget` exhaustion across `DiskSpillVisitedSet` + `DiskSpillWorkQueue`
//! - `WorkspaceObjectCache` capacity eviction preserving clean reads without data loss

#![cfg(unix)]

use std::{
    net::TcpListener,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use versionfs_core::{
    control::{WorkspaceControl, start_authority_owner},
    fault::NoFailures,
    format::{CaptureMode, EXTENT_BYTES, ObjectRef, ObjectType, VolumeGeometry, encode_object},
    gc::{DiskSpillVisitedSet, DiskSpillWorkQueue, GcError, GcReportBudget, GcSpillBudget},
    identity::{
        AttachmentId, BranchId, GenerationId, ObjectId, ObjectStoreScopeId, OperationId, PinId,
        PrincipalId, ProtectionId, VolumeBoundaryId, WorkspaceId,
    },
    metadata::{
        MetadataAuthority, MetadataCursor, MetadataError, MetadataPage, MetadataTxn,
        MutationIdentity, ReconciledOutcome,
    },
    persistent_map::{DurableObjectStore, MapObjectStore},
    rpc::RpcAuth,
    time::{Clock, MonotonicTime},
};
use versionfs_sdk::{
    barrier::{DurableVolume, FileBarrierJournal},
    capture::{
        BlockCutOnlyBoundary, CaptureConfig, CheckpointCoordinator, CheckpointRequest,
        FileCaptureJournal, NoopProducerGate,
    },
    client::{ServiceClient, ServiceEndpoint},
    logs::NativeControl,
    object_cache::{CachedMapStore, WorkspaceObjectCache},
    volume::{BlockDevice, BlockRequest},
};
use versionfs_service::{
    object_store::{DirectoryObjectStore, ObjectStore, ObjectStoreError},
    service::{ServiceConfig, WorkspaceService, serve_tcp},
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
            "versionfs-p12-qual-{}-{nanos}-{id}",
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

struct TestClock(AtomicU64);

impl TestClock {
    fn new(nanos: u64) -> Self {
        Self(AtomicU64::new(nanos))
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

#[derive(Clone)]
struct DirMapStore {
    rt: Arc<tokio::runtime::Runtime>,
    inner: Arc<DirectoryObjectStore>,
    ws: WorkspaceId,
    scope: ObjectStoreScopeId,
}

impl DirMapStore {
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
        }
    }
}

impl MapObjectStore for DirMapStore {
    fn proof_scope(&self) -> ObjectStoreScopeId {
        self.scope
    }

    fn get(&self, _id: ObjectId) -> Result<Option<Vec<u8>>, String> {
        Ok(None)
    }

    fn get_ref(&self, reference: ObjectRef) -> Result<Option<Vec<u8>>, String> {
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

impl DurableObjectStore for DirMapStore {
    fn put_durable(&mut self, _reference: ObjectRef, encoded: &[u8]) -> Result<(), String> {
        self.rt
            .block_on(self.inner.put(self.ws, encoded))
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

#[derive(Default)]
struct ScanPauseGate {
    arm_pause: bool,
    paused: bool,
    released: bool,
}

struct SnapshotPauseAuthority {
    inner: Arc<ToyKvMetadataAuthority>,
    gate: Mutex<ScanPauseGate>,
    cv: Condvar,
}

impl SnapshotPauseAuthority {
    fn new(inner: Arc<ToyKvMetadataAuthority>) -> Self {
        Self {
            inner,
            gate: Mutex::new(ScanPauseGate::default()),
            cv: Condvar::new(),
        }
    }

    fn arm_next_scan_pause(&self) {
        let mut g = self.gate.lock().unwrap();
        g.arm_pause = true;
        g.paused = false;
        g.released = false;
    }

    fn wait_until_scan_paused(&self) {
        let mut g = self.gate.lock().unwrap();
        while !g.paused {
            g = self.cv.wait(g).unwrap();
        }
    }

    fn release_scan(&self) {
        let mut g = self.gate.lock().unwrap();
        g.released = true;
        self.cv.notify_all();
    }
}

impl MetadataAuthority for SnapshotPauseAuthority {
    type Snapshot = <ToyKvMetadataAuthority as MetadataAuthority>::Snapshot;

    fn now(&self) -> MonotonicTime {
        self.inner.now()
    }

    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, MetadataError> {
        self.inner.get(key)
    }

    fn transact<R, F>(&self, op: MutationIdentity<'_>, body: F) -> Result<R, MetadataError>
    where
        F: FnMut(&mut dyn MetadataTxn) -> Result<R, MetadataError>,
    {
        self.inner.transact(op, body)
    }

    fn reconcile_unknown(
        &self,
        op: MutationIdentity<'_>,
    ) -> Result<ReconciledOutcome, MetadataError> {
        self.inner.reconcile_unknown(op)
    }

    fn snapshot(&self) -> Result<Self::Snapshot, MetadataError> {
        self.inner.snapshot()
    }

    fn scan_prefix(
        &self,
        snapshot: &Self::Snapshot,
        prefix: &[u8],
        cursor: Option<&MetadataCursor>,
        limit: std::num::NonZeroUsize,
    ) -> Result<MetadataPage, MetadataError> {
        {
            let mut g = self.gate.lock().unwrap();
            if g.arm_pause {
                g.arm_pause = false;
                g.paused = true;
                self.cv.notify_all();
                while !g.released {
                    g = self.cv.wait(g).unwrap();
                }
            }
        }
        self.inner.scan_prefix(snapshot, prefix, cursor, limit)
    }
}

#[test]
fn p12_concurrent_report_vs_pin_and_read_preserves_snapshot_and_zero_deletions() {
    let dir = TempDir::new();
    let meta_dir = dir.0.join("meta");
    let obj_dir = dir.0.join("objects");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let clock = Arc::new(TestClock::new(1_000_000_000));
    let raw_auth = Arc::new(
        ToyKvMetadataAuthority::open_with(
            &meta_dir,
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(NoFailures),
        )
        .unwrap(),
    );
    let authority = Arc::new(SnapshotPauseAuthority::new(raw_auth));
    let incarnation =
        start_authority_owner(authority.as_ref(), OperationId::from_bytes(id16(250))).unwrap();
    let object_store = Arc::new(DirectoryObjectStore::open(&obj_dir).unwrap());
    let service = Arc::new(WorkspaceService::new(
        Arc::clone(&authority),
        incarnation,
        Arc::clone(&object_store),
        rt.handle().clone(),
        ServiceConfig::new(b"test-token".to_vec()),
    ));

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let server_svc = Arc::clone(&service);
    let server_shutdown = Arc::clone(&shutdown);
    let handle = std::thread::spawn(move || {
        let _ = serve_tcp(server_svc, listener, server_shutdown);
    });

    let ws = WorkspaceId::from_bytes(id16(10));
    let principal = PrincipalId::from_bytes(id16(11));
    let endpoint = ServiceEndpoint::Tcp(addr);
    let client = ServiceClient::connect(
        endpoint.clone(),
        RpcAuth {
            workspace_id: ws,
            principal_id: principal,
            auth_token: b"test-token".to_vec(),
        },
    )
    .unwrap();

    let main_branch = BranchId::from_bytes(id16(12));
    let gen1 = GenerationId::from_bytes(id16(13));
    let init = client
        .create_empty_workspace(
            OperationId::from_bytes(id16(14)),
            gen1,
            VolumeBoundaryId::from_bytes(id16(15)),
            VolumeGeometry::new(2 * u64::from(EXTENT_BYTES)).unwrap(),
            1_700_000_000_000,
            main_branch,
            "main",
            60_000,
            OperationId::from_bytes(id16(16)),
            OperationId::from_bytes(id16(17)),
            AttachmentId::from_bytes(id16(18)),
            ProtectionId::from_bytes(id16(19)),
        )
        .unwrap();

    // Publish a detached Generation `gen_victim` with a distinct extent object. Before the
    // report snapshot, `gen_victim` is retained (`eligible() == true`). While the report is
    // paused holding its snapshot, we mark `gen_victim` unretained and concurrently pin/read/fork
    // `gen1`: report1 must still see `gen_victim` as reachable (snapshot isolation), whereas
    // report2 after the mutation must see `gen_victim` as unreachable!
    let ctrl = WorkspaceControl::new(
        Arc::clone(&authority),
        ws,
        object_store.scope_id(ws),
        principal,
        incarnation,
    );
    let map_store = DirMapStore::new(&obj_dir, ws);
    let mut vol = DurableVolume::open(
        map_store.clone(),
        ctrl,
        FileBarrierJournal::open(dir.0.join("barrier")).unwrap(),
        main_branch,
        init.writer_grant,
        init.attachment.attachment_id,
        2 * EXTENT_BYTES as usize,
    )
    .unwrap();
    vol.dispatch(BlockRequest::Write {
        offset: 0,
        data: &[0xE7; 4096],
        fua: false,
    })
    .unwrap();
    let mut coord = CheckpointCoordinator::new(
        FileCaptureJournal::open(dir.0.join("capture")).unwrap(),
        CaptureConfig::default(),
    );
    let mut producers = NoopProducerGate;
    let mut boundary = BlockCutOnlyBoundary;
    let victim_pub = coord
        .checkpoint(
            &mut vol,
            &mut producers,
            &mut boundary,
            &CheckpointRequest::detached(CaptureMode::BlockCut, 10_000),
            &[],
        )
        .unwrap();
    let gen_victim = victim_pub.generation_id;
    let victim_seed = client.get_generation(gen_victim).unwrap();
    drop(vol);

    // Arm the deterministic snapshot pause: the report thread will capture its Snapshot and pause
    // inside `scan_prefix` before enumerating roots.
    authority.arm_next_scan_pause();
    let report_client = ServiceClient::connect(
        endpoint.clone(),
        RpcAuth {
            workspace_id: ws,
            principal_id: principal,
            auth_token: b"test-token".to_vec(),
        },
    )
    .unwrap();
    let report_thread = std::thread::spawn(move || {
        report_client
            .collect_report(
                OperationId::from_bytes(id16(30)),
                Some(GcReportBudget::default()),
            )
            .unwrap()
    });

    // Wait until the report has fixed its Snapshot, then concurrently mark `gen_victim`
    // unretained and pin/open-read/fork `gen1` while the report is paused.
    authority.wait_until_scan_paused();
    let ctrl_mut = WorkspaceControl::new(
        Arc::clone(&authority),
        ws,
        object_store.scope_id(ws),
        principal,
        incarnation,
    );
    ctrl_mut
        .mark_generation_unretained(OperationId::from_bytes(id16(39)), gen_victim)
        .unwrap();
    client
        .pin_generation(
            OperationId::from_bytes(id16(31)),
            gen1,
            PinId::from_bytes(id16(36)),
        )
        .unwrap();
    let _read_deadline = client
        .open_generation(
            OperationId::from_bytes(id16(32)),
            gen1,
            ProtectionId::from_bytes(id16(33)),
        )
        .unwrap();
    let forked = BranchId::from_bytes(id16(34));
    client
        .create_branch(OperationId::from_bytes(id16(35)), forked, "p12-fork", gen1)
        .unwrap();
    authority.release_scan();

    // Report 1 must reflect the pre-mutation Snapshot (seeing `gen_victim` as retained/reachable)
    // rather than the post-snapshot `mark_generation_unretained`.
    let report1 = report_thread.join().unwrap();
    assert_eq!(
        report1.unreachable_objects, 0,
        "report1 must reflect pre-mutation snapshot where gen_victim was still retained"
    );

    // `gen_victim` descriptor and volume root must remain intact on disk (zero deletions), while a
    // subsequent report after `mark_generation_unretained` sees `unreachable_objects > 0`.
    assert!(map_store.get_ref(victim_seed.descriptor).unwrap().is_some());
    assert!(
        map_store
            .get_ref(victim_seed.roots.volume)
            .unwrap()
            .is_some()
    );
    let report2 = client
        .collect_report(
            OperationId::from_bytes(id16(38)),
            Some(GcReportBudget::default()),
        )
        .unwrap();
    assert!(
        report2.unreachable_objects > 0,
        "report2 after unretain must observe gen_victim objects as unreachable"
    );

    client
        .close_protection(
            OperationId::from_bytes(id16(37)),
            ProtectionId::from_bytes(id16(33)),
        )
        .unwrap();

    shutdown.store(true, Ordering::SeqCst);
    let _ = std::net::TcpStream::connect(addr);
    let _ = handle.join();
}

#[test]
fn p12_spill_budget_and_cache_capacity_exhaustion_preserve_writers_and_state() {
    struct CountingMapStore {
        inner: DirMapStore,
        backing_gets: Arc<AtomicU64>,
    }

    impl MapObjectStore for CountingMapStore {
        fn proof_scope(&self) -> ObjectStoreScopeId {
            self.inner.proof_scope()
        }

        fn get(&self, id: ObjectId) -> Result<Option<Vec<u8>>, String> {
            self.backing_gets.fetch_add(1, Ordering::Relaxed);
            self.inner.get(id)
        }

        fn get_ref(&self, reference: ObjectRef) -> Result<Option<Vec<u8>>, String> {
            self.backing_gets.fetch_add(1, Ordering::Relaxed);
            self.inner.get_ref(reference)
        }

        fn put(&mut self, id: ObjectId, bytes: Vec<u8>) -> Result<(), String> {
            self.inner.put(id, bytes)
        }
    }

    let dir = TempDir::new();

    // 1. Shared GcSpillBudget (112 bytes): each structure can spill once individually, but their
    // combined spills hit `GcError::SpillIo` while preserving already-accepted entries.
    let budget = GcSpillBudget::new(112);
    let mut visited =
        DiskSpillVisitedSet::new_with_budget(dir.0.join("visited"), 1, budget.clone()).unwrap();
    let mut queue =
        DiskSpillWorkQueue::new_with_budget(dir.0.join("queue"), 1, budget.clone()).unwrap();

    let id1 = ObjectId::from_bytes([1; 32]);
    let id2 = ObjectId::from_bytes([2; 32]);
    assert!(visited.insert(id1).unwrap());
    assert!(visited.insert(id2).unwrap());
    let used_after_visited = budget.used_bytes();
    assert!(used_after_visited > 0 && used_after_visited <= 112);

    let obj1 = ObjectRef {
        object_type: ObjectType::Extent,
        object_id: ObjectId::from_bytes([11; 32]),
        encoded_len: 4096,
    };
    let obj2 = ObjectRef {
        object_type: ObjectType::Extent,
        object_id: ObjectId::from_bytes([12; 32]),
        encoded_len: 4096,
    };
    let obj3 = ObjectRef {
        object_type: ObjectType::Extent,
        object_id: ObjectId::from_bytes([13; 32]),
        encoded_len: 4096,
    };
    queue.push(obj1).unwrap();
    // Combined spills exceed 112 bytes and must fail with SpillIo without corrupting prior state.
    let mut hit_err = false;
    for candidate in [obj2, obj3] {
        if matches!(queue.push(candidate), Err(GcError::SpillIo(_))) {
            hit_err = true;
            break;
        }
    }
    assert!(hit_err, "combined shared spill budget must return SpillIo");
    assert!(visited.contains(&id1).unwrap());
    assert!(visited.contains(&id2).unwrap());
    let popped = queue.pop().unwrap();
    assert!(popped == Some(obj1) || popped == Some(obj2));

    // 2. WorkspaceObjectCache with a 16 KiB capacity evicts LRU entries cleanly when exceeded
    // while keeping refreshed MRU entries cached.
    let obj_dir = dir.0.join("objects");
    let cache_dir = dir.0.join("cache");
    let ws = WorkspaceId::from_bytes(id16(50));
    let mut backing = DirMapStore::new(&obj_dir, ws);
    let scope = backing.proof_scope();

    let mut refs = Vec::new();
    for i in 0..4_u8 {
        let payload = vec![i.wrapping_add(1); 4096];
        let encoded = encode_object(ObjectType::Extent, &payload).unwrap();
        let reference = ObjectRef::from_encoded(&encoded).unwrap();
        backing.put(reference.object_id, encoded).unwrap();
        refs.push(reference);
    }

    let backing_gets = Arc::new(AtomicU64::new(0));
    let counting = CountingMapStore {
        inner: backing,
        backing_gets: Arc::clone(&backing_gets),
    };
    let cache = WorkspaceObjectCache::open(&cache_dir, ws, scope, 16 * 1024).unwrap();
    let cached = CachedMapStore::new(counting, cache).unwrap();

    // Fill cache with 3 x ~4 KiB entries (0, 1, 2).
    for reference in &refs[0..3] {
        let fetched = cached.get_ref(*reference).unwrap().unwrap();
        reference.verify(&fetched).unwrap();
    }
    let gets_after_fill = backing_gets.load(Ordering::Relaxed);
    assert_eq!(gets_after_fill, 3);

    // Re-read entry 0 (cache hit -> refreshes LRU position so entry 1 becomes LRU).
    let _ = cached.get_ref(refs[0]).unwrap().unwrap();
    assert_eq!(backing_gets.load(Ordering::Relaxed), gets_after_fill);

    // Insert entry 3 (~4 KiB) + 4th entry (~16.4 KiB > 16 KiB), forcing LRU eviction of entry 1.
    let _ = cached.get_ref(refs[3]).unwrap().unwrap();
    assert_eq!(backing_gets.load(Ordering::Relaxed), gets_after_fill + 1);

    // Entry 0 (refreshed) remains a cache hit; entry 1 (LRU) was evicted and triggers a backing
    // read.
    let gets_before_mru = backing_gets.load(Ordering::Relaxed);
    let _ = cached.get_ref(refs[0]).unwrap().unwrap();
    assert_eq!(backing_gets.load(Ordering::Relaxed), gets_before_mru);

    let fetched_1 = cached.get_ref(refs[1]).unwrap().unwrap();
    refs[1].verify(&fetched_1).unwrap();
    assert_eq!(backing_gets.load(Ordering::Relaxed), gets_before_mru + 1);
}
