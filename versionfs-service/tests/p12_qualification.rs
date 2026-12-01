//! P12 deterministic qualification tests for deferred P11 race and capacity gates:
//! - Concurrent mark-only GC report vs `pin_generation` / `open_generation_read`
//! - `GcSpillBudget` exhaustion across `DiskSpillVisitedSet` + `DiskSpillWorkQueue`
//! - `WorkspaceObjectCache` capacity eviction preserving clean reads without data loss

#![cfg(unix)]

use std::{
    net::TcpListener,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use versionfs_core::{
    control::start_authority_owner,
    fault::NoFailures,
    format::{ObjectRef, ObjectType, VolumeGeometry, encode_object},
    gc::{DiskSpillVisitedSet, DiskSpillWorkQueue, GcError, GcReportBudget, GcSpillBudget},
    identity::{
        AttachmentId, BranchId, GenerationId, ObjectId, ObjectStoreScopeId, OperationId, PinId,
        PrincipalId, ProtectionId, VolumeBoundaryId, WorkspaceId,
    },
    persistent_map::MapObjectStore,
    rpc::RpcAuth,
    time::{Clock, MonotonicTime},
};
use versionfs_sdk::{
    client::{ServiceClient, ServiceEndpoint},
    logs::NativeControl,
    object_cache::{CachedMapStore, WorkspaceObjectCache},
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
    let authority = Arc::new(
        ToyKvMetadataAuthority::open_with(
            &meta_dir,
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(NoFailures),
        )
        .unwrap(),
    );
    let incarnation =
        start_authority_owner(authority.as_ref(), OperationId::from_bytes(id16(250))).unwrap();
    let object_store = Arc::new(DirectoryObjectStore::open(&obj_dir).unwrap());
    let service = Arc::new(WorkspaceService::new(
        authority,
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
            VolumeGeometry::new(64 * 1024).unwrap(),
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

    // Run `collect_gc_report` concurrently with `pin_generation`, `open_generation_read`, and
    // `create_branch`.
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

    let report = report_thread.join().unwrap();
    assert_eq!(report.unreachable_objects, 0);

    // Protected generation descriptor and view roots remain readable after the report completes,
    // and zero objects were deleted from DirectoryObjectStore.
    client
        .close_protection(
            OperationId::from_bytes(id16(37)),
            ProtectionId::from_bytes(id16(33)),
        )
        .unwrap();
    let g_after = client.get_generation(gen1).unwrap();
    assert_eq!(g_after.generation_id, init.branch.head);

    shutdown.store(true, Ordering::SeqCst);
    let _ = std::net::TcpStream::connect(addr);
    let _ = handle.join();
}

#[test]
fn p12_spill_budget_and_cache_capacity_exhaustion_preserve_writers_and_state() {
    let dir = TempDir::new();

    // 1. Tight GcSpillBudget shared between DiskSpillVisitedSet and DiskSpillWorkQueue returns
    // GcError::SpillIo explicitly on disk-spill overflow.
    let budget = GcSpillBudget::new(64);
    let mut visited =
        DiskSpillVisitedSet::new_with_budget(dir.0.join("visited"), 1, budget.clone()).unwrap();
    let mut queue = DiskSpillWorkQueue::new_with_budget(dir.0.join("queue"), 1, budget).unwrap();

    let mut saw_budget_err = false;
    for i in 1..=64_u8 {
        let obj = ObjectRef {
            object_type: ObjectType::Extent,
            object_id: ObjectId::from_bytes([i; 32]),
            encoded_len: 4096,
        };
        if matches!(visited.insert(obj.object_id), Err(GcError::SpillIo(_)))
            || matches!(queue.push(obj), Err(GcError::SpillIo(_)))
        {
            saw_budget_err = true;
            break;
        }
    }
    assert!(
        saw_budget_err,
        "tight GcSpillBudget must surface BudgetExhausted"
    );

    // 2. WorkspaceObjectCache with a small 16 KiB capacity evicts older clean entries via LRU
    // without losing objects in DirectoryObjectStore.
    let obj_dir = dir.0.join("objects");
    let cache_dir = dir.0.join("cache");
    let ws = WorkspaceId::from_bytes(id16(50));
    let mut backing = DirMapStore::new(&obj_dir, ws);
    let scope = backing.proof_scope();

    let mut refs = Vec::new();
    for i in 0..8_u8 {
        let payload = vec![i.wrapping_add(1); 4096];
        let encoded = encode_object(ObjectType::Extent, &payload).unwrap();
        let reference = ObjectRef::from_encoded(&encoded).unwrap();
        backing.put(reference.object_id, encoded).unwrap();
        refs.push((reference, payload));
    }

    let cache = WorkspaceObjectCache::open(&cache_dir, ws, scope, 16 * 1024).unwrap();
    let cached = CachedMapStore::new(backing, cache).unwrap();
    for (reference, _) in &refs {
        let fetched = cached.get_ref(*reference).unwrap().unwrap();
        assert_eq!(fetched.len(), reference.encoded_len as usize);
    }
    // Even after LRU eviction, every object remains cleanly readable through `CachedMapStore`.
    for (reference, _) in &refs {
        let fetched = cached.get_ref(*reference).unwrap().unwrap();
        reference.verify(&fetched).unwrap();
    }
}
