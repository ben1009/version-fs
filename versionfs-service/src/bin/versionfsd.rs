//! Standalone `versionfsd` service daemon backed by `ToyKvMetadataAuthority`
//! and a configured immutable [`ObjectStore`] backend (`directory`, `gcs`, or `s3`).

use std::collections::HashSet;
use std::net::TcpListener;
use std::num::NonZeroUsize;
#[cfg(unix)]
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use versionfs_core::control::start_authority_owner;
use versionfs_core::identity::{OperationId, PrincipalId, WorkspaceId};
use versionfs_core::metadata::{MetadataAuthority, MetadataError, MutationIdentity};
use versionfs_service::object_store::{
    DirectoryObjectStore, GcsObjectStore, GcsObjectStoreConfig, ObjectStore, S3ObjectStore,
    S3ObjectStoreConfig,
};
#[cfg(unix)]
use versionfs_service::service::serve_unix;
use versionfs_service::service::{ServiceConfig, WorkspaceService, serve_tcp};
use versionfs_service::toy_kv_metadata::ToyKvMetadataAuthority;

const OBJECT_NAMESPACE_KEY: &[u8] = b"\x01versionfs\x00\x01service/object_namespace";
const OBJECT_NAMESPACE_OP_ID: &[u8] = b"versionfsd/object_namespace/op";
const OBJECT_NAMESPACE_OUTCOME_KEY: &[u8] =
    b"\x01versionfs\x00\x01service/object_namespace/outcome";
const WORKSPACE_KEY_PREFIX: &[u8] = b"\x01versionfs\x00\x01workspace/";

#[derive(Clone, Debug, Eq, PartialEq)]
enum ObjectBackendConfig {
    Directory {
        object_dir: PathBuf,
    },
    Gcs {
        bucket: String,
        deployment_prefix: String,
        service_account_path: Option<String>,
    },
    S3 {
        bucket: String,
        deployment_prefix: String,
    },
}

#[derive(Debug, Eq, PartialEq)]
struct DaemonCliArgs {
    metadata_dir: PathBuf,
    backend: ObjectBackendConfig,
    listen: String,
    auth_token: String,
    owner_op_id: Option<OperationId>,
    deny_provenance: HashSet<PrincipalId>,
}

fn parse_cli_args(
    args: &[String],
    env_auth_token: Option<String>,
) -> Result<DaemonCliArgs, Box<dyn std::error::Error>> {
    let mut metadata_dir: Option<PathBuf> = None;
    let mut object_backend: Option<String> = None;
    let mut object_dir: Option<PathBuf> = None;
    let mut bucket: Option<String> = None;
    let mut deployment_prefix: Option<String> = None;
    let mut service_account_path: Option<String> = None;
    let mut listen: Option<String> = None;
    let mut auth_token = env_auth_token;
    let mut owner_op_id: Option<OperationId> = None;
    let mut deny_provenance = HashSet::new();

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--metadata-dir" => {
                i += 1;
                metadata_dir = Some(PathBuf::from(
                    args.get(i).ok_or("missing value for --metadata-dir")?,
                ));
            }
            "--object-backend" => {
                i += 1;
                object_backend = Some(
                    args.get(i)
                        .ok_or("missing value for --object-backend")?
                        .clone(),
                );
            }
            "--object-dir" => {
                i += 1;
                object_dir = Some(PathBuf::from(
                    args.get(i).ok_or("missing value for --object-dir")?,
                ));
            }
            "--bucket" => {
                i += 1;
                bucket = Some(args.get(i).ok_or("missing value for --bucket")?.clone());
            }
            "--deployment-prefix" => {
                i += 1;
                deployment_prefix = Some(
                    args.get(i)
                        .ok_or("missing value for --deployment-prefix")?
                        .clone(),
                );
            }
            "--service-account-path" => {
                i += 1;
                service_account_path = Some(
                    args.get(i)
                        .ok_or("missing value for --service-account-path")?
                        .clone(),
                );
            }
            "--listen" => {
                i += 1;
                listen = Some(args.get(i).ok_or("missing value for --listen")?.clone());
            }
            "--auth-token" => {
                i += 1;
                auth_token = Some(args.get(i).ok_or("missing value for --auth-token")?.clone());
            }
            "--owner-op-id" => {
                i += 1;
                let hex = args.get(i).ok_or("missing value for --owner-op-id")?;
                owner_op_id = Some(parse_operation_id(hex)?);
            }
            "--deny-provenance-principal" => {
                i += 1;
                let hex = args
                    .get(i)
                    .ok_or("missing value for --deny-provenance-principal")?;
                deny_provenance.insert(parse_principal_id(hex)?);
            }
            other => {
                return Err(format!("unknown argument: {other}").into());
            }
        }
        i += 1;
    }

    let metadata_dir = metadata_dir.ok_or("--metadata-dir is required")?;
    let listen = listen.ok_or("--listen is required (unix:///path or tcp://addr:port)")?;
    let auth_token = auth_token
        .filter(|t| !t.is_empty())
        .ok_or("--auth-token or VERSIONFS_AUTH_TOKEN is required")?;

    let backend_kind = object_backend.as_deref().unwrap_or("directory");
    let backend = match backend_kind {
        "directory" => {
            if bucket.is_some() || deployment_prefix.is_some() || service_account_path.is_some() {
                return Err(
                    "--bucket, --deployment-prefix, and --service-account-path cannot be used with --object-backend directory"
                        .into(),
                );
            }
            let object_dir = object_dir.ok_or("--object-dir is required for directory backend")?;
            ObjectBackendConfig::Directory { object_dir }
        }
        "gcs" => {
            if object_dir.is_some() {
                return Err("--object-dir cannot be used with --object-backend gcs".into());
            }
            let bucket = bucket.ok_or("--bucket is required for gcs backend")?;
            let deployment_prefix =
                deployment_prefix.ok_or("--deployment-prefix is required for gcs backend")?;
            ObjectBackendConfig::Gcs {
                bucket,
                deployment_prefix,
                service_account_path,
            }
        }
        "s3" => {
            if object_dir.is_some() || service_account_path.is_some() {
                return Err(
                    "--object-dir and --service-account-path cannot be used with --object-backend s3"
                        .into(),
                );
            }
            let bucket = bucket.ok_or("--bucket is required for s3 backend")?;
            let deployment_prefix =
                deployment_prefix.ok_or("--deployment-prefix is required for s3 backend")?;
            ObjectBackendConfig::S3 {
                bucket,
                deployment_prefix,
            }
        }
        other => {
            return Err(format!(
                "unknown --object-backend '{other}' (expected directory, gcs, or s3)"
            )
            .into());
        }
    };

    Ok(DaemonCliArgs {
        metadata_dir,
        backend,
        listen,
        auth_token,
        owner_op_id,
        deny_provenance,
    })
}

fn verify_or_bind_object_namespace(
    authority: &ToyKvMetadataAuthority,
    store: &dyn ObjectStore,
) -> Result<(), Box<dyn std::error::Error>> {
    let sentinel_ws = WorkspaceId::from_bytes([0_u8; 16]);
    let expected_scope = store.scope_id(sentinel_ws);
    let expected_bytes = expected_scope.as_bytes().to_vec();

    if let Some(existing) = authority.get(OBJECT_NAMESPACE_KEY)? {
        if existing == expected_bytes {
            return Ok(());
        }
        return Err(format!(
            "object store namespace mismatch: metadata authority is already bound to a different object store backend/bucket/prefix (expected scope {expected_scope})"
        )
        .into());
    }

    let has_existing_workspaces = {
        let snapshot = authority.snapshot()?;
        !authority
            .scan_prefix(&snapshot, WORKSPACE_KEY_PREFIX, None, NonZeroUsize::MIN)?
            .entries
            .is_empty()
    };
    if has_existing_workspaces {
        // Populated metadata from earlier pre-namespace builds is intentionally unsupported;
        // fail closed rather than risking binding existing workspaces to the wrong object store.
        return Err(
            "refusing to bind object store namespace on non-empty metadata without an explicit namespace record"
                .into(),
        );
    }

    let op_identity = MutationIdentity {
        operation_id: OBJECT_NAMESPACE_OP_ID,
        outcome_key: OBJECT_NAMESPACE_OUTCOME_KEY,
    };
    match authority.transact(op_identity, |txn| {
        if let Some(existing) = txn.get(OBJECT_NAMESPACE_KEY)?
            && existing != expected_bytes
        {
            return Err(MetadataError::Conflict);
        }
        txn.put(OBJECT_NAMESPACE_KEY, &expected_bytes)?;
        txn.put(OBJECT_NAMESPACE_OUTCOME_KEY, &expected_bytes)?;
        Ok(())
    }) {
        Ok(()) => Ok(()),
        Err(MetadataError::UnknownOutcome { .. } | MetadataError::ReconciliationRequired { .. }) => {
            match authority.reconcile_unknown(op_identity)? {
                versionfs_core::metadata::ReconciledOutcome::Committed(committed) => {
                    if committed == expected_bytes {
                        Ok(())
                    } else {
                        Err(format!(
                            "object store namespace mismatch: metadata authority is already bound to a different object store backend/bucket/prefix (expected scope {expected_scope})"
                        )
                        .into())
                    }
                }
                versionfs_core::metadata::ReconciledOutcome::NotCommitted => Err(
                    "object store namespace binding did not commit; retry daemon startup".into(),
                ),
            }
        }
        Err(MetadataError::Conflict) => Err(format!(
            "object store namespace mismatch: metadata authority is already bound to a different object store backend/bucket/prefix (expected scope {expected_scope})"
        )
        .into()),
        Err(other) => Err(Box::new(other)),
    }
}

fn prepare_authority_with_store(
    authority: &ToyKvMetadataAuthority,
    store: &dyn ObjectStore,
    owner_op_id: OperationId,
) -> Result<versionfs_core::control::OwnerIncarnation, Box<dyn std::error::Error>> {
    verify_or_bind_object_namespace(authority, store)?;
    Ok(start_authority_owner(authority, owner_op_id)?)
}

fn serve_with_store<O>(
    authority: Arc<ToyKvMetadataAuthority>,
    owner_op_id: OperationId,
    object_store: Arc<O>,
    rt: &tokio::runtime::Runtime,
    config: ServiceConfig,
    listen: &str,
) -> Result<(), Box<dyn std::error::Error>>
where
    O: ObjectStore + Send + Sync + 'static,
{
    let incarnation =
        prepare_authority_with_store(authority.as_ref(), object_store.as_ref(), owner_op_id)?;
    let service = Arc::new(WorkspaceService::new(
        authority,
        incarnation,
        object_store,
        rt.handle().clone(),
        config,
    ));

    let shutdown = Arc::new(AtomicBool::new(false));
    if let Some(addr) = listen.strip_prefix("tcp://") {
        let listener = TcpListener::bind(addr)?;
        let local_addr = listener.local_addr()?;
        println!("READY tcp://{local_addr}");
        serve_tcp(service, listener, Arc::clone(&shutdown))?;
    } else if let Some(path) = listen.strip_prefix("unix://") {
        #[cfg(unix)]
        {
            use std::os::unix::fs::{FileTypeExt, PermissionsExt};
            let sock_path = PathBuf::from(path);
            if let Ok(meta) = std::fs::symlink_metadata(&sock_path) {
                if !meta.file_type().is_socket() {
                    return Err(format!(
                        "refusing to remove non-socket path {}",
                        sock_path.display()
                    )
                    .into());
                }
                match std::os::unix::net::UnixStream::connect(&sock_path) {
                    Ok(_) => {
                        return Err(format!(
                            "socket {} is already in use by an active listener",
                            sock_path.display()
                        )
                        .into());
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                        std::fs::remove_file(&sock_path)?;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
            let listener = UnixListener::bind(&sock_path)?;
            let _ = std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o600));
            println!("READY unix://{path}");
            serve_unix(service, listener, Arc::clone(&shutdown))?;
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            return Err("unix:// listeners are only supported on Unix".into());
        }
    } else {
        return Err("--listen must start with tcp:// or unix://".into());
    }

    let _ = shutdown.load(Ordering::Relaxed);
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let parsed = parse_cli_args(&args, std::env::var("VERSIONFS_AUTH_TOKEN").ok())?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let op_id = parsed.owner_op_id.unwrap_or_else(random_operation_id);
    let mut config = ServiceConfig::new(parsed.auth_token.into_bytes());
    config.provenance_deny_principals = parsed.deny_provenance;

    match parsed.backend {
        ObjectBackendConfig::Directory { object_dir } => {
            let store = Arc::new(DirectoryObjectStore::open(&object_dir)?);
            let authority = Arc::new(ToyKvMetadataAuthority::open(&parsed.metadata_dir)?);
            serve_with_store(authority, op_id, store, &rt, config, &parsed.listen)
        }
        ObjectBackendConfig::Gcs {
            bucket,
            deployment_prefix,
            service_account_path,
        } => {
            let mut gcs_cfg = GcsObjectStoreConfig::new(bucket, deployment_prefix);
            if let Some(path) = service_account_path {
                gcs_cfg = gcs_cfg.with_service_account_path(path);
            }
            let store = Arc::new(GcsObjectStore::connect(gcs_cfg)?);
            let authority = Arc::new(ToyKvMetadataAuthority::open(&parsed.metadata_dir)?);
            serve_with_store(authority, op_id, store, &rt, config, &parsed.listen)
        }
        ObjectBackendConfig::S3 {
            bucket,
            deployment_prefix,
        } => {
            let s3_cfg = S3ObjectStoreConfig::new(bucket, deployment_prefix);
            let store = Arc::new(S3ObjectStore::connect(s3_cfg)?);
            let authority = Arc::new(ToyKvMetadataAuthority::open(&parsed.metadata_dir)?);
            serve_with_store(authority, op_id, store, &rt, config, &parsed.listen)
        }
    }
}

fn random_operation_id() -> OperationId {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1, |d| d.as_nanos());
    let mut bytes = [0_u8; 16];
    bytes[..8].copy_from_slice(&(nanos as u64).to_le_bytes());
    bytes[8..12].copy_from_slice(&std::process::id().to_le_bytes());
    bytes[12] = 0xD9;
    OperationId::from_bytes(bytes)
}

fn parse_operation_id(hex: &str) -> Result<OperationId, Box<dyn std::error::Error>> {
    Ok(OperationId::from_bytes(parse_hex_16(hex)?))
}

fn parse_principal_id(hex: &str) -> Result<PrincipalId, Box<dyn std::error::Error>> {
    Ok(PrincipalId::from_bytes(parse_hex_16(hex)?))
}

fn parse_hex_16(hex: &str) -> Result<[u8; 16], Box<dyn std::error::Error>> {
    let hex = hex.strip_prefix("0x").unwrap_or(hex);
    if hex.len() != 32 {
        return Err(format!("expected 32 hex chars, got {}", hex.len()).into());
    }
    let mut out = [0_u8; 16];
    for i in 0..16 {
        out[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vec_args(slice: &[&str]) -> Vec<String> {
        slice.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn parse_cli_args_supports_directory_gcs_and_s3_and_enforces_mutual_exclusion() {
        // Default backend is directory.
        let dir_default = parse_cli_args(
            &vec_args(&[
                "versionfsd",
                "--metadata-dir",
                "/tmp/meta",
                "--object-dir",
                "/tmp/obj",
                "--listen",
                "tcp://127.0.0.1:0",
                "--auth-token",
                "tok",
            ]),
            None,
        )
        .unwrap();
        assert_eq!(
            dir_default.backend,
            ObjectBackendConfig::Directory {
                object_dir: PathBuf::from("/tmp/obj"),
            }
        );

        // Explicit gcs backend.
        let gcs = parse_cli_args(
            &vec_args(&[
                "versionfsd",
                "--metadata-dir",
                "/tmp/meta",
                "--object-backend",
                "gcs",
                "--bucket",
                "versionfs-test-mvp",
                "--deployment-prefix",
                "versionfs/mvp",
                "--listen",
                "tcp://127.0.0.1:0",
                "--auth-token",
                "tok",
            ]),
            None,
        )
        .unwrap();
        assert_eq!(
            gcs.backend,
            ObjectBackendConfig::Gcs {
                bucket: "versionfs-test-mvp".to_owned(),
                deployment_prefix: "versionfs/mvp".to_owned(),
                service_account_path: None,
            }
        );

        // Explicit s3 backend.
        let s3 = parse_cli_args(
            &vec_args(&[
                "versionfsd",
                "--metadata-dir",
                "/tmp/meta",
                "--object-backend",
                "s3",
                "--bucket",
                "versionfs-test-mvp",
                "--deployment-prefix",
                "versionfs/mvp",
                "--listen",
                "tcp://127.0.0.1:0",
                "--auth-token",
                "tok",
            ]),
            None,
        )
        .unwrap();
        assert_eq!(
            s3.backend,
            ObjectBackendConfig::S3 {
                bucket: "versionfs-test-mvp".to_owned(),
                deployment_prefix: "versionfs/mvp".to_owned(),
            }
        );

        // Mutual exclusion & unknown backend errors.
        assert!(
            parse_cli_args(
                &vec_args(&[
                    "versionfsd",
                    "--metadata-dir",
                    "/tmp/meta",
                    "--object-backend",
                    "directory",
                    "--object-dir",
                    "/tmp/obj",
                    "--bucket",
                    "b",
                    "--listen",
                    "tcp://127.0.0.1:0",
                    "--auth-token",
                    "tok",
                ]),
                None,
            )
            .is_err()
        );
        assert!(
            parse_cli_args(
                &vec_args(&[
                    "versionfsd",
                    "--metadata-dir",
                    "/tmp/meta",
                    "--object-backend",
                    "gcs",
                    "--object-dir",
                    "/tmp/obj",
                    "--bucket",
                    "b",
                    "--deployment-prefix",
                    "p",
                    "--listen",
                    "tcp://127.0.0.1:0",
                    "--auth-token",
                    "tok",
                ]),
                None,
            )
            .is_err()
        );
        assert!(
            parse_cli_args(
                &vec_args(&[
                    "versionfsd",
                    "--metadata-dir",
                    "/tmp/meta",
                    "--object-backend",
                    "s3",
                    "--bucket",
                    "b",
                    "--deployment-prefix",
                    "p",
                    "--service-account-path",
                    "/tmp/sa.json",
                    "--listen",
                    "tcp://127.0.0.1:0",
                    "--auth-token",
                    "tok",
                ]),
                None,
            )
            .is_err()
        );
        assert!(
            parse_cli_args(
                &vec_args(&[
                    "versionfsd",
                    "--metadata-dir",
                    "/tmp/meta",
                    "--object-backend",
                    "azure",
                    "--listen",
                    "tcp://127.0.0.1:0",
                    "--auth-token",
                    "tok",
                ]),
                None,
            )
            .is_err()
        );
    }

    #[test]
    fn verify_or_bind_object_namespace_rejects_mismatched_store_on_reopen() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let root =
            std::env::temp_dir().join(format!("versionfsd-ns-test-{}-{nanos}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        let meta_dir = root.join("meta");
        let obj_dir_a = root.join("obj-a");
        let obj_dir_b = root.join("obj-b");

        let store_a = DirectoryObjectStore::open(&obj_dir_a).unwrap();
        let store_b = DirectoryObjectStore::open(&obj_dir_b).unwrap();

        {
            let auth = ToyKvMetadataAuthority::open(&meta_dir).unwrap();
            let _ = start_authority_owner(&auth, OperationId::from_bytes([1; 16])).unwrap();
            verify_or_bind_object_namespace(&auth, &store_a).unwrap();
            // Re-verifying the same store succeeds.
            verify_or_bind_object_namespace(&auth, &store_a).unwrap();
        }

        // Reopening against a different object store must fail.
        {
            let auth = ToyKvMetadataAuthority::open(&meta_dir).unwrap();
            let _ = start_authority_owner(&auth, OperationId::from_bytes([2; 16])).unwrap();
            assert!(verify_or_bind_object_namespace(&auth, &store_a).is_ok());
            assert!(verify_or_bind_object_namespace(&auth, &store_b).is_err());
        }

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn verify_or_bind_rejects_legacy_non_empty_metadata_and_preserves_owner_on_mismatch() {
        use versionfs_core::fault::{FailurePoint, OneShotFailures};
        use versionfs_core::time::SystemMonotonicClock;

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "versionfsd-legacy-test-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir(&root).unwrap();

        let store_a = DirectoryObjectStore::open(root.join("obj-a")).unwrap();
        let store_b = DirectoryObjectStore::open(root.join("obj-b")).unwrap();

        // 1. Legacy non-empty metadata (has a `workspace/` key, no namespace key) -> refuse
        //    auto-bind.
        let legacy_meta = root.join("legacy-meta");
        {
            let auth = ToyKvMetadataAuthority::open(&legacy_meta).unwrap();
            let ws_key = [WORKSPACE_KEY_PREFIX, &[7_u8; 16]].concat();
            auth.transact(
                MutationIdentity {
                    operation_id: b"legacy-ws-op",
                    outcome_key: b"legacy-ws-outcome",
                },
                |txn| {
                    txn.put(&ws_key, b"legacy-workspace-record")?;
                    txn.put(b"legacy-ws-outcome", b"ok")?;
                    Ok(())
                },
            )
            .unwrap();
            assert!(verify_or_bind_object_namespace(&auth, &store_a).is_err());
            assert!(auth.get(OBJECT_NAMESPACE_KEY).unwrap().is_none());
        }

        // 2. Namespace commit reply lost (`AuthorityAfterCommitBeforeReply`) -> reconciles in-place
        //    and on reopen recovers original binding; subsequent mismatched backend startup leaves
        //    OwnerIncarnation unchanged.
        let reply_lost_meta = root.join("reply-lost-meta");
        {
            let failures = Arc::new(OneShotFailures::default());
            let auth = ToyKvMetadataAuthority::open_with(
                &reply_lost_meta,
                Arc::new(SystemMonotonicClock::default()),
                failures.clone(),
            )
            .unwrap();
            failures.arm(FailurePoint::AuthorityAfterCommitBeforeReply);
            // `verify_or_bind_object_namespace` reconciles `UnknownOutcome` cleanly.
            verify_or_bind_object_namespace(&auth, &store_a).unwrap();
        }
        let inc1 = {
            let auth = ToyKvMetadataAuthority::open(&reply_lost_meta).unwrap();
            // Restart recovers the committed binding and advances owner to inc1.
            prepare_authority_with_store(&auth, &store_a, OperationId::from_bytes([10; 16]))
                .unwrap()
        };

        // Restarting with mismatched Store B must fail BEFORE advancing OwnerIncarnation.
        {
            let auth = ToyKvMetadataAuthority::open(&reply_lost_meta).unwrap();
            assert!(
                prepare_authority_with_store(&auth, &store_b, OperationId::from_bytes([11; 16]))
                    .is_err()
            );
            let inc_after_mismatch =
                prepare_authority_with_store(&auth, &store_a, OperationId::from_bytes([12; 16]))
                    .unwrap();
            // Only ONE owner advance occurred (for the valid Store A startup), not two.
            assert_eq!(inc_after_mismatch.as_u64(), inc1.as_u64() + 1);
        }

        // 3. `AuthorityCommitOutcomeUnknownWithoutCommit`: requires `recover_engine()` during
        //    in-place reconciliation, which must succeed because the scan snapshot was already
        //    dropped before `transact`.
        let unknown_without_commit_meta = root.join("unknown-without-commit-meta");
        {
            let failures = Arc::new(OneShotFailures::default());
            let auth = ToyKvMetadataAuthority::open_with(
                &unknown_without_commit_meta,
                Arc::new(SystemMonotonicClock::default()),
                failures.clone(),
            )
            .unwrap();
            failures.arm(FailurePoint::AuthorityCommitOutcomeUnknownWithoutCommit);
            let err = verify_or_bind_object_namespace(&auth, &store_a).unwrap_err();
            assert!(
                err.to_string()
                    .contains("object store namespace binding did not commit"),
                "expected NotCommitted error after engine recovery, got: {err}"
            );
            assert!(auth.get(OBJECT_NAMESPACE_KEY).unwrap().is_none());

            // Retrying initialization succeeds cleanly.
            let _inc =
                prepare_authority_with_store(&auth, &store_a, OperationId::from_bytes([13; 16]))
                    .unwrap();
            assert!(auth.get(OBJECT_NAMESPACE_KEY).unwrap().is_some());
            assert!(verify_or_bind_object_namespace(&auth, &store_b).is_err());
        }

        let _ = std::fs::remove_dir_all(&root);
    }
}
