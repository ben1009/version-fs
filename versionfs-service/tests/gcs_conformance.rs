//! Opt-in integration test for the real Google Cloud Storage (GCS) object-store contract.

use std::env;
use std::time::{SystemTime, UNIX_EPOCH};
use versionfs_core::format::{ObjectType, encode_object};
use versionfs_core::identity::WorkspaceId;
use versionfs_service::object_store::{
    GcsObjectStore, GcsObjectStoreConfig, ObjectStore, PutDisposition,
};

/// Exercises the GCS object contract (`ifGenerationMatch=0` conditional create, verified read,
/// duplicate reuse, and paginated inventory) against a dedicated test bucket.
///
/// Run with `cargo test --locked -p versionfs-service --test gcs_conformance
/// -- --ignored --nocapture` after setting `VERSIONFS_GCS_CONFORMANCE_BUCKET`,
/// `VERSIONFS_GCS_CONFORMANCE_PREFIX`, and GCE Service Account / `GOOGLE_APPLICATION_CREDENTIALS`.
#[tokio::test]
#[ignore = "requires a dedicated GCS Version FS conformance bucket and GCP credentials"]
async fn gcs_conditional_create_verified_read_and_inventory() {
    let bucket = required_env("VERSIONFS_GCS_CONFORMANCE_BUCKET");
    assert!(
        bucket.starts_with("versionfs-test-"),
        "refusing to write outside a bucket named versionfs-test-*"
    );
    let prefix = required_env("VERSIONFS_GCS_CONFORMANCE_PREFIX");
    assert!(
        prefix.starts_with("versionfs-conformance/"),
        "the conformance prefix must begin with versionfs-conformance/"
    );

    let store = conformance_store(bucket, prefix);
    let workspace = fresh_workspace_id();
    let encoded = encode_object(ObjectType::ArtifactBlob, b"Version FS GCS conformance")
        .expect("test payload fits the canonical object format");
    let second_encoded = encode_object(ObjectType::ArtifactBlob, b"second Version FS GCS object")
        .expect("test payload fits the canonical object format");

    let created = store
        .put(workspace, &encoded)
        .await
        .expect("GCS conditional create must succeed");
    assert_eq!(created.disposition, PutDisposition::Created);
    let second_created = store
        .put(workspace, &second_encoded)
        .await
        .expect("a second distinct GCS object must be created");
    assert_eq!(second_created.disposition, PutDisposition::Created);
    assert_ne!(
        created.object_ref.object_id,
        second_created.object_ref.object_id
    );

    let reused = store
        .put(workspace, &encoded)
        .await
        .expect("duplicate GCS put must verify and reuse the immutable object");
    assert_eq!(reused.disposition, PutDisposition::Reused);
    assert_eq!(reused.object_ref, created.object_ref);

    assert_eq!(
        store
            .get(workspace, created.object_ref)
            .await
            .expect("GCS GET must return complete verified bytes"),
        encoded
    );

    let first_page = store
        .inventory_page(workspace, None, 1)
        .await
        .expect("first GCS inventory page must return one workspace-scoped object");
    assert_eq!(first_page.entries.len(), 1);
    let cursor = first_page
        .next_cursor
        .as_ref()
        .expect("multiple matching keys must produce a continuation cursor");

    let second_page = store
        .inventory_page(workspace, Some(cursor), 1)
        .await
        .expect("GCS listing must continue from the returned cursor");
    assert_eq!(second_page.entries.len(), 1);
    assert!(second_page.next_cursor.is_none());

    let listed = [first_page.entries[0], second_page.entries[0]];
    assert_ne!(listed[0].object_id, listed[1].object_id);
    for expected in [created.object_ref, second_created.object_ref] {
        assert_eq!(
            listed
                .iter()
                .filter(|entry| {
                    entry.object_id == expected.object_id
                        && entry.object_type == expected.object_type
                        && entry.observed_encoded_len == expected.encoded_len
                })
                .count(),
            1,
            "every created object must appear exactly once across inventory pages"
        );
    }
}

fn conformance_store(bucket: String, prefix: String) -> GcsObjectStore {
    let config = GcsObjectStoreConfig::new(bucket, prefix);
    #[cfg(feature = "s3-emulator")]
    let config = match env::var("VERSIONFS_GCS_EMULATOR_ENDPOINT") {
        Ok(endpoint) => config.with_local_emulator_endpoint(endpoint),
        Err(_) => config,
    };
    GcsObjectStore::connect(config).expect("GCS configuration and credentials must be valid")
}

fn required_env(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("{name} must be set for the ignored GCS test"))
}

fn fresh_workspace_id() -> WorkspaceId {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock must be after unix epoch")
        .as_nanos();
    WorkspaceId::from_bytes(nanos.to_le_bytes())
}
