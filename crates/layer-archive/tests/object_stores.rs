//! The archive's commit points on real object stores.
//!
//! Everything atomic in the archive is a create-only put or an ETag
//! compare-and-swap of one key. This suite checks the manifest CAS, the
//! Iceberg commit and a small export/restore on each backend.
//!
//! The in-memory case runs with `cargo test`. MinIO and Azurite are opt-in
//! (`--ignored`) and fail loudly when their endpoint is missing; run them
//! with `scripts/object-store-conformance.sh`.
mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use common::FakeEngine;
use layer_archive::export::{export, ExportOptions};
use layer_archive::iceberg::{self, Commit, FileContent, Operation, TableFile, TableRef};
use layer_archive::manifest::{self, EngineEntry, Manifest};
use layer_archive::restore::{restore, RestoreOptions};
use layer_archive::runs::{new_run_id, Run, RunKind};
use layer_archive::schema::NamespaceSchema;
use layer_archive::{ArchiveError, ArchiveStore};
use serde_json::{json, Map};
use vectorstore_core::blob_store::{ObjectStoreClient, ObjectStoreUrl, S3Settings};
use vectorstore_core::s3::S3Client;

fn run_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("archive-{nanos:x}-{}", std::process::id())
}

fn schema() -> NamespaceSchema {
    NamespaceSchema::from_wire(
        &json!({"title": {"type": "string", "full_text_search": true}, "vector": "[4]f32"}),
        Some("cosine_distance"),
    )
    .unwrap()
}

fn engine_entry(store: &str) -> EngineEntry {
    EngineEntry {
        store: store.to_string(),
        kind: "luxir".into(),
        engine_version: "0.1.0".into(),
        applied_seq: 0,
        loaded_at: "2026-11-19T00:00:00Z".into(),
        loaded_from_snapshot: 1,
        extra: Map::new(),
    }
}

async fn manifest_cas(store: &ArchiveStore, backend: &str) {
    assert!(
        manifest::read(store, "cas").await.unwrap().is_none(),
        "{backend}: read of a missing manifest"
    );
    // Create-only: the first writer wins and a second create changes nothing.
    let first = Manifest::new("cas", schema(), "2026-11-19T00:00:00Z".into());
    assert!(manifest::create(store, &first).await.unwrap());
    let second = Manifest::new("cas", schema(), "2026-11-19T00:00:01Z".into());
    assert!(
        !manifest::create(store, &second).await.unwrap(),
        "{backend}: create-only conflict"
    );
    let current = manifest::read(store, "cas").await.unwrap().unwrap();
    assert_eq!(current.manifest.incarnation, first.incarnation);

    // CAS: the read ETag replaces once; the now-stale ETag does not.
    let mut next = current.manifest.clone();
    next.schema_version = 2;
    assert!(manifest::replace(store, &next, &current.etag)
        .await
        .unwrap());
    let mut stale = current.manifest.clone();
    stale.schema_version = 99;
    assert!(
        !manifest::replace(store, &stale, &current.etag)
            .await
            .unwrap(),
        "{backend}: CAS with a stale ETag"
    );
    let current = manifest::read(store, "cas").await.unwrap().unwrap();
    assert_eq!(current.manifest.schema_version, 2);

    // An update that changes nothing writes nothing.
    manifest::update(store, "cas", |_| Ok(())).await.unwrap();
    let unchanged = manifest::read(store, "cas").await.unwrap().unwrap();
    assert_eq!(
        unchanged.etag, current.etag,
        "{backend}: no-op update rewrote the manifest"
    );

    // Concurrent writers each change one block; every change survives.
    let writers = 8;
    let mut tasks = Vec::new();
    for writer in 0..writers {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            manifest::update(&store, "cas", |manifest| {
                manifest.upsert_engine(engine_entry(&format!("store-{writer}")));
                Ok(())
            })
            .await
        }));
    }
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    let merged = manifest::read(store, "cas")
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let mut stores: Vec<&str> = merged.engines.iter().map(|e| e.store.as_str()).collect();
    stores.sort();
    assert_eq!(
        stores,
        (0..writers)
            .map(|w| format!("store-{w}"))
            .collect::<Vec<_>>(),
        "{backend}: a concurrent manifest update was lost"
    );
    assert_eq!(merged.schema_version, 2);

    // An update of a namespace with no manifest is an error, not a create.
    let missing = manifest::update(store, "never-archived", |_| Ok(())).await;
    assert!(
        matches!(missing, Err(ArchiveError::NotFound(_))),
        "{backend}"
    );
}

async fn iceberg_commit(store: &ArchiveStore, backend: &str) {
    let table = TableRef::new(store, "commit", "inc");
    let file = |name: &str| TableFile {
        content: FileContent::Data,
        path: table.uri(&format!("data/{name}.parquet")),
        record_count: 1,
        file_size: 1,
    };
    let commit = |name: &str| Commit {
        operation: Operation::Append,
        data_files: vec![file(name)],
        delete_files: Vec::new(),
        summary: BTreeMap::new(),
        properties: BTreeMap::new(),
        timestamp_ms: 1,
    };
    let schema = schema();
    let v1 = iceberg::commit(store, &table, None, &schema, commit("a"))
        .await
        .unwrap();
    // Two writers race for v2: exactly one create-only put wins.
    let (left, right) = tokio::join!(
        iceberg::commit(store, &table, Some(&v1), &schema, commit("b")),
        iceberg::commit(store, &table, Some(&v1), &schema, commit("c")),
    );
    let outcomes = [left.is_ok(), right.is_ok()];
    assert_eq!(
        outcomes.iter().filter(|won| **won).count(),
        1,
        "{backend}: both or neither writer committed v2"
    );
    for result in [&left, &right] {
        if let Err(error) = result {
            assert!(
                matches!(error, ArchiveError::Conflict(_)),
                "{backend}: {error}"
            );
        }
    }
    let latest = iceberg::load(store, &table).await.unwrap().unwrap();
    assert_eq!(latest.version, 2);
    assert_eq!(
        iceberg::live_files(store, &table, &latest)
            .await
            .unwrap()
            .len(),
        2
    );
    let hint = store
        .get(&table.key("metadata/version-hint.text"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hint, b"2", "{backend}: version hint");
}

async fn export_and_restore(store: &ArchiveStore, backend: &str, scheme: &str) {
    let namespace = "roundtrip";
    let source = FakeEngine::new();
    source.seed(
        namespace,
        json!({
            "title": {"type": "string", "full_text_search": true},
            "n": {"type": "int"},
            "vector": {"type": "[4]f32", "ann": true},
        }),
        (0..300)
            .map(|i| {
                json!({
                    "id": format!("doc-{i:04}"),
                    "title": format!("title {i}"),
                    "n": i,
                    "vector": [i as f32 / 7.0, 0.5, -1.0, (i % 3) as f32],
                })
            })
            .collect(),
    );
    let mut options = ExportOptions::new(namespace);
    options.distance_metric = Some("cosine_distance".into());
    options.page_size = 64;
    let mut run = Run::new(
        store,
        &new_run_id(RunKind::Export),
        RunKind::Export,
        namespace,
        "a",
    );
    let report = export(store, &source, &options, &mut run).await.unwrap();
    assert_eq!(report.rows, 300, "{backend}");
    assert!(
        report.table_location.starts_with(scheme),
        "{backend}: table location {} should start with {scheme}",
        report.table_location
    );

    let target = Arc::new(FakeEngine::new());
    let mut options = RestoreOptions::new(namespace, "b", "luxir");
    options.max_rows_per_write = 50;
    let mut run = Run::new(
        store,
        &new_run_id(RunKind::Restore),
        RunKind::Restore,
        namespace,
        "b",
    );
    let restored = restore(store, target.clone(), &options, &mut run)
        .await
        .unwrap();
    assert_eq!(restored.rows, 300, "{backend}");
    assert!(restored.verification.passed, "{backend}");
    assert_eq!(target.rows(namespace).len(), 300);
    assert_eq!(target.rows(namespace)["doc-0007"]["n"], 7);
}

/// A row-delta commit with a position delete file, as the compactor will
/// write them: readers and restore both see the table minus the deletes.
async fn position_deletes(store: &ArchiveStore, backend: &str) {
    let namespace = "deletes";
    let source = FakeEngine::new();
    source.seed(
        namespace,
        json!({"n": {"type": "int"}, "vector": {"type": "[2]f32", "ann": true}}),
        (0..50)
            .map(|i| json!({"id": format!("doc-{i:04}"), "n": i, "vector": [i as f32, 1.0]}))
            .collect(),
    );
    let mut options = ExportOptions::new(namespace);
    options.distance_metric = Some("euclidean_squared".into());
    let mut run = Run::new(
        store,
        &new_run_id(RunKind::Export),
        RunKind::Export,
        namespace,
        "a",
    );
    export(store, &source, &options, &mut run).await.unwrap();
    let manifest = manifest::read(store, namespace)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let table = TableRef::new(store, namespace, &manifest.incarnation);
    let state = iceberg::load(store, &table).await.unwrap().unwrap();
    let data = iceberg::live_files(store, &table, &state).await.unwrap();
    let deletes: Vec<(String, i64)> = [0, 10, 49]
        .iter()
        .map(|position| (data[0].path.clone(), *position))
        .collect();
    let (bytes, count) = layer_archive::files::write_position_deletes(&deletes).unwrap();
    let relative = format!("data/{}-pos-deletes.parquet", uuid_like());
    let size = bytes.len() as i64;
    assert!(store.create(&table.key(&relative), bytes).await.unwrap());
    iceberg::commit(
        store,
        &table,
        Some(&state),
        &manifest.schema,
        Commit {
            operation: Operation::RowDelta,
            data_files: Vec::new(),
            delete_files: vec![TableFile {
                content: FileContent::PositionDeletes,
                path: table.uri(&relative),
                record_count: count,
                file_size: size,
            }],
            summary: BTreeMap::from([
                (iceberg::SUMMARY_COMPACTED_SEQ.to_string(), "1".to_string()),
                (iceberg::SUMMARY_ROWS.to_string(), "47".to_string()),
            ]),
            properties: BTreeMap::new(),
            timestamp_ms: 2,
        },
    )
    .await
    .unwrap();
    let target = Arc::new(FakeEngine::new());
    let options = RestoreOptions::new(namespace, "b", "luxir");
    let mut run = Run::new(
        store,
        &new_run_id(RunKind::Restore),
        RunKind::Restore,
        namespace,
        "b",
    );
    let restored = restore(store, target.clone(), &options, &mut run)
        .await
        .unwrap();
    assert_eq!(restored.rows, 47, "{backend}");
    assert!(
        !target.rows(namespace).contains_key("doc-0010"),
        "{backend}"
    );
}

fn uuid_like() -> String {
    format!(
        "{:032x}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}

/// Every archive commit point, against one fresh prefix.
async fn conformance(client: ObjectStoreClient, account: Option<&str>, scheme: &str) {
    let backend = format!("{:?}", client.backend());
    let cleanup = client.child("");
    let store = ArchiveStore::from_client(client, account).unwrap();
    assert!(
        store.uri().starts_with(scheme),
        "{backend}: {}",
        store.uri()
    );
    manifest_cas(&store, &backend).await;
    iceberg_commit(&store, &backend).await;
    export_and_restore(&store, &backend, scheme).await;
    position_deletes(&store, &backend).await;

    // LAYER_CONFORMANCE_KEEP=1 leaves the run's objects in place, to point a
    // lakehouse reader at the table by hand.
    if std::env::var_os("LAYER_CONFORMANCE_KEEP").is_some() {
        println!("kept archive at {}", store.uri());
        return;
    }
    let mut leftovers = cleanup.list_keys("").await.unwrap();
    assert!(!leftovers.is_empty());
    while !leftovers.is_empty() {
        let batch: Vec<String> = leftovers.drain(..leftovers.len().min(1000)).collect();
        cleanup.delete_keys(&batch).await.unwrap();
    }
    assert!(cleanup.list_keys("").await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn in_memory_archive_conformance() {
    let client = ObjectStoreClient::from_store(
        Arc::new(object_store::memory::InMemory::new()),
        ObjectStoreUrl::parse(&format!("s3://memory/{}", run_id())).unwrap(),
    );
    conformance(client, None, "s3://memory/").await;
}

fn required(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is required for this conformance run"))
}

/// MinIO (S3 API). Uses the bucket `docker compose`'s `minio-init` creates.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs MinIO: LAYER_CONFORMANCE_S3_ENDPOINT + AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY"]
async fn minio_archive_conformance() {
    let endpoint = required("LAYER_CONFORMANCE_S3_ENDPOINT");
    let bucket =
        std::env::var("LAYER_CONFORMANCE_S3_BUCKET").unwrap_or_else(|_| "hevlayer-wal".into());
    let client = ObjectStoreClient::new(
        ObjectStoreUrl::parse(&format!("s3://{bucket}/{}", run_id())).unwrap(),
        &S3Settings {
            region: Some("us-east-1".into()),
            endpoint: Some(endpoint),
        },
    )
    .unwrap();
    conformance(client, None, &format!("s3://{bucket}/")).await;
}

/// Azurite (Azure Blob API). Table paths are `abfss://`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Azurite: AZURE_STORAGE_USE_EMULATOR=true + AZURITE_BLOB_STORAGE_URL"]
async fn azurite_archive_conformance() {
    let blob_url = required("AZURITE_BLOB_STORAGE_URL");
    assert_eq!(required("AZURE_STORAGE_USE_EMULATOR"), "true");
    let container = std::env::var("LAYER_CONFORMANCE_AZURE_CONTAINER")
        .unwrap_or_else(|_| "layer-conformance".into());
    azurite::create_container(&blob_url, &container).await;
    let client = ObjectStoreClient::new(
        ObjectStoreUrl::parse(&format!("az://{container}/{}", run_id())).unwrap(),
        &S3Settings::default(),
    )
    .unwrap();
    // An az:// archive without the account name cannot write table paths.
    assert!(ArchiveStore::from_client(client.child(""), None).is_err());
    conformance(
        client,
        Some(azurite::ACCOUNT),
        &format!(
            "abfss://{container}@{}.dfs.core.windows.net/",
            azurite::ACCOUNT
        ),
    )
    .await;
}

/// `object_store` cannot create containers; sign one Create Container call
/// with Azurite's well-known development account key.
mod azurite {
    use base64::Engine;
    use hmac::{Hmac, Mac};
    use sha2::Sha256;

    pub const ACCOUNT: &str = "devstoreaccount1";
    const KEY: &str =
        "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
    const VERSION: &str = "2021-08-06";

    pub async fn create_container(blob_url: &str, container: &str) {
        let engine = base64::engine::general_purpose::STANDARD;
        let date = chrono::Utc::now()
            .format("%a, %d %b %Y %H:%M:%S GMT")
            .to_string();
        let string_to_sign = format!(
            "PUT\n\n\n\n\n\n\n\n\n\n\n\nx-ms-date:{date}\nx-ms-version:{VERSION}\n/{ACCOUNT}/{ACCOUNT}/{container}\nrestype:container"
        );
        let mut mac = Hmac::<Sha256>::new_from_slice(&engine.decode(KEY).unwrap()).unwrap();
        mac.update(string_to_sign.as_bytes());
        let signature = engine.encode(mac.finalize().into_bytes());
        let response = reqwest::Client::new()
            .put(format!(
                "{}/{ACCOUNT}/{container}?restype=container",
                blob_url.trim_end_matches('/')
            ))
            .header("x-ms-date", date)
            .header("x-ms-version", VERSION)
            .header("content-length", "0")
            .header("authorization", format!("SharedKey {ACCOUNT}:{signature}"))
            .send()
            .await
            .expect("reach Azurite");
        let status = response.status();
        // 201 created, 409 already exists.
        assert!(
            status.as_u16() == 201 || status.as_u16() == 409,
            "create container: {status} {}",
            response.text().await.unwrap_or_default()
        );
    }
}
