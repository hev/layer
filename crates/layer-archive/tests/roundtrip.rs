//! Export a namespace into the archive and restore it into an empty engine,
//! against an in-memory engine and an in-memory object store.
mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use common::FakeEngine;
use layer_archive::export::{export, repair_manifest, ExportOptions};
use layer_archive::files::{write_position_deletes, Sizing};
use layer_archive::iceberg::{
    self, Commit, FileContent, Operation, TableFile, TableRef, SUMMARY_COMPACTED_SEQ,
    SUMMARY_LOGICAL_BYTES, SUMMARY_ROWS,
};
use layer_archive::manifest;
use layer_archive::restore::{restore, RestoreOptions};
use layer_archive::runs::{list_runs, new_run_id, read_run, Run, RunKind, RunState};
use layer_archive::{ArchiveError, ArchiveStore};
use serde_json::{json, Value};
use vectorstore_core::s3::MockS3Client;

const NS: &str = "contracts";

fn store() -> ArchiveStore {
    ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://bucket/layer")
}

fn wire_schema() -> Value {
    json!({
        "title": {"type": "string", "full_text_search": true, "filterable": true},
        "pages": {"type": "int", "filterable": true},
        "score": {"type": "float", "filterable": true},
        "signed_at": {"type": "datetime", "filterable": true},
        "tags": {"type": "[]string", "filterable": true},
        "unset": {"type": "string", "filterable": true},
        "vector": {"type": "[4]f32", "ann": true},
    })
}

fn row(i: usize) -> Value {
    let mut row = json!({
        "id": format!("doc-{i:05}"),
        "title": format!("Agreement number {i}"),
        "pages": i % 40,
        "score": i as f64 / 3.0,
        "signed_at": format!("2026-{:02}-{:02}T08:30:00Z", 1 + i % 12, 1 + i % 28),
        "tags": [format!("team-{}", i % 5), "contract"],
        "vector": [(i as f32).sin(), (i as f32).cos(), 0.5, (i % 7) as f32 / 7.0],
    });
    if i.is_multiple_of(9) {
        // Sparse rows: no score, no tags.
        row.as_object_mut().unwrap().remove("score");
        row.as_object_mut().unwrap().remove("tags");
    }
    row
}

fn seeded(rows: usize) -> FakeEngine {
    let engine = FakeEngine::new();
    engine.seed(NS, wire_schema(), (0..rows).map(row).collect());
    engine
}

fn options() -> ExportOptions {
    let mut options = ExportOptions::new(NS);
    options.distance_metric = Some("cosine_distance".into());
    options.page_size = 100;
    options
}

async fn run_export(
    store: &ArchiveStore,
    engine: &FakeEngine,
    options: &ExportOptions,
) -> Result<(layer_archive::export::ExportReport, String), ArchiveError> {
    let id = new_run_id(RunKind::Export);
    let mut run = Run::new(store, &id, RunKind::Export, NS, "source");
    match export(store, engine, options, &mut run).await {
        Ok(report) => {
            run.succeed(serde_json::to_value(&report).unwrap())
                .await
                .unwrap();
            Ok((report, id))
        }
        Err(error) => {
            run.fail(&error).await;
            Err(error)
        }
    }
}

async fn run_restore(
    store: &ArchiveStore,
    engine: Arc<FakeEngine>,
    options: &RestoreOptions,
) -> Result<layer_archive::restore::RestoreReport, ArchiveError> {
    let id = new_run_id(RunKind::Restore);
    let mut run = Run::new(store, &id, RunKind::Restore, NS, &options.store);
    let result = restore(store, engine, options, &mut run).await;
    match &result {
        Ok(report) => run
            .succeed(serde_json::to_value(report).unwrap())
            .await
            .unwrap(),
        Err(error) => run.fail(error).await,
    }
    result
}

fn restore_options() -> RestoreOptions {
    let mut options = RestoreOptions::new(NS, "luxir-b", "luxir");
    options.engine_version = "0.1.0".into();
    options.max_rows_per_write = 64;
    options.sample_size = 50;
    options
}

/// Rows with vectors normalised to float32, so two engines compare equal
/// when they hold the same stored values.
fn normalised(engine: &FakeEngine) -> BTreeMap<String, Value> {
    engine
        .rows(NS)
        .into_iter()
        .map(|(id, mut row)| {
            if let Some(vector) = row.get_mut("vector").and_then(Value::as_array_mut) {
                for value in vector {
                    *value = json!(value.as_f64().unwrap() as f32);
                }
            }
            (id, Value::Object(row))
        })
        .collect()
}

#[tokio::test]
async fn export_then_restore_into_an_empty_engine_is_identical() {
    let store = store();
    let source = seeded(1_000);
    let (report, export_run) = run_export(&store, &source, &options()).await.unwrap();
    assert_eq!(report.rows, 1_000);
    assert_eq!(report.metadata_version, 1);
    assert!(report.logical_bytes > 0);
    assert!(report
        .table_location
        .starts_with("s3://bucket/layer/contracts/"));

    // The manifest describes the snapshot and holds the schema.
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    let table = manifest.table.clone().unwrap();
    assert_eq!(table.row_count, 1_000);
    assert_eq!(table.logical_bytes, report.logical_bytes);
    assert_eq!(table.compacted_seq, 0);
    assert_eq!(table.snapshot_id, report.snapshot_id);
    assert_eq!(manifest.schema.vectors["vector"].dimensions, 4);
    assert_eq!(
        manifest.schema.attributes["title"].flags["full_text_search"],
        true
    );
    assert!(manifest.engines.is_empty());

    // Restore into an engine that has never seen the namespace.
    let target = Arc::new(FakeEngine::new());
    let restored = run_restore(&store, target.clone(), &restore_options())
        .await
        .unwrap();
    assert_eq!(restored.rows, 1_000);
    assert!(restored.verification.passed);
    assert_eq!(restored.verification.engine_rows, 1_000);
    assert_eq!(restored.verification.sample_rows, 50);
    assert_eq!(restored.verification.sample_mismatches, 0);
    assert!(restored.writes >= 1_000 / 64);

    // Same rows, attribute for attribute and vector for vector.
    assert_eq!(normalised(&target), normalised(&source));
    // The namespace was created from the manifest's schema, flags included,
    // and the all-null column exists.
    let schema = target.schema(NS).unwrap();
    assert_eq!(schema["title"]["full_text_search"], true);
    assert_eq!(schema["vector"]["type"], "[4]f32");
    assert_eq!(schema["unset"]["type"], "string");

    // The engine is recorded with a lower-bound sequence.
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    assert_eq!(manifest.engines.len(), 1);
    let entry = &manifest.engines[0];
    assert_eq!(
        (entry.store.as_str(), entry.kind.as_str()),
        ("luxir-b", "luxir")
    );
    assert_eq!(entry.engine_version, "0.1.0");
    assert_eq!(entry.applied_seq, 0);
    assert_eq!(entry.loaded_from_snapshot, report.snapshot_id);

    // Both runs left a record with per-phase timings.
    let export_record = read_run(&store, NS, &export_run).await.unwrap().unwrap();
    assert_eq!(export_record.state, RunState::Succeeded);
    assert_eq!(
        export_record
            .phases
            .iter()
            .map(|p| p.name.as_str())
            .collect::<Vec<_>>(),
        vec!["schema", "scan", "commit", "manifest"]
    );
    assert_eq!(export_record.phases[1].detail["rows"], 1_000);
    assert!(export_record.checkpoint.is_none());
    let runs = list_runs(&store, NS, 10).await.unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0].kind, RunKind::Restore);
    assert_eq!(
        runs[0]
            .phases
            .iter()
            .map(|p| p.name.as_str())
            .collect::<Vec<_>>(),
        vec![
            "manifest",
            "create",
            "load",
            "verify-count",
            "verify-sample",
            "engines"
        ]
    );
}

#[tokio::test]
async fn an_interrupted_export_resumes_from_its_cursor() {
    let store = store();
    let source = seeded(950);
    let mut options = options();
    // Tiny files: every page closes one, so every page is a checkpoint.
    options.sizing = Sizing {
        target_file_bytes: 1,
        max_row_group_bytes: 64 * 1024,
    };
    *source.scan_pages_before_failure.lock().unwrap() = Some(4);
    let id = new_run_id(RunKind::Export);
    let mut run = Run::new(&store, &id, RunKind::Export, NS, "source");
    let error = export(&store, &source, &options, &mut run)
        .await
        .unwrap_err();
    assert!(matches!(error, ArchiveError::Engine(_)), "{error}");
    run.fail(&error).await;

    // Nothing was committed, but the run remembers where it stopped.
    let record = read_run(&store, NS, &id).await.unwrap().unwrap();
    assert_eq!(record.state, RunState::Failed);
    assert_eq!(record.rows, 400);
    let checkpoint = record.checkpoint.clone().unwrap();
    assert_eq!(checkpoint["cursor"], "doc-00399");
    assert_eq!(checkpoint["files"].as_array().unwrap().len(), 4);
    assert!(manifest::read(&store, NS)
        .await
        .unwrap()
        .unwrap()
        .manifest
        .table
        .is_none());

    // Resume: the scan continues after the cursor and reuses the four files.
    let mut run = Run::resume(&store, record);
    let report = export(&store, &source, &options, &mut run).await.unwrap();
    run.succeed(serde_json::to_value(&report).unwrap())
        .await
        .unwrap();
    assert_eq!(report.rows, 950);
    assert_eq!(report.data_files, 10);
    let record = read_run(&store, NS, &id).await.unwrap().unwrap();
    let scan = record
        .phases
        .iter()
        .rev()
        .find(|p| p.name == "scan")
        .unwrap();
    assert_eq!(scan.detail["resumedRows"], 400);

    // No row is lost or doubled.
    let target = Arc::new(FakeEngine::new());
    let restored = run_restore(&store, target.clone(), &restore_options())
        .await
        .unwrap();
    assert_eq!(restored.rows, 950);
    assert_eq!(normalised(&target), normalised(&source));
}

#[tokio::test]
async fn a_second_export_replaces_the_table_and_keeps_field_ids() {
    let store = store();
    let source = seeded(300);
    let (first, _) = run_export(&store, &source, &options()).await.unwrap();
    let before = manifest::read(&store, NS).await.unwrap().unwrap().manifest;

    // The namespace changes: rows deleted, a row rewritten, a column added.
    {
        let mut namespaces = source.namespaces.lock().unwrap();
        let ns = namespaces.get_mut(NS).unwrap();
        for i in 0..100 {
            ns.rows.remove(&format!("doc-{i:05}"));
        }
        ns.schema.insert(
            "reviewer".into(),
            json!({"type": "string", "filterable": true}),
        );
        ns.rows
            .get_mut("doc-00200")
            .unwrap()
            .insert("reviewer".into(), json!("adam"));
    }
    // The metric now comes from the manifest.
    let mut options = options();
    options.distance_metric = None;
    let (second, _) = run_export(&store, &source, &options).await.unwrap();
    assert_eq!(second.rows, 200);
    assert_eq!(second.metadata_version, 2);
    assert_ne!(second.snapshot_id, first.snapshot_id);
    assert_eq!(second.incarnation, first.incarnation);

    let after = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    assert_eq!(after.schema_version, before.schema_version + 1);
    for (name, id) in &before.schema.arrow_field_ids {
        assert_eq!(after.schema.arrow_field_ids[name], *id, "{name}");
    }
    assert!(after.schema.arrow_field_ids["reviewer"] > before.schema.last_column_id());

    // The table holds current rows only; the old snapshot is still listed.
    let table = TableRef::new(&store, NS, &after.incarnation);
    let state = iceberg::load(&store, &table).await.unwrap().unwrap();
    assert_eq!(state.metadata["snapshots"].as_array().unwrap().len(), 2);
    assert_eq!(state.metadata["schemas"].as_array().unwrap().len(), 2);
    let target = Arc::new(FakeEngine::new());
    run_restore(&store, target.clone(), &restore_options())
        .await
        .unwrap();
    assert_eq!(target.rows(NS).len(), 200);
    assert_eq!(normalised(&target), normalised(&source));
}

#[tokio::test]
async fn a_type_change_in_the_engine_is_refused_on_re_export() {
    let store = store();
    let source = seeded(10);
    run_export(&store, &source, &options()).await.unwrap();
    source
        .namespaces
        .lock()
        .unwrap()
        .get_mut(NS)
        .unwrap()
        .schema
        .insert("pages".into(), json!({"type": "string"}));
    let error = run_export(&store, &source, &options()).await.unwrap_err();
    assert!(matches!(error, ArchiveError::Invalid(_)), "{error}");
    assert!(error.to_string().contains("refused"), "{error}");
}

#[tokio::test]
async fn restore_refuses_a_target_that_holds_rows_or_an_unarchived_namespace() {
    let store = store();
    let target = Arc::new(FakeEngine::new());
    let error = run_restore(&store, target.clone(), &restore_options())
        .await
        .unwrap_err();
    assert!(matches!(error, ArchiveError::NotFound(_)), "{error}");

    let source = seeded(20);
    run_export(&store, &source, &options()).await.unwrap();
    target.seed(NS, wire_schema(), vec![row(999)]);
    let error = run_restore(&store, target.clone(), &restore_options())
        .await
        .unwrap_err();
    assert!(matches!(error, ArchiveError::Conflict(_)), "{error}");
    assert!(
        error.to_string().contains("already holds 1 rows"),
        "{error}"
    );
    assert_eq!(target.rows(NS).len(), 1);
}

#[tokio::test]
async fn restore_skips_position_deleted_rows() {
    let store = store();
    let source = seeded(120);
    let (report, _) = run_export(&store, &source, &options()).await.unwrap();
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    let table = TableRef::new(&store, NS, &manifest.incarnation);
    let state = iceberg::load(&store, &table).await.unwrap().unwrap();
    let data = iceberg::live_files(&store, &table, &state).await.unwrap();
    assert_eq!(data.len(), 1);

    // Delete positions 0, 5 and 119 of the data file, as a compactor would.
    let deletes: Vec<(String, i64)> = [0, 5, 119]
        .iter()
        .map(|pos| (data[0].path.clone(), *pos))
        .collect();
    let (bytes, count) = write_position_deletes(&deletes).unwrap();
    let relative = "data/00000000-pos-deletes.parquet";
    let size = bytes.len() as i64;
    assert!(store.create(&table.key(relative), bytes).await.unwrap());
    iceberg::commit(
        &store,
        &table,
        Some(&state),
        &manifest.schema,
        Commit {
            operation: Operation::RowDelta,
            data_files: Vec::new(),
            delete_files: vec![TableFile {
                content: FileContent::PositionDeletes,
                path: table.uri(relative),
                record_count: count,
                file_size: size,
            }],
            summary: BTreeMap::from([
                (SUMMARY_COMPACTED_SEQ.to_string(), "3".to_string()),
                (SUMMARY_ROWS.to_string(), "117".to_string()),
                (SUMMARY_LOGICAL_BYTES.to_string(), "1".to_string()),
            ]),
            properties: BTreeMap::new(),
            timestamp_ms: 1,
        },
    )
    .await
    .unwrap();

    // The manifest is behind the table until someone repairs it; restore does.
    let behind = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    assert_eq!(
        behind.table.as_ref().unwrap().snapshot_id,
        report.snapshot_id
    );
    let target = Arc::new(FakeEngine::new());
    let restored = run_restore(&store, target.clone(), &restore_options())
        .await
        .unwrap();
    assert_eq!(restored.rows, 117);
    assert_eq!(restored.metadata_version, 2);
    let rows = target.rows(NS);
    for gone in ["doc-00000", "doc-00005", "doc-00119"] {
        assert!(!rows.contains_key(gone), "{gone}");
    }
    assert!(rows.contains_key("doc-00001"));
    let repaired = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    assert_eq!(repaired.table.as_ref().unwrap().row_count, 117);
    assert_eq!(repaired.table.as_ref().unwrap().compacted_seq, 3);
    assert_eq!(repaired.engines[0].applied_seq, 3);
}

#[tokio::test]
async fn the_manifest_table_block_is_repaired_from_iceberg() {
    let store = store();
    let source = seeded(40);
    let (report, _) = run_export(&store, &source, &options()).await.unwrap();
    // Simulate a crash between the commit and the manifest update.
    manifest::update(&store, NS, |manifest| {
        manifest.table = None;
        Ok(())
    })
    .await
    .unwrap();
    let repaired = repair_manifest(&store, NS).await.unwrap().unwrap();
    let table = repaired.table.unwrap();
    assert_eq!(table.snapshot_id, report.snapshot_id);
    assert_eq!(table.row_count, 40);
    assert_eq!(table.logical_bytes, report.logical_bytes);
    assert_eq!(table.metadata_version, 1);
    assert!(repair_manifest(&store, "never-archived")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn a_row_the_engine_changed_fails_verification_and_is_not_recorded() {
    let store = store();
    let source = seeded(60);
    run_export(&store, &source, &options()).await.unwrap();
    let target = Arc::new(FakeEngine::new());
    *target.corrupt_id.lock().unwrap() = Some("doc-00007".into());
    let mut options = restore_options();
    options.sample_size = 1_000;
    let error = run_restore(&store, target.clone(), &options)
        .await
        .unwrap_err();
    assert!(matches!(error, ArchiveError::Conflict(_)), "{error}");
    assert!(
        error.to_string().contains("sample mismatches 1 of 60"),
        "{error}"
    );
    assert!(error.to_string().contains("doc-00007"), "{error}");
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    assert!(manifest.engines.is_empty());
    let runs = list_runs(&store, NS, 1).await.unwrap();
    assert_eq!(runs[0].state, RunState::Failed);
}

#[tokio::test]
async fn embedding_requests_during_a_restore_fail_it() {
    let store = store();
    let source = seeded(30);
    run_export(&store, &source, &options()).await.unwrap();

    // The counter stays put: the restore passes and reports zero.
    let counter = Arc::new(AtomicU64::new(17));
    let mut options = restore_options();
    let read = counter.clone();
    options.embed_requests = Some(Arc::new(move || read.load(Ordering::SeqCst)));
    let restored = run_restore(&store, Arc::new(FakeEngine::new()), &options)
        .await
        .unwrap();
    assert_eq!(restored.verification.embed_requests, Some(0));

    // The counter moves while the restore runs: it fails.
    let moving = Arc::new(AtomicU64::new(0));
    let read = moving.clone();
    options.embed_requests = Some(Arc::new(move || read.fetch_add(1, Ordering::SeqCst)));
    let error = run_restore(&store, Arc::new(FakeEngine::new()), &options)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("embedding requests during restore 1"),
        "{error}"
    );
}

#[tokio::test]
async fn transient_engine_failures_are_retried_and_refusals_are_not() {
    let store = store();
    let source = seeded(30);
    run_export(&store, &source, &options()).await.unwrap();

    // Two 503s in a row: the writes are retried and the restore completes.
    let flaky = Arc::new(FakeEngine::new());
    *flaky.failing_writes.lock().unwrap() = 2;
    let restored = run_restore(&store, flaky.clone(), &restore_options())
        .await
        .unwrap();
    assert_eq!(restored.rows, 30);
    assert_eq!(flaky.rows(NS).len(), 30);

    // A refusal is not retried: the engine holds the attribute as another type.
    let refusing = Arc::new(FakeEngine::new());
    refusing.seed(NS, json!({"pages": {"type": "string"}}), Vec::new());
    let error = run_restore(&store, refusing.clone(), &restore_options())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("HTTP 400"), "{error}");
    assert_eq!(refusing.writes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn embedding_profiles_travel_with_the_archive() {
    let store = store();
    let source = seeded(15);
    let profiles = json!([{"source": "title", "target": "vector", "model": "bge-m3", "dims": 4}]);
    source
        .namespaces
        .lock()
        .unwrap()
        .get_mut(NS)
        .unwrap()
        .profiles = Some(profiles.clone());
    run_export(&store, &source, &options()).await.unwrap();
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    let set = manifest.active_embedding_profiles.clone().unwrap();
    assert_eq!(manifest.embedding_profiles[&set], profiles);

    let target = Arc::new(FakeEngine::new());
    let restored = run_restore(&store, target.clone(), &restore_options())
        .await
        .unwrap();
    // The engine that holds profiles got them back; the caller gets them too.
    assert_eq!(restored.embedding_profiles, Some(profiles.clone()));
    assert_eq!(
        target.namespaces.lock().unwrap().get(NS).unwrap().profiles,
        Some(profiles)
    );
}

#[tokio::test]
async fn u64_ids_above_i64_max_are_refused_on_export() {
    let store = store();
    let mut engine = FakeEngine::new();
    engine.numeric_ids = true;
    let mut schema = wire_schema();
    schema["id"] = json!({"type": "uint"});
    engine.seed(
        NS,
        schema.clone(),
        vec![
            json!({"id": 7, "title": "seven", "vector": [1.0, 0.0, 0.0, 0.0]}),
            json!({"id": 9_000_000_000u64, "title": "big", "vector": [0.0, 1.0, 0.0, 0.0]}),
        ],
    );
    let (report, _) = run_export(&store, &engine, &options()).await.unwrap();
    assert_eq!(report.rows, 2);
    // Numeric ids go back to the engine as numbers.
    let mut target = FakeEngine::new();
    target.numeric_ids = true;
    let target = Arc::new(target);
    run_restore(&store, target.clone(), &restore_options())
        .await
        .unwrap();
    assert_eq!(target.rows(NS)["9000000000"]["title"], "big");

    engine.seed(
        NS,
        schema,
        vec![json!({"id": u64::MAX, "title": "too big", "vector": [0.0, 0.0, 1.0, 0.0]})],
    );
    let error = run_export(&store, &engine, &options()).await.unwrap_err();
    assert!(error.to_string().contains("above i64::MAX"), "{error}");
}

#[tokio::test]
async fn the_scan_names_every_column_and_is_prepared_first() {
    let store = store();
    let mut source = seeded(250);
    // Like turbopuffer: a vector projection needs a prepared schema.
    source.require_prepare = true;
    let (report, _) = run_export(&store, &source, &options()).await.unwrap();
    assert_eq!(report.rows, 250);
    assert_eq!(source.prepares.load(Ordering::SeqCst), 1);
    let projections = source.projections.lock().unwrap();
    assert_eq!(projections.len(), 3);
    for projection in projections.iter() {
        let mut names = projection.clone().expect("the scan names its columns");
        names.sort();
        assert_eq!(
            names,
            [
                "pages",
                "score",
                "signed_at",
                "tags",
                "title",
                "unset",
                "vector"
            ]
        );
    }
}

#[tokio::test]
async fn a_scan_that_withholds_vectors_fails_the_export() {
    let store = store();
    let mut source = seeded(40);
    source.withhold_vectors = true;
    let error = run_export(&store, &source, &options()).await.unwrap_err();
    assert!(matches!(error, ArchiveError::Engine(_)), "{error}");
    assert!(
        error
            .to_string()
            .contains("no values for vector column \"vector\" across 40 rows"),
        "{error}"
    );
    // Nothing was committed.
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    assert!(manifest.table.is_none());
    // An empty namespace has no vectors to withhold.
    let store = self::store();
    let mut empty = seeded(0);
    empty.withhold_vectors = true;
    run_export(&store, &empty, &options()).await.unwrap();
}

#[tokio::test]
async fn an_empty_namespace_exports_and_restores_as_an_empty_table() {
    let store = store();
    let source = seeded(0);
    let (report, _) = run_export(&store, &source, &options()).await.unwrap();
    assert_eq!((report.rows, report.data_files), (0, 0));
    let target = Arc::new(FakeEngine::new());
    let restored = run_restore(&store, target.clone(), &restore_options())
        .await
        .unwrap();
    assert_eq!(restored.rows, 0);
    assert!(restored.verification.passed);
    assert_eq!(target.schema(NS).unwrap()["vector"]["type"], "[4]f32");
}
