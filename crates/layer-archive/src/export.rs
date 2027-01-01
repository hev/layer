//! Backfill: export a namespace from its engine into a snapshot.
//!
//! The export reads the whole namespace through the store's exhaustive
//! strong scan, vectors included, and commits it as one Iceberg snapshot. No
//! embedding is involved. Rows carry sequence 0, so once write-ahead exists
//! any logged write for the same id wins.
//!
//! This is also "snapshot mode": a full export with no change to the write
//! path. Each export replaces the table's contents; earlier snapshots keep
//! their own files.
//!
//! An export is resumable by id cursor. After each data file is durably
//! written the run record stores the scan cursor and the files so far; a
//! resumed run continues from there. Writes that land between the two halves
//! of a resumed scan may or may not be included, so pause writers for an
//! export that must be exact.
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use vectorstore_core::turbopuffer::TurbopufferClient;

use crate::engine;
use crate::files::{DataFileWriter, Sizing};
use crate::iceberg::{
    self, Commit, FileContent, Operation, TableFile, TableRef, TableState,
    PROPERTY_MANIFEST_FORMAT, PROPERTY_NAMESPACE, SUMMARY_COMPACTED_SEQ, SUMMARY_LOGICAL_BYTES,
    SUMMARY_ROWS,
};
use crate::manifest::{self, Manifest, Mode, TableBlock, FORMAT_VERSION};
use crate::rows::{RowEncoder, Stamp};
use crate::runs::Run;
use crate::schema::{Declared, NamespaceSchema};
use crate::store::{check_namespace, now_rfc3339, ArchiveError, ArchiveStore, Result};

/// Rows are handed to the Parquet writer in batches of about this size, so a
/// row group closes close to its cap.
const ENCODE_BATCH_BYTES: usize = 2 * 1024 * 1024;
/// How often the engine's scan preparation is refreshed. turbopuffer's is
/// valid for a minute.
const PREPARE_EVERY: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
pub struct ExportOptions {
    pub namespace: String,
    /// The namespace's distance metric, for engines whose schema does not
    /// report one. Ignored when the schema or the manifest already has it.
    pub distance_metric: Option<String>,
    /// Rows per scan page.
    pub page_size: u32,
    pub sizing: Sizing,
    /// Where the namespace's blobs live, recorded in the manifest.
    pub blobs_prefix: Option<String>,
    /// Embedding profiles the gateway holds for the namespace, used when the
    /// engine itself holds none.
    pub profiles: Option<Value>,
}

impl ExportOptions {
    pub fn new(namespace: &str) -> Self {
        Self {
            namespace: namespace.to_string(),
            distance_metric: None,
            page_size: 5_000,
            sizing: Sizing::default(),
            blobs_prefix: None,
            profiles: None,
        }
    }
}

/// Where an interrupted export resumes.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Checkpoint {
    incarnation: String,
    /// The last id durably written; the scan continues after it.
    cursor: Option<String>,
    files: Vec<CheckpointFile>,
    rows: u64,
    logical_bytes: u64,
    ts_micros: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct CheckpointFile {
    path: String,
    rows: i64,
    bytes: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportReport {
    pub namespace: String,
    pub incarnation: String,
    pub table_location: String,
    pub metadata_version: u64,
    pub snapshot_id: i64,
    pub rows: u64,
    pub logical_bytes: u64,
    pub data_files: usize,
    pub file_bytes: u64,
    pub schema_version: u64,
}

/// The manifest's `table` block as the Iceberg metadata states it.
pub fn table_block(state: &TableState) -> TableBlock {
    let snapshot_id = state.current_snapshot_id().unwrap_or(-1);
    let mut extra = Map::new();
    if let Some(mut reference) = state
        .summary(crate::bm25_sidecar::SUMMARY)
        .and_then(|value| serde_json::from_str::<Map<String, Value>>(value).ok())
    {
        reference.insert("snapshotId".into(), json!(snapshot_id));
        extra.insert("bm25".into(), Value::Object(reference));
    }
    if let Some(raw) = state
        .summary(crate::value_counts::SUMMARY)
        .filter(|raw| raw.len() <= crate::value_counts::MAX_SUMMARY_BYTES)
    {
        extra.insert(crate::value_counts::EXTRA.into(), json!(raw));
    }
    TableBlock {
        format: "iceberg".to_string(),
        location: state.location().to_string(),
        metadata_version: state.version,
        snapshot_id,
        compacted_seq: state
            .summary(SUMMARY_COMPACTED_SEQ)
            .and_then(|value| value.parse().ok())
            .unwrap_or(0),
        row_count: state
            .summary_u64(SUMMARY_ROWS)
            .or_else(|| state.summary_u64("total-records"))
            .unwrap_or(0),
        logical_bytes: state.summary_u64(SUMMARY_LOGICAL_BYTES).unwrap_or(0),
        extra,
    }
}

/// Repair the manifest's `table` block from the Iceberg metadata. The table
/// is the authority: a crash between a commit and the manifest update leaves
/// the manifest behind, never wrong, and the next reader or writer fixes it.
pub async fn repair_manifest(store: &ArchiveStore, namespace: &str) -> Result<Option<Manifest>> {
    let Some(current) = manifest::read(store, namespace).await? else {
        return Ok(None);
    };
    let table = TableRef::new(store, namespace, &current.manifest.incarnation);
    let Some(state) = iceberg::load(store, &table).await? else {
        return Ok(Some(current.manifest));
    };
    let block = table_block(&state);
    if current.manifest.table.as_ref() == Some(&block) {
        return Ok(Some(current.manifest));
    }
    // Keep fields a newer writer added to the block.
    manifest::update(store, namespace, |manifest| {
        if manifest.incarnation != current.manifest.incarnation
            || manifest.deleted_at.is_some()
            || manifest.table.as_ref().is_some_and(|table| {
                table.metadata_version > block.metadata_version
                    || (table.metadata_version == block.metadata_version
                        && table.extra.get(crate::value_counts::EXTRA)
                            == block.extra.get(crate::value_counts::EXTRA))
            })
        {
            return Ok(());
        }
        let mut extra = manifest
            .table
            .as_ref()
            .map(|table| table.extra.clone())
            .unwrap_or_default();
        extra.remove("bm25");
        extra.remove(crate::value_counts::EXTRA);
        extra.extend(block.extra.clone());
        manifest.table = Some(TableBlock {
            extra,
            ..block.clone()
        });
        Ok(())
    })
    .await
    .map(Some)
}

/// Fold the engine's schema into the manifest's. Field ids already handed
/// out never change; a type change is refused.
fn merge_schema(target: &mut NamespaceSchema, engine: &NamespaceSchema) -> Result<bool> {
    if target.id_type != engine.id_type {
        return Err(ArchiveError::Invalid(format!(
            "id type changed from {:?} to {:?}; the namespace must be archived anew",
            target.id_type, engine.id_type
        )));
    }
    let mut changed = false;
    for (name, attribute) in &engine.attributes {
        changed |= target
            .evolve(name, Declared::Attribute(attribute.clone()))?
            .bumps_version();
    }
    for (name, vector) in &engine.vectors {
        changed |= target
            .evolve(name, Declared::Vector(vector.clone()))?
            .bumps_version();
    }
    Ok(changed)
}

/// Create or update the namespace's manifest for this export.
async fn prepare_manifest(
    store: &ArchiveStore,
    options: &ExportOptions,
    engine_schema: &NamespaceSchema,
    profiles: Option<&Value>,
) -> Result<Manifest> {
    let namespace = &options.namespace;
    if manifest::read(store, namespace).await?.is_none() {
        let mut fresh = Manifest::new(namespace, engine_schema.clone(), now_rfc3339());
        fresh.blobs.prefix = options.blobs_prefix.clone();
        fresh.set_embedding_profiles(profiles);
        if manifest::create(store, &fresh).await? {
            return Ok(fresh);
        }
        // Lost a creation race: fall through and update the winner's.
    }
    manifest::update(store, namespace, |current| {
        if current.mode == Mode::WriteAhead {
            return Err(ArchiveError::Conflict(
                "use compaction for a write-ahead archive".into(),
            ));
        }
        if current.deleted_at.is_some() {
            return Err(ArchiveError::Conflict(format!(
                "namespace {namespace:?} was deleted at {}; its archive is awaiting purge",
                current.deleted_at.as_deref().unwrap_or("")
            )));
        }
        if merge_schema(&mut current.schema, engine_schema)? {
            current.schema_version += 1;
        }
        current.set_embedding_profiles(profiles);
        if options.blobs_prefix.is_some() {
            current.blobs.prefix = options.blobs_prefix.clone();
        }
        Ok(())
    })
    .await
}

struct Timers {
    scan: Duration,
    encode: Duration,
    upload: Duration,
    pages: u64,
}

async fn upload_file(
    store: &ArchiveStore,
    table: &TableRef,
    writer: DataFileWriter,
    timers: &mut Timers,
) -> Result<Option<CheckpointFile>> {
    if writer.rows() == 0 {
        return Ok(None);
    }
    let started = Instant::now();
    let (bytes, rows) = writer.finish()?;
    timers.encode += started.elapsed();
    let relative = format!("data/{}.parquet", uuid::Uuid::new_v4());
    let size = bytes.len() as i64;
    let started = Instant::now();
    if !store.create(&table.key(&relative), bytes).await? {
        return Err(ArchiveError::Conflict(format!("{relative} already exists")));
    }
    timers.upload += started.elapsed();
    Ok(Some(CheckpointFile {
        path: table.uri(&relative),
        rows,
        bytes: size,
    }))
}

/// Export `options.namespace` from `engine` into the archive.
///
/// `run` is saved as the export advances. When it carries a checkpoint (a
/// resumed run), the scan continues from it.
pub async fn export(
    store: &ArchiveStore,
    engine: &dyn TurbopufferClient,
    options: &ExportOptions,
    run: &mut Run,
) -> Result<ExportReport> {
    let namespace = options.namespace.as_str();
    check_namespace(namespace)?;

    // Schema and manifest.
    let started = Instant::now();
    let wire = engine::schema(engine, namespace).await?.ok_or_else(|| {
        ArchiveError::NotFound(format!(
            "namespace {namespace:?} does not exist in the engine"
        ))
    })?;
    let existing = manifest::read(store, namespace).await?;
    let metric = options.distance_metric.clone().or_else(|| {
        existing.as_ref().and_then(|current| {
            current
                .manifest
                .schema
                .distance_metric()
                .map(str::to_string)
        })
    });
    let engine_schema = NamespaceSchema::from_wire(&wire, metric.as_deref())?;
    let profiles = match engine::embedding_profiles(engine, namespace).await? {
        Some(profiles) => Some(profiles),
        None => options.profiles.clone(),
    };
    let manifest = prepare_manifest(store, options, &engine_schema, profiles.as_ref()).await?;
    let schema = &manifest.schema;
    let table = TableRef::new(store, namespace, &manifest.incarnation);
    run.phase(
        "schema",
        started,
        json!({"schemaVersion": manifest.schema_version, "columns": schema.arrow_field_ids.len()}),
    )
    .await?;

    // Resume from the run's checkpoint when it belongs to this incarnation.
    let mut checkpoint = run
        .record
        .checkpoint
        .take()
        .and_then(|value| serde_json::from_value::<Checkpoint>(value).ok())
        .filter(|checkpoint| checkpoint.incarnation == manifest.incarnation)
        .unwrap_or_else(|| Checkpoint {
            incarnation: manifest.incarnation.clone(),
            ts_micros: chrono::Utc::now().timestamp_micros(),
            ..Checkpoint::default()
        });
    let resumed_rows = checkpoint.rows;
    let stamp = Stamp {
        seq: 0,
        ts_micros: checkpoint.ts_micros,
        embed: manifest.active_embedding_profiles.as_deref(),
    };

    // Scan, encode, upload.
    let started = Instant::now();
    let mut timers = Timers {
        scan: Duration::ZERO,
        encode: Duration::ZERO,
        upload: Duration::ZERO,
        pages: 0,
    };
    let mut encoder = RowEncoder::new(schema)?;
    let mut writer = DataFileWriter::new(schema, options.sizing)?;
    let mut cursor = checkpoint.cursor.clone();
    let mut pending_rows = 0u64;
    let mut pending_logical = 0u64;
    // Every data column by name: attributes and vectors. An engine's default
    // projection is not trusted to include vectors.
    let column_names: Vec<String> = schema
        .attributes
        .keys()
        .chain(schema.vectors.keys())
        .cloned()
        .collect();
    let mut vector_values: BTreeMap<&str, u64> = schema
        .vectors
        .keys()
        .map(|name| (name.as_str(), 0))
        .collect();
    let mut prepared: Option<Instant> = None;
    loop {
        let scan_started = Instant::now();
        if prepared.is_none_or(|at| at.elapsed() >= PREPARE_EVERY) {
            engine::prepare_scan(engine, namespace).await?;
            prepared = Some(Instant::now());
        }
        let page = engine::scan_page(
            engine,
            namespace,
            cursor.as_deref(),
            options.page_size.max(1),
            &column_names,
        )
        .await?;
        timers.scan += scan_started.elapsed();
        timers.pages += 1;

        let encode_started = Instant::now();
        let before = encoder.logical_bytes();
        for document in &page.documents {
            let attributes: Map<String, Value> = document
                .attributes
                .iter()
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect();
            for (name, count) in vector_values.iter_mut() {
                *count += u64::from(attributes.get(*name).is_some_and(|value| !value.is_null()));
            }
            encoder.push(&document.id, &attributes, stamp)?;
            if encoder.buffered_bytes() >= ENCODE_BATCH_BYTES {
                let bytes = encoder.buffered_bytes();
                writer.write(&encoder.finish()?, bytes)?;
            }
        }
        if !encoder.is_empty() {
            let bytes = encoder.buffered_bytes();
            writer.write(&encoder.finish()?, bytes)?;
        }
        pending_rows += page.documents.len() as u64;
        pending_logical += encoder.logical_bytes() - before;
        timers.encode += encode_started.elapsed();

        let last_id = page.documents.last().map(|document| document.id.clone());
        let done = page.next_cursor.is_none();
        cursor = page.next_cursor.or(last_id);
        if writer.is_full() || done {
            // A page boundary: everything scanned so far is in closed files.
            let full = std::mem::replace(&mut writer, DataFileWriter::new(schema, options.sizing)?);
            if let Some(file) = upload_file(store, &table, full, &mut timers).await? {
                checkpoint.files.push(file);
            }
            checkpoint.cursor = cursor.clone();
            checkpoint.rows += std::mem::take(&mut pending_rows);
            checkpoint.logical_bytes += std::mem::take(&mut pending_logical);
            run.record.rows = checkpoint.rows;
            run.record.checkpoint = Some(serde_json::to_value(&checkpoint).expect("checkpoint"));
            run.save().await?;
        }
        if done {
            break;
        }
    }
    // A vector column the engine declares but returned no value for, in a
    // namespace that has rows, means the scan withheld vectors. Committing
    // that snapshot would archive the namespace without its embeddings.
    let scanned_rows = checkpoint.rows - resumed_rows;
    if let Some((name, _)) = vector_values
        .iter()
        .find(|(_, count)| **count == 0 && scanned_rows > 0)
    {
        return Err(ArchiveError::Engine(format!(
            "the engine returned no values for vector column {name:?} across {scanned_rows} rows; refusing to archive the namespace without its vectors"
        )));
    }
    let file_bytes: u64 = checkpoint.files.iter().map(|file| file.bytes as u64).sum();
    run.phase(
        "scan",
        started,
        json!({
            "rows": checkpoint.rows,
            "resumedRows": resumed_rows,
            "pages": timers.pages,
            "dataFiles": checkpoint.files.len(),
            "fileBytes": file_bytes,
            "logicalBytes": checkpoint.logical_bytes,
            "engineScanSeconds": timers.scan.as_secs_f64(),
            "encodeSeconds": timers.encode.as_secs_f64(),
            "uploadSeconds": timers.upload.as_secs_f64(),
        }),
    )
    .await?;

    // Commit the snapshot: one create-only put of the next metadata version.
    let started = Instant::now();
    let base = iceberg::load(store, &table).await?;
    let mut properties: BTreeMap<String, String> = schema.vector_properties();
    properties.insert(PROPERTY_NAMESPACE.into(), namespace.to_string());
    properties.insert(PROPERTY_MANIFEST_FORMAT.into(), FORMAT_VERSION.to_string());
    properties.insert("write.format.default".into(), "parquet".into());
    properties.insert("write.parquet.compression-codec".into(), "zstd".into());
    let state = iceberg::commit(
        store,
        &table,
        base.as_ref(),
        schema,
        Commit {
            operation: Operation::Replace,
            data_files: checkpoint
                .files
                .iter()
                .map(|file| TableFile {
                    content: FileContent::Data,
                    path: file.path.clone(),
                    record_count: file.rows,
                    file_size: file.bytes,
                })
                .collect(),
            delete_files: Vec::new(),
            summary: BTreeMap::from([
                (SUMMARY_COMPACTED_SEQ.to_string(), "0".to_string()),
                (SUMMARY_ROWS.to_string(), checkpoint.rows.to_string()),
                (
                    SUMMARY_LOGICAL_BYTES.to_string(),
                    checkpoint.logical_bytes.to_string(),
                ),
            ]),
            properties,
            timestamp_ms: chrono::Utc::now().timestamp_millis(),
        },
    )
    .await?;
    run.phase(
        "commit",
        started,
        json!({"metadataVersion": state.version, "snapshotId": state.current_snapshot_id()}),
    )
    .await?;

    // The manifest follows the table.
    let started = Instant::now();
    let manifest = repair_manifest(store, namespace)
        .await?
        .ok_or_else(|| ArchiveError::Conflict("manifest disappeared during export".into()))?;
    run.phase("manifest", started, json!({})).await?;

    Ok(ExportReport {
        namespace: namespace.to_string(),
        incarnation: manifest.incarnation.clone(),
        table_location: table.location.clone(),
        metadata_version: state.version,
        snapshot_id: state.current_snapshot_id().unwrap_or(-1),
        rows: checkpoint.rows,
        logical_bytes: checkpoint.logical_bytes,
        data_files: checkpoint.files.len(),
        file_bytes,
        schema_version: manifest.schema_version,
    })
}
