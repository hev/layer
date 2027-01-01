//! Restore: rebuild a namespace in an empty engine from its snapshot.
//!
//! 1. Read `_layer.json` (repaired from the Iceberg metadata first) and take
//!    the latest snapshot.
//! 2. Create the namespace in the target engine from the manifest's schema,
//!    and hand back the embedding profiles the engine holds.
//! 3. Stream the snapshot: data files minus position deletes, in bounded
//!    parallel writes through the engine's ordinary write API.
//! 4. Verify: the row count against the manifest, then a sample of rows
//!    fetched by id and compared attribute for attribute and vector for
//!    vector.
//! 5. Record the engine in the manifest's `engines` block.
//!
//! Restore talks to the store client directly, below the gateway's embedding
//! step, and takes no embedder: it cannot embed even by mistake. Vectors
//! travel as the exact `float32` values in the archive.
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use vectorstore_core::turbopuffer::{TurbopufferClient, EMBEDDING_PROFILES_KEY};

use crate::engine;
use crate::export::repair_manifest;
use crate::files::{read_position_deletes, read_row_group, row_groups};
use crate::iceberg::{self, FileContent, TableRef};
use crate::manifest::{self, EngineEntry};
use crate::rows::{canonical_json, decode_batch};
use crate::runs::Run;
use crate::schema::{AttributeType, ColumnKind, IdType, NamespaceSchema, Scalar};
use crate::store::{check_namespace, now_rfc3339, ArchiveError, ArchiveStore, Result};

/// Reads the embedding request counter for the namespace being restored.
pub type EmbedRequests = Arc<dyn Fn() -> u64 + Send + Sync>;

#[derive(Clone)]
pub struct RestoreOptions {
    pub namespace: String,
    /// VectorStore name and kind, recorded in the manifest.
    pub store: String,
    pub store_kind: String,
    /// The engine's pinned version, from configuration.
    pub engine_version: String,
    /// Engine writes in flight at once.
    pub parallelism: usize,
    /// Most rows in one engine write.
    pub max_rows_per_write: usize,
    /// Approximate cap on one write's JSON body.
    pub max_write_bytes: usize,
    /// Rows fetched back and compared after the load.
    pub sample_size: usize,
    /// The gateway's embedding request counter for this namespace, read
    /// before and after; a restore that moved it fails verification.
    pub embed_requests: Option<EmbedRequests>,
}

impl RestoreOptions {
    pub fn new(namespace: &str, store: &str, store_kind: &str) -> Self {
        Self {
            namespace: namespace.to_string(),
            store: store.to_string(),
            store_kind: store_kind.to_string(),
            engine_version: "unknown".to_string(),
            parallelism: 4,
            max_rows_per_write: 5_000,
            max_write_bytes: 64 * 1024 * 1024,
            sample_size: 1_000,
            embed_requests: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Verification {
    pub passed: bool,
    pub manifest_rows: u64,
    pub engine_rows: u64,
    pub sample_rows: usize,
    pub sample_mismatches: usize,
    /// Sampled `float` values that matched within two units in the last
    /// place but not bit for bit: the gateway's JSON float parsing is
    /// best-effort, so a double read back from an engine can be one off.
    pub sample_inexact_floats: usize,
    /// The first few mismatches, for the operator.
    pub mismatch_examples: Vec<String>,
    /// Embedding requests for this namespace during the restore; must be 0.
    pub embed_requests: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreReport {
    pub namespace: String,
    pub store: String,
    pub snapshot_id: i64,
    pub metadata_version: u64,
    pub rows: u64,
    pub data_files: usize,
    pub file_bytes: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub wal_bytes: u64,
    pub writes: u64,
    pub verification: Verification,
    /// The manifest's active embedding profile set, for the caller to put
    /// back where the gateway keeps profiles for this kind of store.
    #[serde(skip)]
    pub embedding_profiles: Option<Value>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// A stable 64-bit key per id: which rows are sampled does not depend on
/// file layout or load order.
fn sample_key(id: &str) -> u64 {
    let digest = Sha256::digest(id.as_bytes());
    u64::from_be_bytes(digest[..8].try_into().expect("8 bytes"))
}

fn id_text(id: &Value) -> String {
    match id {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn numbers_equal(a: &Value, b: &Value) -> bool {
    match (a.as_i64(), b.as_i64()) {
        (Some(a), Some(b)) => a == b,
        _ => match (a.as_f64(), b.as_f64()) {
            (Some(a), Some(b)) => a == b || (a.is_nan() && b.is_nan()),
            _ => false,
        },
    }
}

/// How far apart two doubles may be and still count as the same `float`.
///
/// The gateway parses JSON numbers with `serde_json`'s default best-effort
/// float parser, which can be one unit in the last place off for a number
/// with 16 or 17 significant digits. A `float` read back from an engine has
/// been through that parser, so it is compared within this distance and the
/// number of inexact matches is reported. Vectors are compared as `float32`,
/// where the error vanishes, and must match bit for bit.
const FLOAT_ULPS: i64 = 2;

/// `Some(exact)` when the two numbers are the same `float`.
fn floats_equal(a: &Value, b: &Value) -> Option<bool> {
    if numbers_equal(a, b) {
        return Some(true);
    }
    let (a, b) = (a.as_f64()?, b.as_f64()?);
    if !a.is_finite() || !b.is_finite() || a.is_sign_negative() != b.is_sign_negative() {
        return None;
    }
    let distance = (a.to_bits() as i64).wrapping_sub(b.to_bits() as i64).abs();
    (distance <= FLOAT_ULPS).then_some(false)
}

fn instants_equal(a: &Value, b: &Value) -> bool {
    let micros = |value: &Value| match value {
        Value::String(text) => chrono::DateTime::parse_from_rfc3339(text)
            .ok()
            .map(|instant| instant.timestamp_micros()),
        Value::Number(number) => number.as_i64().and_then(|ms| ms.checked_mul(1_000)),
        _ => None,
    };
    matches!((micros(a), micros(b)), (Some(a), Some(b)) if a == b)
}

fn scalars_equal(scalar: Scalar, a: &Value, b: &Value, inexact: &mut usize) -> bool {
    match scalar {
        Scalar::String | Scalar::Bool => a == b,
        Scalar::Uuid => match (a.as_str(), b.as_str()) {
            (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
            _ => false,
        },
        Scalar::Int | Scalar::Uint => numbers_equal(a, b),
        Scalar::Float => match floats_equal(a, b) {
            Some(exact) => {
                *inexact += usize::from(!exact);
                true
            }
            None => false,
        },
        Scalar::Datetime => instants_equal(a, b),
    }
}

/// Whether two vectors hold the same `float32` values, bit for bit.
fn vectors_equal(a: &Value, b: &Value) -> bool {
    let (Some(a), Some(b)) = (a.as_array(), b.as_array()) else {
        return false;
    };
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(a, b)| match (a.as_f64(), b.as_f64()) {
                (Some(a), Some(b)) => (a as f32).to_bits() == (b as f32).to_bits(),
                _ => false,
            })
}

/// The result of comparing an archived row with the engine's row.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RowComparison {
    /// What differs; `None` when the rows are the same.
    pub difference: Option<String>,
    /// `float` values that matched within [`FLOAT_ULPS`] but not bit for bit.
    pub inexact_floats: usize,
}

/// Compare an archived row with the row the engine returned. A null and an
/// absent attribute are the same thing.
pub fn compare_rows(
    schema: &NamespaceSchema,
    archived: &Map<String, Value>,
    engine: &Map<String, Value>,
) -> RowComparison {
    let mut inexact = 0usize;
    let difference = row_difference(schema, archived, engine, &mut inexact);
    RowComparison {
        difference,
        inexact_floats: inexact,
    }
}

fn row_difference(
    schema: &NamespaceSchema,
    archived: &Map<String, Value>,
    engine: &Map<String, Value>,
    inexact: &mut usize,
) -> Option<String> {
    let columns = match schema.columns() {
        Ok(columns) => columns,
        Err(error) => return Some(error.to_string()),
    };
    let present = |row: &Map<String, Value>, name: &str| -> Option<Value> {
        row.get(name).filter(|value| !value.is_null()).cloned()
    };
    for column in &columns {
        if matches!(
            column.kind,
            ColumnKind::Seq | ColumnKind::Ts | ColumnKind::Embed
        ) {
            continue;
        }
        let (a, b) = match (
            present(archived, &column.name),
            present(engine, &column.name),
        ) {
            (None, None) => continue,
            (Some(a), Some(b)) => (a, b),
            (Some(_), None) => return Some(format!("{:?} is missing in the engine", column.name)),
            (None, Some(_)) => return Some(format!("{:?} is set in the engine only", column.name)),
        };
        let equal = match column.kind {
            ColumnKind::Id(IdType::U64) => numbers_equal(&a, &b),
            ColumnKind::Id(IdType::Uuid) => scalars_equal(Scalar::Uuid, &a, &b, inexact),
            ColumnKind::Id(IdType::String) => a == b,
            ColumnKind::Attribute(AttributeType::Scalar(scalar)) => {
                scalars_equal(scalar, &a, &b, inexact)
            }
            ColumnKind::Attribute(AttributeType::List(scalar)) => {
                match (a.as_array(), b.as_array()) {
                    (Some(a), Some(b)) => {
                        a.len() == b.len()
                            && a.iter()
                                .zip(b)
                                .all(|(a, b)| scalars_equal(scalar, a, b, inexact))
                    }
                    _ => false,
                }
            }
            ColumnKind::Attribute(AttributeType::Json) => canonical_json(&a) == canonical_json(&b),
            ColumnKind::Vector { .. } => vectors_equal(&a, &b),
            ColumnKind::Seq | ColumnKind::Ts | ColumnKind::Embed => true,
        };
        if !equal {
            return Some(format!("{:?} differs", column.name));
        }
    }
    for name in engine.keys() {
        if name.starts_with('$') || columns.iter().any(|column| &column.name == name) {
            continue;
        }
        if engine[name].is_null() {
            continue;
        }
        return Some(format!("{name:?} is not in the archived schema"));
    }
    None
}

/// One decoded batch on its way into the engine.
struct BatchJob {
    engine: Arc<dyn TurbopufferClient>,
    schema: Arc<NamespaceSchema>,
    template: Arc<Map<String, Value>>,
    /// Deleted positions of the batch's data file, sorted.
    deleted: Arc<Vec<i64>>,
    namespace: String,
    max_write_bytes: usize,
    /// Rows whose sample key is at or under this are kept for verification.
    threshold: Option<u64>,
    /// Position of the batch's first row in its data file.
    first: i64,
    batch: arrow_array::RecordBatch,
}

/// What one batch did.
struct BatchOutcome {
    rows: u64,
    writes: u64,
    sampled: Vec<(u64, Map<String, Value>)>,
    decode: Duration,
    write: Duration,
}

impl BatchJob {
    /// Decode the batch, drop position-deleted rows, and write the rest in
    /// as many engine writes as the size cap needs.
    async fn run(self) -> Result<BatchOutcome> {
        let decode_started = Instant::now();
        // JSON is several times the Arrow size: a float32 is four bytes in
        // the file and about twenty as text.
        let estimate = self.batch.get_array_memory_size() * 5;
        let decoded = decode_batch(&self.schema, &self.batch)?;
        let mut rows = Vec::with_capacity(decoded.len());
        let mut sampled = Vec::new();
        for (offset, row) in decoded.into_iter().enumerate() {
            if self
                .deleted
                .binary_search(&(self.first + offset as i64))
                .is_ok()
            {
                continue;
            }
            if let Some(threshold) = self.threshold {
                let key = row.row.get("id").map(id_text).map(|id| sample_key(&id));
                if let Some(key) = key.filter(|key| *key <= threshold) {
                    sampled.push((key, row.row.clone()));
                }
            }
            rows.push(Value::Object(row.row));
        }
        let decode = decode_started.elapsed();
        let count = rows.len();
        let chunks = estimate.div_ceil(self.max_write_bytes.max(1)).max(1);
        let per_chunk = count.div_ceil(chunks).max(1);
        let write_started = Instant::now();
        let mut writes = 0u64;
        while !rows.is_empty() {
            let rest = rows.split_off(per_chunk.min(rows.len()));
            write_rows(self.engine.as_ref(), &self.namespace, &self.template, rows).await?;
            writes += 1;
            rows = rest;
        }
        Ok(BatchOutcome {
            rows: count as u64,
            writes,
            sampled,
            decode,
            write: write_started.elapsed(),
        })
    }
}

struct LoadTimers {
    download: Duration,
    decode: Duration,
    write: Duration,
}

/// One engine write, retried while the failure is transient. Schema
/// declarations and upserts are idempotent, so a write whose outcome is
/// unknown is safe to send again; a refusal (4xx) is returned at once.
async fn write_with_retry(
    engine: &dyn TurbopufferClient,
    namespace: &str,
    body: Value,
) -> Result<()> {
    let mut delay = Duration::from_millis(500);
    for attempt in 0.. {
        match engine::write(engine, namespace, body.clone()).await {
            Ok(_) => return Ok(()),
            Err(failure) if failure.retryable && attempt < 3 => {
                tracing::warn!(error = %failure.error, attempt, "archive restore: retrying engine write");
                tokio::time::sleep(delay).await;
                delay *= 2;
            }
            Err(failure) => return Err(failure.error),
        }
    }
    unreachable!("the retry loop returns")
}

async fn write_rows(
    engine: &dyn TurbopufferClient,
    namespace: &str,
    template: &Map<String, Value>,
    rows: Vec<Value>,
) -> Result<()> {
    let mut body = template.clone();
    body.insert("upsert_rows".into(), Value::Array(rows));
    write_with_retry(engine, namespace, Value::Object(body)).await
}

/// Fetch `ids` back from the engine with every attribute and vector.
async fn fetch_rows(
    engine: &dyn TurbopufferClient,
    namespace: &str,
    ids: Vec<Value>,
) -> Result<Vec<Map<String, Value>>> {
    let limit = ids.len();
    let response = engine::query(
        engine,
        namespace,
        json!({
            "filters": ["id", "In", ids],
            "rank_by": ["id", "asc"],
            "top_k": limit,
            "include_attributes": true,
        }),
    )
    .await?;
    Ok(response["rows"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .filter_map(|row| row.as_object().cloned())
                .collect()
        })
        .unwrap_or_default())
}

/// Restore `options.namespace` from the archive into `engine`.
///
/// The target must not already hold rows for the namespace. On a failed
/// verification the manifest's `engines` block is left alone and the error
/// says what failed; the rows loaded so far stay in the engine.
pub async fn restore(
    store: &ArchiveStore,
    engine: Arc<dyn TurbopufferClient>,
    options: &RestoreOptions,
    run: &mut Run,
) -> Result<RestoreReport> {
    let namespace = options.namespace.as_str();
    check_namespace(namespace)?;
    let embed_before = options.embed_requests.as_ref().map(|read| read());

    // 1. Manifest and snapshot.
    let started = Instant::now();
    let manifest = repair_manifest(store, namespace).await?.ok_or_else(|| {
        ArchiveError::NotFound(format!("namespace {namespace:?} has no archive manifest"))
    })?;
    if manifest.deleted_at.is_some() {
        return Err(ArchiveError::Conflict(format!(
            "namespace {namespace:?} is marked deleted in the archive"
        )));
    }
    let (snapshot_id, metadata_version, compacted_seq, snapshot_rows) =
        manifest.table.as_ref().map_or((0, 0, 0, 0), |block| {
            (
                block.snapshot_id,
                block.metadata_version,
                block.compacted_seq,
                block.row_count,
            )
        });
    let has_tail = manifest
        .wal
        .tail
        .as_ref()
        .is_some_and(|tail| tail.sequence > compacted_seq);
    let table = TableRef::new(store, namespace, &manifest.incarnation);
    let files = if metadata_version != 0 {
        let state = iceberg::load_version(store, &table, metadata_version).await?;
        iceberg::live_files(store, &table, &state).await?
    } else if has_tail {
        Vec::new()
    } else {
        return Err(ArchiveError::NotFound(format!(
            "namespace {namespace:?} has neither a snapshot nor committed WAL"
        )));
    };
    let mut deletes: HashMap<String, Vec<i64>> = HashMap::new();
    for file in files
        .iter()
        .filter(|file| file.content == FileContent::PositionDeletes)
    {
        let bytes = Bytes::from(store.require(&table.key_of(&file.path)?).await?);
        read_position_deletes(&bytes, &mut deletes)?;
    }
    let data_files: Vec<_> = files
        .into_iter()
        .filter(|file| file.content == FileContent::Data)
        .collect();
    let file_bytes: u64 = data_files.iter().map(|file| file.file_size as u64).sum();
    run.phase(
        "manifest",
        started,
        json!({
            "snapshotId": snapshot_id,
            "metadataVersion": metadata_version,
            "dataFiles": data_files.len(),
            "fileBytes": file_bytes,
            "rows": snapshot_rows,
        }),
    )
    .await?;

    // 2. The target must be empty; create the namespace from the manifest.
    let started = Instant::now();
    if engine::schema(engine.as_ref(), namespace).await?.is_some() {
        let existing = engine::count(engine.as_ref(), namespace).await?;
        if existing > 0 {
            return Err(ArchiveError::Conflict(format!(
                "namespace {namespace:?} already holds {existing} rows in store {:?}; restore loads into an empty engine",
                options.store
            )));
        }
    }
    let schema = Arc::new(manifest.schema.clone());
    let mut template = Map::new();
    template.insert("schema".into(), schema.to_wire());
    if let Some(metric) = schema.distance_metric() {
        template.insert("distance_metric".into(), json!(metric));
    }
    let profiles = manifest
        .active_embedding_profiles
        .as_ref()
        .and_then(|id| manifest.embedding_profiles.get(id))
        .cloned();
    let mut create = template.clone();
    if let Some(profiles) = &profiles {
        // Engines that hold profiles themselves take them in a write; the
        // caller restores the gateway's own copy for the others.
        if engine.requires_native_wire(namespace)
            && engine::embedding_profiles(engine.as_ref(), namespace)
                .await?
                .is_none()
        {
            create.insert(EMBEDDING_PROFILES_KEY.into(), profiles.clone());
        }
    }
    // Declares every column up front, so an all-null column still exists.
    write_with_retry(engine.as_ref(), namespace, Value::Object(create)).await?;
    let template = Arc::new(template);
    run.phase(
        "create",
        started,
        json!({"columns": schema.arrow_field_ids.len()}),
    )
    .await?;

    // 3. Load.
    let started = Instant::now();
    let total = snapshot_rows.max(1);
    // Sample ids whose key falls under a threshold sized for 1.5x the sample;
    // the smallest `sample_size` keys are kept at the end.
    let threshold = if options.sample_size == 0 || has_tail {
        None
    } else if (options.sample_size as u64).saturating_mul(3) / 2 >= total {
        Some(u64::MAX)
    } else {
        Some(((u64::MAX as u128 * (options.sample_size as u128 * 3 / 2)) / total as u128) as u64)
    };
    let mut timers = LoadTimers {
        download: Duration::ZERO,
        decode: Duration::ZERO,
        write: Duration::ZERO,
    };
    let mut loaded_rows = 0u64;
    let mut writes = 0u64;
    let mut sample: Vec<(u64, Map<String, Value>)> = Vec::new();
    for file in &data_files {
        let download_started = Instant::now();
        let bytes = Bytes::from(store.require(&table.key_of(&file.path)?).await?);
        timers.download += download_started.elapsed();
        let deleted = Arc::new(deletes.remove(&file.path).unwrap_or_default());
        for group in row_groups(&bytes)? {
            let mut position = group.first_row;
            let batches = read_row_group(&bytes, group.index, options.max_rows_per_write)?;
            let jobs = futures::stream::iter(batches.map(|batch| {
                let batch = batch?;
                let first = position;
                position += batch.num_rows() as i64;
                Ok(BatchJob {
                    engine: engine.clone(),
                    schema: schema.clone(),
                    template: template.clone(),
                    deleted: deleted.clone(),
                    namespace: namespace.to_string(),
                    max_write_bytes: options.max_write_bytes,
                    threshold,
                    first,
                    batch,
                })
            }));
            let mut results = jobs
                .map_ok(BatchJob::run)
                .try_buffer_unordered(options.parallelism.max(1));
            while let Some(outcome) = results.try_next().await? {
                loaded_rows += outcome.rows;
                writes += outcome.writes;
                sample.extend(outcome.sampled);
                timers.decode += outcome.decode;
                timers.write += outcome.write;
            }
        }
        run.record.rows = loaded_rows;
        run.save().await?;
    }
    let load_seconds = started.elapsed().as_secs_f64();
    run.phase(
        "load",
        started,
        json!({
            "rows": loaded_rows,
            "writes": writes,
            "dataFiles": data_files.len(),
            "fileBytes": file_bytes,
            "parallelism": options.parallelism,
            "rowsPerSecond": if load_seconds > 0.0 { loaded_rows as f64 / load_seconds } else { 0.0 },
            "downloadSeconds": timers.download.as_secs_f64(),
            // Summed across parallel tasks: these can exceed the phase's wall clock.
            "decodeTaskSeconds": timers.decode.as_secs_f64(),
            "engineWriteTaskSeconds": timers.write.as_secs_f64(),
        }),
    )
    .await?;

    // 4. Verify: row count, then the sample.
    let started = Instant::now();
    let engine_rows = if has_tail || options.sample_size == 0 {
        loaded_rows
    } else {
        engine::count(engine.as_ref(), namespace).await?
    };
    run.phase(
        "verify-count",
        started,
        json!({"manifestRows": snapshot_rows, "engineRows": engine_rows, "loadedRows": loaded_rows}),
    )
    .await?;

    let started = Instant::now();
    sample.sort_by_key(|(key, _)| *key);
    sample.truncate(options.sample_size);
    let mut mismatches = 0usize;
    let mut inexact_floats = 0usize;
    let mut examples = Vec::new();
    for chunk in sample.chunks(100) {
        let ids: Vec<Value> = chunk
            .iter()
            .filter_map(|(_, row)| row.get("id").cloned())
            .collect();
        let fetched: HashMap<String, Map<String, Value>> =
            fetch_rows(engine.as_ref(), namespace, ids)
                .await?
                .into_iter()
                .filter_map(|row| Some((id_text(row.get("id")?), row)))
                .collect();
        for (_, archived) in chunk {
            let id = archived.get("id").map(id_text).unwrap_or_default();
            let difference = match fetched.get(&id) {
                Some(row) => {
                    let comparison = compare_rows(&schema, archived, row);
                    inexact_floats += comparison.inexact_floats;
                    comparison.difference
                }
                None => Some("row is missing in the engine".to_string()),
            };
            if let Some(difference) = difference {
                mismatches += 1;
                if examples.len() < 5 {
                    examples.push(format!("{id}: {difference}"));
                }
            }
        }
    }
    let embed_requests = match (&options.embed_requests, embed_before) {
        (Some(read), Some(before)) => Some(read().saturating_sub(before)),
        _ => None,
    };
    let verification = Verification {
        passed: engine_rows == snapshot_rows
            && loaded_rows == snapshot_rows
            && mismatches == 0
            && embed_requests.unwrap_or(0) == 0,
        manifest_rows: snapshot_rows,
        engine_rows,
        sample_rows: sample.len(),
        sample_mismatches: mismatches,
        sample_inexact_floats: inexact_floats,
        mismatch_examples: examples,
        embed_requests,
    };
    run.phase(
        "verify-sample",
        started,
        serde_json::to_value(&verification).expect("verification serializes"),
    )
    .await?;
    let report = RestoreReport {
        namespace: namespace.to_string(),
        store: options.store.clone(),
        snapshot_id,
        metadata_version,
        rows: loaded_rows,
        data_files: data_files.len(),
        file_bytes,
        wal_bytes: 0,
        writes,
        verification: verification.clone(),
        embedding_profiles: profiles,
    };
    if !verification.passed {
        return Err(ArchiveError::Conflict(format!(
            "restore verification failed: manifest rows {}, loaded {}, engine rows {}, sample mismatches {} of {}{}{}",
            verification.manifest_rows,
            loaded_rows,
            verification.engine_rows,
            verification.sample_mismatches,
            verification.sample_rows,
            match verification.embed_requests {
                Some(moved) if moved > 0 => format!(", embedding requests during restore {moved}"),
                _ => String::new(),
            },
            match verification.mismatch_examples.first() {
                Some(example) => format!(" (first: {example})"),
                None => String::new(),
            },
        )));
    }

    let mut report = report;
    let mut applied_seq = compacted_seq;
    if has_tail {
        let started = Instant::now();
        let segments = crate::wal::segments_after(store, &manifest, compacted_seq).await?;
        for segment in segments {
            let (body, size) = crate::wal::read_segment(store, &manifest, &segment).await?;
            report.wal_bytes += size;
            write_with_retry(engine.as_ref(), namespace, body).await?;
            applied_seq = segment.sequence;
            report.writes += 1;
        }
        report.rows = engine::count(engine.as_ref(), namespace).await?;
        run.record.rows = report.rows;
        run.phase(
            "wal-replay",
            started,
            json!({"appliedSeq": applied_seq, "rows": report.rows, "walBytes": report.wal_bytes}),
        )
        .await?;
    }

    // 5. Record the engine. `appliedSeq` is a lower bound.
    let started = Instant::now();
    let entry = EngineEntry {
        store: options.store.clone(),
        kind: options.store_kind.clone(),
        engine_version: options.engine_version.clone(),
        applied_seq,
        loaded_at: now_rfc3339(),
        loaded_from_snapshot: snapshot_id,
        extra: Map::new(),
    };
    let incarnation = manifest.incarnation;
    manifest::update(store, namespace, |manifest| {
        if manifest.incarnation != incarnation || manifest.deleted_at.is_some() {
            return Err(ArchiveError::Conflict(format!(
                "namespace {namespace:?} changed incarnation during restore"
            )));
        }
        manifest.upsert_engine(entry.clone());
        Ok(())
    })
    .await?;
    run.phase("engines", started, json!({})).await?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> NamespaceSchema {
        NamespaceSchema::from_wire(
            &json!({
                "title": "string", "n": "int", "f": "float", "at": "datetime",
                "ref": "uuid", "tags": "[]string", "meta": "json", "vector": "[2]f32",
            }),
            Some("cosine_distance"),
        )
        .unwrap()
    }

    fn row(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    #[test]
    fn identical_rows_have_no_difference() {
        let archived = row(json!({
            "id": "a", "title": "t", "n": 3, "f": 0.5, "at": "2026-11-18T10:00:00Z",
            "ref": "3f2504e0-4f89-11d3-9a0c-0305e82c3301", "tags": ["x", "y"],
            "meta": {"a": 1, "b": 2}, "vector": [0.10000000149011612, 0.5],
        }));
        // The engine may spell the same values differently.
        let engine = row(json!({
            "id": "a", "title": "t", "n": 3.0, "f": 0.5, "at": "2026-11-18T10:00:00.000Z",
            "ref": "3F2504E0-4F89-11D3-9A0C-0305E82C3301", "tags": ["x", "y"],
            "meta": {"b": 2, "a": 1}, "vector": [0.1, 0.5], "$dist": 0.2, "extra": null,
        }));
        assert_eq!(
            compare_rows(&schema(), &archived, &engine),
            RowComparison::default()
        );
    }

    #[test]
    fn differences_are_named() {
        let schema = schema();
        let archived = row(json!({"id": "a", "title": "t", "vector": [0.1, 0.5], "tags": ["x"]}));
        for (engine, needle) in [
            (
                json!({"id": "a", "title": "u", "vector": [0.1, 0.5], "tags": ["x"]}),
                "\"title\" differs",
            ),
            (
                json!({"id": "a", "title": "t", "vector": [0.1, 0.5000001], "tags": ["x"]}),
                "\"vector\" differs",
            ),
            (
                json!({"id": "a", "title": "t", "vector": [0.1], "tags": ["x"]}),
                "\"vector\" differs",
            ),
            (
                json!({"id": "a", "title": "t", "tags": ["x"]}),
                "\"vector\" is missing",
            ),
            (
                json!({"id": "a", "title": "t", "vector": [0.1, 0.5], "tags": ["x", "y"]}),
                "\"tags\" differs",
            ),
            (
                json!({"id": "a", "title": "t", "vector": [0.1, 0.5], "tags": ["x"], "n": 1}),
                "\"n\" is set in the engine only",
            ),
            (
                json!({"id": "a", "title": "t", "vector": [0.1, 0.5], "tags": ["x"], "zzz": 1}),
                "not in the archived schema",
            ),
            (
                json!({"id": "b", "title": "t", "vector": [0.1, 0.5], "tags": ["x"]}),
                "\"id\" differs",
            ),
        ] {
            let difference = compare_rows(&schema, &archived, &row(engine.clone()))
                .difference
                .unwrap();
            assert!(difference.contains(needle), "{engine}: {difference}");
        }
    }

    #[test]
    fn floats_match_within_two_ulps_and_the_drift_is_counted() {
        let schema = schema();
        let exact = 220.333_333_333_333_34_f64;
        let one_off = f64::from_bits(exact.to_bits() + 1);
        let three_off = f64::from_bits(exact.to_bits() + 3);
        let archived = row(json!({"id": "a", "f": exact}));
        let same = compare_rows(&schema, &archived, &row(json!({"id": "a", "f": exact})));
        assert_eq!(same, RowComparison::default());
        let near = compare_rows(&schema, &archived, &row(json!({"id": "a", "f": one_off})));
        assert_eq!((near.difference, near.inexact_floats), (None, 1));
        let far = compare_rows(&schema, &archived, &row(json!({"id": "a", "f": three_off})));
        assert_eq!(far.difference.as_deref(), Some("\"f\" differs"));
        // Integers and vectors get no such allowance.
        let archived = row(json!({"id": "a", "n": 3, "vector": [0.5, 0.25]}));
        assert!(compare_rows(
            &schema,
            &archived,
            &row(json!({"id": "a", "n": 4, "vector": [0.5, 0.25]}))
        )
        .difference
        .is_some());
        let nudged = f32::from_bits(0.25f32.to_bits() + 1) as f64;
        assert!(compare_rows(
            &schema,
            &archived,
            &row(json!({"id": "a", "n": 3, "vector": [0.5, nudged]}))
        )
        .difference
        .is_some());
        assert_eq!(-0.0f64, 0.0);
    }

    #[test]
    fn sample_keys_are_stable() {
        assert_eq!(sample_key("doc-1"), sample_key("doc-1"));
        assert_ne!(sample_key("doc-1"), sample_key("doc-2"));
    }
}
