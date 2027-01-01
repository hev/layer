//! Serve a vector ANN query straight from the archive, before any engine
//! holds the namespace.
//!
//! The compacted snapshot is clustered by IVF centroid and described by a
//! `centroids.bin` sidecar ([`crate::centroids`]). A cold query
//!
//! 1. loads the sidecar (the caller caches it),
//! 2. ranks the centroids against the query and keeps the `nprobe` nearest,
//! 3. Range-GETs only the column chunks it needs (`id`, the vector, and any
//!    filter or returned attributes) of those clusters' row groups, in
//!    parallel,
//! 4. scores every candidate exactly and applies the filter, and
//! 5. overlays the uncompacted WAL tail: upserts are scored exactly,
//!    patches edit the clustered row, deletes remove it.
//!
//! Anything this cannot answer exactly as the engine would (an unsupported
//! filter or query shape, a long tail) returns `None`, and the caller hydrates
//! the engine as before.
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Float32Type;
use arrow_array::RecordBatch;
use bytes::{Buf, Bytes};
use futures::stream::{FuturesUnordered, StreamExt};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::ProjectionMask;
use parquet::errors::ParquetError;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::statistics::Statistics;
use serde_json::{json, Map, Value};

use crate::centroids::{DistBounds, Metric, Sidecar};
use crate::compact::{spill_segment, vector_of, Mutation, Winner};
use crate::manifest::Manifest;
use crate::rows::{decode_batch, DecodedRow};
use crate::schema::{AttributeType, NamespaceSchema, Scalar, ID_COLUMN};
use crate::store::{ArchiveError, ArchiveStore, Result};
use crate::wal;

/// The longest uncompacted tail a cold read will overlay in memory.
const MAX_TAIL_SEGMENTS: i64 = 64;
const MAX_TAIL_BYTES: u64 = 64 * 1024 * 1024;
const MAX_TOP_K: usize = 10_000;

#[derive(Clone, Debug)]
pub struct ColdOptions {
    /// Centroids to visit (`LAYER_ARCHIVE_COLD_NPROBE`).
    pub nprobe: usize,
    /// Concurrent Range GETs.
    pub parallelism: usize,
    /// Column chunks closer than this are fetched as one range.
    pub coalesce_gap: u64,
    /// Whether to use `RangeCache::global()` for data-file reads.
    /// Default `true` preserves production behavior. Set `false` in
    /// benchmarks to measure genuine backing-store I/O.
    pub use_range_cache: bool,
}

impl Default for ColdOptions {
    fn default() -> Self {
        Self {
            nprobe: 32,
            parallelism: 32,
            coalesce_gap: 256 * 1024,
            use_range_cache: true,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColdStats {
    pub clusters: usize,
    pub row_groups: usize,
    pub row_groups_pruned: usize,
    pub range_gets: usize,
    pub bytes_read: u64,
    pub rows_scanned: u64,
    pub tail_segments: usize,
}

#[derive(Debug)]
pub struct ColdAnn {
    /// Wire rows: `id`, `$dist` and the requested attributes.
    pub rows: Vec<Value>,
    pub stats: ColdStats,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Eq,
    NotEq,
    In,
    NotIn,
    Lt,
    Lte,
    Gt,
    Gte,
}

#[derive(Clone, Debug)]
enum Filter {
    And(Vec<Filter>),
    Or(Vec<Filter>),
    Not(Box<Filter>),
    Compare {
        attribute: String,
        op: Op,
        value: Value,
    },
}

fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            if let (Some(x), Some(y)) = (x.as_i64(), y.as_i64()) {
                Some(x.cmp(&y))
            } else if let (Some(x), Some(y)) = (x.as_u64(), y.as_u64()) {
                Some(x.cmp(&y))
            } else {
                x.as_f64()?.partial_cmp(&y.as_f64()?)
            }
        }
        (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
        (Value::Bool(x), Value::Bool(y)) => Some(x.cmp(y)),
        (Value::Null, Value::Null) => Some(Ordering::Equal),
        _ => None,
    }
}

fn matches_value(op: Op, actual: &Value, value: &Value) -> bool {
    let eq = |candidate: &Value| compare(actual, candidate) == Some(Ordering::Equal);
    let ordered =
        |want: fn(Ordering) -> bool| !actual.is_null() && compare(actual, value).is_some_and(want);
    match op {
        Op::Eq => eq(value),
        Op::NotEq => !eq(value),
        Op::In => value.as_array().is_some_and(|set| set.iter().any(eq)),
        Op::NotIn => !value.as_array().is_some_and(|set| set.iter().any(eq)),
        Op::Lt => ordered(Ordering::is_lt),
        Op::Lte => ordered(Ordering::is_le),
        Op::Gt => ordered(Ordering::is_gt),
        Op::Gte => ordered(Ordering::is_ge),
    }
}

impl Filter {
    fn attributes(&self, into: &mut Vec<String>) {
        match self {
            Self::And(items) | Self::Or(items) => items.iter().for_each(|f| f.attributes(into)),
            Self::Not(item) => item.attributes(into),
            Self::Compare { attribute, .. } => {
                if attribute != ID_COLUMN && !into.contains(attribute) {
                    into.push(attribute.clone());
                }
            }
        }
    }

    /// A missing attribute is null: `Eq null` and the negations match it,
    /// ordered comparisons do not.
    fn matches(&self, row: &Map<String, Value>) -> bool {
        match self {
            Self::And(items) => items.iter().all(|f| f.matches(row)),
            Self::Or(items) => items.iter().any(|f| f.matches(row)),
            Self::Not(item) => !item.matches(row),
            Self::Compare {
                attribute,
                op,
                value,
            } => matches_value(*op, row.get(attribute).unwrap_or(&Value::Null), value),
        }
    }

    /// `None` for anything this evaluator cannot answer exactly.
    fn parse(value: &Value, schema: &NamespaceSchema) -> Option<Self> {
        let items = value.as_array()?;
        let name = items.first()?.as_str()?;
        match (name, items.len()) {
            ("And" | "Or", 2) => {
                let parts = items[1]
                    .as_array()?
                    .iter()
                    .map(|part| Self::parse(part, schema))
                    .collect::<Option<Vec<_>>>()?;
                Some(if name == "And" {
                    Self::And(parts)
                } else {
                    Self::Or(parts)
                })
            }
            ("Not", 2) => Some(Self::Not(Box::new(Self::parse(&items[1], schema)?))),
            (attribute, 3) => {
                let op = match items[1].as_str()? {
                    "Eq" => Op::Eq,
                    "NotEq" => Op::NotEq,
                    "In" => Op::In,
                    "NotIn" => Op::NotIn,
                    "Lt" => Op::Lt,
                    "Lte" => Op::Lte,
                    "Gt" => Op::Gt,
                    "Gte" => Op::Gte,
                    _ => return None,
                };
                let accepts: fn(&Value) -> bool = if attribute == ID_COLUMN {
                    match schema.id_type {
                        crate::schema::IdType::U64 => |v| v.is_u64(),
                        _ => |v| v.is_string(),
                    }
                } else {
                    match schema.attributes.get(attribute)?.ty().ok()? {
                        AttributeType::Scalar(Scalar::String | Scalar::Uuid) => |v| v.is_string(),
                        AttributeType::Scalar(Scalar::Int | Scalar::Uint | Scalar::Float) => {
                            |v| v.is_number()
                        }
                        AttributeType::Scalar(Scalar::Bool) => |v| v.is_boolean(),
                        // Arrays, JSON and datetimes keep the engine's rules.
                        _ => return None,
                    }
                };
                let nullable = matches!(op, Op::Eq | Op::NotEq);
                let fits = |v: &Value| accepts(v) || (nullable && v.is_null());
                let ok = match op {
                    Op::In | Op::NotIn => items[2]
                        .as_array()
                        .is_some_and(|set| set.iter().all(accepts)),
                    _ => fits(&items[2]),
                };
                ok.then(|| Self::Compare {
                    attribute: attribute.to_string(),
                    op,
                    value: items[2].clone(),
                })
            }
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ColdQuery {
    pub column: String,
    pub vector: Vec<f32>,
    pub top_k: usize,
    filter: Option<Filter>,
    /// Attributes to return, in schema order.
    include: Vec<String>,
}

impl ColdQuery {
    /// Recognize `rank_by: [vector, "ANN", [...]]` with a supported filter.
    /// Anything else, including unknown request fields, is `None` so the
    /// engine answers it.
    pub fn parse(body: &Value, schema: &NamespaceSchema) -> Option<Self> {
        let object = body.as_object()?;
        if object.keys().any(|key| {
            !matches!(
                key.as_str(),
                "rank_by"
                    | "top_k"
                    | "limit"
                    | "filters"
                    | "include_attributes"
                    | "consistency"
                    | "disable_cache"
            )
        }) {
            return None;
        }
        let rank = object.get("rank_by")?.as_array()?;
        if rank.len() != 3 || rank[1].as_str() != Some("ANN") {
            return None;
        }
        let column = rank[0].as_str()?;
        let spec = schema.vectors.get(column)?;
        let vector = rank[2]
            .as_array()?
            .iter()
            .map(|v| v.as_f64().map(|f| f as f32))
            .collect::<Option<Vec<f32>>>()?;
        if vector.len() != spec.dimensions as usize {
            return None;
        }
        let top_k = match (object.get("top_k"), object.get("limit")) {
            (Some(k), None) | (None, Some(k)) => k.as_u64()? as usize,
            (None, None) => 10,
            _ => return None,
        };
        if top_k == 0 || top_k > MAX_TOP_K {
            return None;
        }
        let filter = match object.get("filters") {
            None | Some(Value::Null) => None,
            Some(filter) => Some(Filter::parse(filter, schema)?),
        };
        let include = match object.get("include_attributes") {
            None | Some(Value::Null) | Some(Value::Bool(false)) => Vec::new(),
            Some(Value::Bool(true)) => schema
                .attributes
                .keys()
                .chain(schema.vectors.keys())
                .cloned()
                .collect(),
            Some(Value::Array(names)) => {
                let mut include = Vec::new();
                for name in names {
                    let name = name.as_str()?;
                    if name == ID_COLUMN {
                        continue;
                    }
                    if !schema.attributes.contains_key(name) && !schema.vectors.contains_key(name) {
                        return None;
                    }
                    if !include.iter().any(|n| n == name) {
                        include.push(name.to_string());
                    }
                }
                include
            }
            Some(_) => return None,
        };
        Some(Self {
            column: column.to_string(),
            vector,
            top_k,
            filter,
            include,
        })
    }
}

/// A table sidecar for a manifest, if the manifest points at one for the
/// current snapshot. One GET; callers cache the result.
pub async fn load_sidecar(
    store: &ArchiveStore,
    manifest: &Manifest,
) -> Result<Option<Arc<Sidecar>>> {
    let Some(table) = &manifest.table else {
        return Ok(None);
    };
    let Some(reference) = table.extra.get("centroids") else {
        return Ok(None);
    };
    if reference["snapshotId"].as_i64() != Some(table.snapshot_id) {
        return Ok(None);
    }
    let Some(key) = reference["key"].as_str() else {
        return Ok(None);
    };
    let Some(bytes) = store.get(key).await? else {
        return Ok(None);
    };
    let sidecar = Sidecar::decode(&bytes)?;
    if sidecar.snapshot_id != table.snapshot_id {
        return Ok(None);
    }
    Ok(Some(Arc::new(sidecar)))
}

/// The key a manifest's current sidecar lives at, when it has one.
pub fn sidecar_key(manifest: &Manifest) -> Option<String> {
    let table = manifest.table.as_ref()?;
    let reference = table.extra.get("centroids")?;
    (reference["snapshotId"].as_i64() == Some(table.snapshot_id))
        .then(|| reference["key"].as_str().map(str::to_string))
        .flatten()
}

const PLACEHOLDER: &str = "\u{0}patch-only";

/// The uncompacted tail folded per id: what a read must change in the
/// clustered snapshot.
#[derive(Default)]
pub(crate) struct Overlay {
    pub(crate) replaced: HashMap<String, DecodedRow>,
    pub(crate) patched: HashMap<String, Map<String, Value>>,
    pub(crate) deleted: HashSet<String>,
    // A same-write upsert can win only when the preceding patch found no row.
    insert_if_absent: HashMap<String, DecodedRow>,
}

impl Overlay {
    pub(crate) fn touches(&self, id: &str) -> bool {
        self.replaced.contains_key(id) || self.deleted.contains(id)
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.replaced.is_empty()
            && self.patched.is_empty()
            && self.deleted.is_empty()
            && self.insert_if_absent.is_empty()
    }
}

pub(crate) async fn build_overlay(
    store: &ArchiveStore,
    manifest: &Manifest,
    watermark: i64,
) -> Result<Option<(Overlay, usize)>> {
    build_overlay_inner(store, manifest, watermark, false).await
}

async fn build_overlay_inner(
    store: &ArchiveStore,
    manifest: &Manifest,
    watermark: i64,
    allow_conditional_inserts: bool,
) -> Result<Option<(Overlay, usize)>> {
    let Some(tail) = &manifest.wal.tail else {
        return Ok(Some((Overlay::default(), 0)));
    };
    if tail.sequence <= watermark {
        return Ok(Some((Overlay::default(), 0)));
    }
    if tail.sequence - watermark > MAX_TAIL_SEGMENTS {
        return Ok(None);
    }
    let segments = wal::segments_after(store, manifest, watermark).await?;
    let mut winners: HashMap<String, Winner> = HashMap::new();
    let mut absent_winners: HashMap<String, Winner> = HashMap::new();
    let mut bytes = 0_u64;
    let mut ambiguous = false;
    for segment in &segments {
        let (payload, size) = wal::read_payload(store, manifest, segment).await?;
        bytes += size;
        if bytes > MAX_TAIL_BYTES {
            return Ok(None);
        }
        spill_segment(
            &mut |id, mutation| {
                let winner = winners.entry(id.clone()).or_insert_with(|| {
                    let mut winner = Winner::default();
                    if matches!(mutation, Mutation::Patch(_)) {
                        // The patch applies to a row compaction already holds.
                        winner.apply(Mutation::Base(DecodedRow {
                            row: Map::from_iter([
                                ("id".to_string(), Value::Null),
                                (PLACEHOLDER.to_string(), Value::Bool(true)),
                            ]),
                            seq: 0,
                            ts_micros: 0,
                            embed: None,
                        }));
                    }
                    winner
                });
                if allow_conditional_inserts {
                    let started_with_patch = winner
                        .row
                        .as_ref()
                        .is_some_and(|row| row.row.contains_key(PLACEHOLDER));
                    let absent = if started_with_patch {
                        Some(absent_winners.entry(id).or_default())
                    } else {
                        absent_winners.get_mut(&id)
                    };
                    if let Some(absent) = absent {
                        absent.apply(mutation.clone());
                    }
                } else if let Mutation::Upsert(row) = &mutation {
                    // Whether a same-write patch beats this upsert depends on
                    // whether the row exists below the tail. Not knowable here.
                    let placeholder = winner
                        .row
                        .as_ref()
                        .is_some_and(|row| row.row.contains_key(PLACEHOLDER));
                    if placeholder && winner.patched_seq == Some(row.seq) {
                        ambiguous = true;
                    }
                }
                winner.apply(mutation);
                Ok(())
            },
            &payload,
            segment.sequence,
            0,
        )?;
    }
    if ambiguous {
        return Ok(None);
    }
    let mut overlay = Overlay::default();
    for (id, winner) in winners {
        match winner.row {
            None => {
                overlay.deleted.insert(id);
            }
            Some(mut row) if row.row.contains_key(PLACEHOLDER) => {
                row.row.remove(PLACEHOLDER);
                row.row.remove(ID_COLUMN);
                if let Some(row) = absent_winners.remove(&id).and_then(|winner| winner.row) {
                    overlay.insert_if_absent.insert(id.clone(), row);
                }
                overlay.patched.insert(id, row.row);
            }
            Some(row) => {
                overlay.replaced.insert(id, row);
            }
        }
    }
    Ok(Some((overlay, segments.len())))
}

/// A column-chunk-sparse view of a Parquet file: only fetched ranges exist.
#[derive(Clone)]
struct Sparse {
    len: u64,
    segments: Arc<Vec<(u64, Bytes)>>,
}

impl Length for Sparse {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for Sparse {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let (offset, bytes) = self
            .segments
            .iter()
            .find(|(at, bytes)| *at <= start && start < *at + bytes.len() as u64)
            .ok_or_else(|| ParquetError::General(format!("byte {start} was not fetched")))?;
        Ok(bytes.slice((start - offset) as usize..).reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let end = start + length as u64;
        let (offset, bytes) = self
            .segments
            .iter()
            .find(|(at, bytes)| *at <= start && end <= *at + bytes.len() as u64)
            .ok_or_else(|| {
                ParquetError::General(format!("bytes {start}..{end} were not fetched"))
            })?;
        Ok(bytes.slice((start - offset) as usize..(end - offset) as usize))
    }
}

#[derive(Clone)]
struct Candidate {
    dist: f32,
    id: String,
    row: Map<String, Value>,
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Candidate {}
impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.dist
            .total_cmp(&other.dist)
            .then_with(|| self.id.cmp(&other.id))
    }
}

/// The k nearest, as a max-heap that evicts the farthest.
struct TopK {
    k: usize,
    heap: BinaryHeap<Candidate>,
}

impl TopK {
    fn new(k: usize) -> Self {
        Self {
            k,
            heap: BinaryHeap::new(),
        }
    }

    /// Whether a candidate at `dist` could enter.
    fn admits(&self, dist: f32, id: &str) -> bool {
        self.heap.len() < self.k
            || self.heap.peek().is_some_and(|worst| {
                dist.total_cmp(&worst.dist)
                    .then_with(|| id.cmp(worst.id.as_str()))
                    .is_lt()
            })
    }

    fn push(&mut self, candidate: Candidate) {
        if self.heap.len() == self.k {
            self.heap.pop();
        }
        self.heap.push(candidate);
    }
}

/// What every group worker shares.
struct Context {
    query: ColdQuery,
    metric: Metric,
    /// Attributes decoded to evaluate the filter.
    filter_schema: NamespaceSchema,
    /// Attributes decoded for a returned row.
    include_schema: NamespaceSchema,
    /// Filter, returned and vector columns, for rows a patch edits.
    full_schema: NamespaceSchema,
    overlay: Overlay,
}

fn subschema(
    schema: &NamespaceSchema,
    attributes: &[String],
    vectors: &[String],
) -> NamespaceSchema {
    let mut sub = schema.clone();
    sub.attributes.retain(|name, _| attributes.contains(name));
    sub.vectors.retain(|name, _| vectors.contains(name));
    sub
}

fn vector_values<'a>(batch: &'a RecordBatch, column: &str) -> Result<(&'a [f32], &'a [i32])> {
    let corrupt = || {
        ArchiveError::Corrupt(format!(
            "data file vector column {column:?} is not list<float>"
        ))
    };
    let list = batch
        .column_by_name(column)
        .and_then(|c| c.as_list_opt::<i32>())
        .ok_or_else(corrupt)?;
    let values = list
        .values()
        .as_primitive_opt::<Float32Type>()
        .ok_or_else(corrupt)?;
    Ok((values.values(), list.offsets()))
}

fn row_id(batch: &RecordBatch, index: usize) -> Result<String> {
    let column = batch
        .column_by_name(ID_COLUMN)
        .ok_or_else(|| ArchiveError::Corrupt("data file has no id column".into()))?;
    if let Some(ids) = column.as_string_opt::<i32>() {
        return Ok(ids.value(index).to_string());
    }
    if let Some(ids) = column.as_primitive_opt::<arrow_array::types::Int64Type>() {
        return Ok(ids.value(index).to_string());
    }
    Err(ArchiveError::Corrupt("unsupported id column".into()))
}

fn wire_row(id: &Value, dist: f32, attributes: &Map<String, Value>, include: &[String]) -> Value {
    let mut row = Map::new();
    row.insert("id".into(), id.clone());
    row.insert("$dist".into(), json!(dist));
    for name in include {
        if let Some(value) = attributes.get(name) {
            row.insert(name.clone(), value.clone());
        }
    }
    Value::Object(row)
}

/// Score one row group's rows. Runs on a blocking thread.
/// Scans that may decode at once, across every in-flight cold query.
fn scan_permits() -> &'static tokio::sync::Semaphore {
    static PERMITS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    PERMITS.get_or_init(|| {
        let configured = std::env::var("LAYER_ARCHIVE_COLD_SCAN_THREADS")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|n| *n > 0);
        let cpus = std::thread::available_parallelism().map_or(2, |n| n.get());
        tokio::sync::Semaphore::new(configured.unwrap_or_else(|| cpus.max(2)))
    })
}

/// Rows decoded per batch. Small enough that a batch of wide vectors stays
/// in cache; a 4096-row batch of 1024-d vectors is 16 MiB.
const BATCH_ROWS: usize = 256;

fn scan_group(
    context: &Context,
    metadata: Arc<ParquetMetaData>,
    file: Sparse,
    row_group: usize,
    wanted: &[String],
) -> Result<(TopK, u64)> {
    let parquet_error = |error: ParquetError| ArchiveError::Corrupt(format!("cold read: {error}"));
    let descriptor = metadata.file_metadata().schema_descr_ptr();
    let roots: Vec<usize> = descriptor
        .root_schema()
        .get_fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| wanted.iter().any(|name| name == field.name()))
        .map(|(index, _)| index)
        .collect();
    let arrow =
        ArrowReaderMetadata::try_new(metadata, ArrowReaderOptions::new()).map_err(parquet_error)?;
    let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file, arrow)
        .with_row_groups(vec![row_group])
        .with_projection(ProjectionMask::roots(&descriptor, roots))
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(parquet_error)?;
    let query = &context.query;
    let mut top = TopK::new(query.top_k);
    let mut scanned = 0_u64;
    for batch in reader {
        let batch = batch.map_err(|error| ArchiveError::Corrupt(format!("cold read: {error}")))?;
        let (values, offsets) = vector_values(&batch, &query.column)?;
        let filtered = if query.filter.is_some() {
            Some(decode_batch(&context.filter_schema, &batch)?)
        } else {
            None
        };
        for index in 0..batch.num_rows() {
            scanned += 1;
            let id = row_id(&batch, index)?;
            if context.overlay.touches(&id) {
                continue;
            }
            if let Some(patch) = context.overlay.patched.get(&id) {
                // A patch may change the vector or a filtered attribute: take
                // the slow path for this row.
                let mut decoded = decode_batch(&context.full_schema, &batch.slice(index, 1))?
                    .pop()
                    .expect("one row was sliced");
                decoded.row.extend(patch.clone());
                consider(context, &mut top, id, decoded.row)?;
                continue;
            }
            if let (Some(filter), Some(rows)) = (&query.filter, &filtered) {
                if !filter.matches(&rows[index].row) {
                    continue;
                }
            }
            let vector = &values[offsets[index] as usize..offsets[index + 1] as usize];
            if vector.len() != query.vector.len() {
                continue;
            }
            let dist = context.metric.distance(&query.vector, vector);
            if !top.admits(dist, &id) {
                continue;
            }
            let row = decode_batch(&context.include_schema, &batch.slice(index, 1))?
                .pop()
                .expect("one row was sliced")
                .row;
            top.push(Candidate { dist, id, row });
        }
    }
    Ok((top, scanned))
}

/// Score a fully materialized row (a patched base row or a tail upsert).
fn consider(
    context: &Context,
    top: &mut TopK,
    id: String,
    mut row: Map<String, Value>,
) -> Result<()> {
    let query = &context.query;
    if query.filter.as_ref().is_some_and(|f| !f.matches(&row)) {
        return Ok(());
    }
    let Some(vector) = vector_of(&row, &query.column, query.vector.len()) else {
        return Ok(());
    };
    let dist = context.metric.distance(&query.vector, &vector);
    if top.admits(dist, &id) {
        row.retain(|name, _| name == ID_COLUMN || query.include.contains(name));
        top.push(Candidate { dist, id, row });
    }
    Ok(())
}

/// The byte ranges of `wanted` columns in one row group, coalesced.
fn column_ranges(
    metadata: &ParquetMetaData,
    row_group: usize,
    wanted: &[String],
    gap: u64,
) -> Vec<(u64, u64)> {
    let mut ranges: Vec<(u64, u64)> = metadata
        .row_group(row_group)
        .columns()
        .iter()
        .filter(|column| {
            column
                .column_path()
                .parts()
                .first()
                .is_some_and(|root| wanted.iter().any(|name| name == root))
        })
        .map(|column| {
            let (start, len) = column.byte_range();
            (start, start + len)
        })
        .collect();
    ranges.sort_unstable();
    let mut merged: Vec<(u64, u64)> = Vec::new();
    for (start, end) in ranges {
        match merged.last_mut() {
            Some(last) if start <= last.1 + gap => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }
    merged
}

/// Answer `query` from the clustered snapshot plus the WAL tail. `None`
/// means the engine must answer instead.
pub async fn query(
    store: &ArchiveStore,
    manifest: &Manifest,
    sidecar: &Arc<Sidecar>,
    query: &ColdQuery,
    options: &ColdOptions,
) -> Result<Option<ColdAnn>> {
    let Some(table) = &manifest.table else {
        return Ok(None);
    };
    let schema = &manifest.schema;
    let Some(spec) = schema.vectors.get(&query.column) else {
        return Ok(None);
    };
    let Some(metric) = Metric::parse(&spec.metric) else {
        return Ok(None);
    };
    if sidecar.column != query.column
        || sidecar.dims != query.vector.len()
        || sidecar.snapshot_id != table.snapshot_id
        || sidecar.centroids.metric != metric
    {
        return Ok(None);
    }
    let Some((overlay, tail_segments)) =
        build_overlay(store, manifest, table.compacted_seq).await?
    else {
        return Ok(None);
    };

    let mut filter_attributes = Vec::new();
    if let Some(filter) = &query.filter {
        filter.attributes(&mut filter_attributes);
    }
    let include_vectors: Vec<String> = query
        .include
        .iter()
        .filter(|name| schema.vectors.contains_key(*name))
        .cloned()
        .collect();
    let include_attributes: Vec<String> = query
        .include
        .iter()
        .filter(|name| schema.attributes.contains_key(*name))
        .cloned()
        .collect();
    let full_attributes: Vec<String> = filter_attributes
        .iter()
        .chain(&include_attributes)
        .cloned()
        .collect();
    let mut full_vectors = include_vectors.clone();
    if !full_vectors.contains(&query.column) {
        full_vectors.push(query.column.clone());
    }
    let mut wanted: Vec<String> = vec![ID_COLUMN.to_string(), query.column.clone()];
    wanted.extend(full_attributes.iter().cloned());
    wanted.extend(include_vectors.iter().cloned());
    let context = Arc::new(Context {
        query: query.clone(),
        metric,
        filter_schema: subschema(schema, &filter_attributes, &[]),
        include_schema: subschema(schema, &include_attributes, &include_vectors),
        full_schema: subschema(schema, &full_attributes, &full_vectors),
        overlay,
    });

    let probed = sidecar.centroids.probe(&query.vector, options.nprobe);
    let mut stats = ColdStats {
        clusters: probed.len(),
        tail_segments,
        ..ColdStats::default()
    };

    // Plan the Range GETs: one task per coalesced range of each row group.
    struct Fetch {
        group: usize,
        file: usize,
        range: (u64, u64),
    }

    // Collect candidate groups from probed centroids, with their sidecar indices.
    let candidate_groups: Vec<(crate::centroids::GroupEntry, usize)> = probed
        .iter()
        .flat_map(|centroid| {
            let range = sidecar.groups_of_range(*centroid);
            sidecar.groups[range.clone()]
                .iter()
                .zip(range)
                .map(|(g, idx)| (*g, idx))
        })
        .collect();
    stats.row_groups = candidate_groups.len();

    // Validate all candidate group footers BEFORE pruning so corrupt footers
    // are never silently masked by pruned groups.
    for (entry, _) in &candidate_groups {
        let meta = sidecar.metadata(entry.file as usize)?;
        if entry.row_group as usize >= meta.num_row_groups() {
            return Err(ArchiveError::Corrupt(format!(
                "row group {} out of range ({} groups) in file {}",
                entry.row_group,
                meta.num_row_groups(),
                entry.file,
            )));
        }
    }

    // Distance-based pruning: skip groups whose lower bound exceeds the
    // threshold formed by the kth row's upper bound (by cumulative row count).
    //
    // Disabled when a filter is present (selectivity unknown), or when WAL
    // patches/deletes/upserts exist (they can invalidate archived bounds).
    let overlay_clean = context.overlay.is_empty();
    let can_prune = query.filter.is_none() && overlay_clean && query.top_k > 0;
    let dims = query.vector.len();
    let groups: Vec<_> = if can_prune {
        if let Some(bounds) = &sidecar.bounds {
            // Upfront structural checks: bounds/groups alignment, centroid
            // indices, duplicate (file, row_group) pairs.
            let structural_ok = bounds.len() == sidecar.groups.len()
                && candidate_groups
                    .iter()
                    .all(|(e, _)| (e.centroid as usize) < sidecar.centroids.nlist)
                && {
                    let mut seen = HashSet::new();
                    candidate_groups
                        .iter()
                        .all(|(e, _)| seen.insert((e.file, e.row_group)))
                }
                && sidecar
                    .groups
                    .windows(2)
                    .all(|w| (w[0].file, w[0].row_group) < (w[1].file, w[1].row_group));

            // Validate each candidate group's row count against Parquet footer
            // and check for null vectors. Uses already-cached in-memory metadata
            // so adds zero extra I/O.
            let rows_ok = structural_ok
                && candidate_groups.iter().all(|(entry, _)| {
                    if (entry.file as usize) >= sidecar.files.len() {
                        return false;
                    }
                    let meta = match sidecar.metadata(entry.file as usize) {
                        Ok(m) => m,
                        Err(_) => return false,
                    };
                    let rg_idx = entry.row_group as usize;
                    if rg_idx >= meta.num_row_groups() {
                        return false;
                    }
                    let rg_meta = meta.row_group(rg_idx);
                    let footer_rows = rg_meta.num_rows();
                    if footer_rows < 0 || u32::try_from(footer_rows).ok() != Some(entry.rows) {
                        return false;
                    }
                    if rg_meta.columns().is_empty() {
                        return false;
                    }
                    let expected_start = rg_meta
                        .columns()
                        .iter()
                        .map(|c| c.byte_range().0)
                        .min()
                        .unwrap_or(0);
                    let expected_end = rg_meta
                        .columns()
                        .iter()
                        .map(|c| c.byte_range().0 + c.byte_range().1)
                        .max()
                        .unwrap_or(0);
                    if entry.start != expected_start
                        || entry.len != expected_end.saturating_sub(expected_start)
                        || expected_end > sidecar.files[entry.file as usize].size
                    {
                        return false;
                    }
                    let has_null_vectors = rg_meta.columns().iter().any(|col| {
                        col.column_path()
                            .parts()
                            .first()
                            .is_some_and(|root| root == &sidecar.column)
                            && col
                                .statistics()
                                .and_then(|s| s.null_count_opt())
                                .is_some_and(|n| n > 0)
                    });
                    !has_null_vectors
                });

            let query_norm: f64 = query
                .vector
                .iter()
                .map(|v| (*v as f64) * (*v as f64))
                .sum::<f64>()
                .sqrt();
            let q_norm_sq_f32 = crate::centroids::dot(&query.vector, &query.vector);
            let intervals: Vec<(usize, DistBounds, u32)> = if rows_ok {
                candidate_groups
                    .iter()
                    .enumerate()
                    .filter_map(|(i, (entry, sidecar_idx))| {
                        let max_r = *bounds.get(*sidecar_idx)?;
                        if !max_r.is_finite() || max_r < 0.0 {
                            return None;
                        }
                        let centroid = sidecar.centroids.centroid(entry.centroid as usize);
                        if metric == Metric::Cosine {
                            let c_norm_sq = crate::centroids::dot(centroid, centroid);
                            if !q_norm_sq_f32.is_finite()
                                || !c_norm_sq.is_finite()
                                || q_norm_sq_f32 < crate::centroids::SAFE_COSINE_NORM_SQ_MIN
                                || q_norm_sq_f32 > crate::centroids::SAFE_COSINE_NORM_SQ_MAX
                                || c_norm_sq < crate::centroids::SAFE_COSINE_NORM_SQ_MIN
                                || c_norm_sq > crate::centroids::SAFE_COSINE_NORM_SQ_MAX
                            {
                                return None;
                            }
                        }
                        let centroid_norm: f64 = if metric == Metric::Dot {
                            centroid
                                .iter()
                                .map(|v| (*v as f64) * (*v as f64))
                                .sum::<f64>()
                                .sqrt()
                        } else {
                            0.0
                        };
                        if metric == Metric::Dot {
                            let product = query_norm * (centroid_norm + max_r.max(0.0) as f64);
                            if product.is_nan() || product > 1e30 {
                                return None;
                            }
                        }
                        let d_qc_f32 = metric.distance(&query.vector, centroid);
                        if !d_qc_f32.is_finite() {
                            return None;
                        }
                        let d_qc: f64 = match metric {
                            Metric::Cosine => {
                                let dot_qc: f64 = query
                                    .vector
                                    .iter()
                                    .zip(centroid)
                                    .map(|(a, b)| *a as f64 * *b as f64)
                                    .sum();
                                let norm_c: f64 = centroid
                                    .iter()
                                    .map(|v| (*v as f64).powi(2))
                                    .sum::<f64>()
                                    .sqrt();
                                if query_norm > 0.0 && norm_c > 0.0 {
                                    (1.0 - dot_qc / (query_norm * norm_c)).max(0.0)
                                } else {
                                    1.0
                                }
                            }
                            Metric::Euclidean => query
                                .vector
                                .iter()
                                .zip(centroid)
                                .map(|(a, b)| {
                                    let d = *a as f64 - *b as f64;
                                    d * d
                                })
                                .sum(),
                            Metric::Dot => -query
                                .vector
                                .iter()
                                .zip(centroid)
                                .map(|(a, b)| *a as f64 * *b as f64)
                                .sum::<f64>(),
                        };
                        if !d_qc.is_finite() {
                            return None;
                        }
                        let b = DistBounds::compute(
                            metric,
                            d_qc,
                            max_r,
                            query_norm,
                            centroid_norm,
                            dims,
                        );
                        if !b.lower.is_finite() || !b.upper.is_finite() {
                            return None;
                        }
                        Some((i, b, entry.rows))
                    })
                    .collect()
            } else {
                Vec::new()
            };
            if rows_ok && intervals.len() == candidate_groups.len() {
                // Sort by ascending upper bound and accumulate row counts to
                // find the threshold: the upper bound of the group that pushes
                // cumulative rows past top_k.
                let k = query.top_k;
                let mut by_upper: Vec<(f32, u32)> = intervals
                    .iter()
                    .map(|(_, b, rows)| (b.upper, *rows))
                    .collect();
                by_upper.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
                let mut cumulative = 0_u64;
                let mut threshold = f32::INFINITY;
                for (upper, rows) in &by_upper {
                    cumulative += *rows as u64;
                    if cumulative >= k as u64 {
                        threshold = *upper;
                        break;
                    }
                }
                let before = candidate_groups.len();
                let kept: Vec<_> = intervals
                    .iter()
                    .filter(|(_, b, _)| b.lower <= threshold)
                    .map(|(i, _, _)| candidate_groups[*i].0)
                    .collect();
                stats.row_groups_pruned = before - kept.len();
                kept
            } else {
                candidate_groups.iter().map(|(g, _)| *g).collect()
            }
        } else {
            candidate_groups.iter().map(|(g, _)| *g).collect()
        }
    } else {
        candidate_groups.iter().map(|(g, _)| *g).collect()
    };

    let mut fetches = Vec::new();
    let mut metadata = Vec::with_capacity(groups.len());
    for (group, entry) in groups.iter().enumerate() {
        let meta = sidecar.metadata(entry.file as usize)?;
        for range in column_ranges(
            &meta,
            entry.row_group as usize,
            &wanted,
            options.coalesce_gap,
        ) {
            fetches.push(Fetch {
                group,
                file: entry.file as usize,
                range,
            });
        }
        metadata.push(meta);
    }
    stats.range_gets = fetches.len();

    let use_cache = options.use_range_cache;
    let mut pending = futures::stream::iter(fetches.into_iter().map(|fetch| {
        let sidecar = Arc::clone(sidecar);
        async move {
            let key = &sidecar.files[fetch.file].key;
            let (start, end) = fetch.range;
            let do_fetch = || async {
                let bytes = store
                    .get_range(key, start..end)
                    .await?
                    .ok_or_else(|| ArchiveError::Corrupt(format!("missing data file {key}")))?;
                if bytes.len() as u64 != end - start {
                    return Err(ArchiveError::Corrupt(format!(
                        "short range read of {key}: {} of {} bytes",
                        bytes.len(),
                        end - start
                    )));
                }
                Ok(Bytes::from(bytes))
            };
            let bytes = if use_cache {
                crate::range_cache::RangeCache::global()
                    .get(&format!("{}/{key}", store.uri()), start, end, do_fetch)
                    .await?
            } else {
                do_fetch().await?
            };
            Ok::<_, ArchiveError>((fetch.group, fetch.range.0, bytes))
        }
    }))
    .buffer_unordered(options.parallelism.max(1));
    let mut segments: Vec<Vec<(u64, Bytes)>> = vec![Vec::new(); groups.len()];
    while let Some(fetched) = pending.next().await {
        let (group, start, bytes) = fetched?;
        stats.bytes_read += bytes.len() as u64;
        segments[group].push((start, bytes));
    }
    drop(pending);

    let wanted = Arc::new(wanted);
    let mut workers = FuturesUnordered::new();
    for (group, entry) in groups.iter().enumerate() {
        let context = Arc::clone(&context);
        let wanted = Arc::clone(&wanted);
        let meta = Arc::clone(&metadata[group]);
        let file = Sparse {
            len: sidecar.files[entry.file as usize].size,
            segments: Arc::new(std::mem::take(&mut segments[group])),
        };
        let row_group = entry.row_group as usize;
        workers.push(async move {
            let Ok(_permit) = scan_permits().acquire().await else {
                return Err(ArchiveError::Engine("cold scan pool closed".into()));
            };
            match tokio::task::spawn_blocking(move || {
                scan_group(&context, meta, file, row_group, &wanted)
            })
            .await
            {
                Ok(scanned) => scanned,
                Err(error) => Err(ArchiveError::Engine(format!("cold scan task: {error}"))),
            }
        });
    }
    let mut best = TopK::new(query.top_k);
    while let Some(done) = workers.next().await {
        let (top, scanned) = done?;
        stats.rows_scanned += scanned;
        for candidate in top.heap {
            if best.admits(candidate.dist, &candidate.id) {
                best.push(candidate);
            }
        }
    }
    // The tail's upserts and the patched rows are scored exactly.
    for (id, row) in &context.overlay.replaced {
        consider(&context, &mut best, id.clone(), row.row.clone())?;
    }

    let mut ranked = best.heap.into_vec();
    ranked.sort();
    let numeric_ids = schema.id_type == crate::schema::IdType::U64;
    let rows = ranked
        .into_iter()
        .map(|candidate| {
            let id = if numeric_ids {
                json!(candidate.id.parse::<u64>().unwrap_or_default())
            } else {
                json!(candidate.id)
            };
            wire_row(&id, candidate.dist, &candidate.row, &query.include)
        })
        .collect();
    Ok(Some(ColdAnn { rows, stats }))
}

// ---------------------------------------------------------------------------
// Filtered cold count: count rows matching a filter directly from Parquet
// data files in object storage, without hydrating the engine.
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct ColdCount {
    pub count: u64,
    pub stats: ColdCountStats,
}

#[derive(Clone, Debug, Default)]
pub struct ColdCountStats {
    pub data_files: usize,
    pub row_groups_total: usize,
    pub row_groups_pruned: usize,
    pub row_groups_fast_counted: usize,
    pub row_groups_scanned: usize,
    pub range_gets: usize,
    pub bytes_read: u64,
    pub rows_scanned: u64,
    pub tail_segments: usize,
}

async fn read_parquet_metadata(
    store: &ArchiveStore,
    file_key: &str,
    file_size: u64,
) -> Result<Arc<ParquetMetaData>> {
    const FOOTER_GUESS: u64 = 128 * 1024;
    let suffix_size = file_size.min(FOOTER_GUESS);
    let suffix_start = file_size - suffix_size;

    let uri = format!("{}{file_key}", store.uri());
    let key_owned = file_key.to_string();
    let store_clone = store.clone();
    let suffix = crate::range_cache::RangeCache::global()
        .get::<ArchiveError, _, _>(&uri, suffix_start, file_size, || async {
            let bytes = store_clone
                .get_range(&key_owned, suffix_start..file_size)
                .await?
                .ok_or_else(|| ArchiveError::Corrupt(format!("missing data file {key_owned}")))?;
            Ok(Bytes::from(bytes))
        })
        .await?;

    let len = suffix.len();
    if len < 8 || &suffix[len - 4..] != b"PAR1" {
        return Err(ArchiveError::Corrupt(format!(
            "invalid Parquet magic in {file_key}"
        )));
    }
    let footer_len = u32::from_le_bytes(suffix[len - 8..len - 4].try_into().unwrap()) as u64;
    if footer_len + 8 > file_size {
        return Err(ArchiveError::Corrupt(format!(
            "footer too large in {file_key}"
        )));
    }

    if footer_len + 8 <= suffix_size {
        let footer_start = len as u64 - 8 - footer_len;
        let footer_bytes = &suffix[footer_start as usize..len - 8];
        let metadata = ParquetMetaDataReader::decode_metadata(footer_bytes)
            .map_err(|e| ArchiveError::Corrupt(format!("parquet footer in {file_key}: {e}")))?;
        return Ok(Arc::new(metadata));
    }

    let full_start = file_size - 8 - footer_len;
    let key_owned2 = file_key.to_string();
    let store_clone2 = store.clone();
    let full = crate::range_cache::RangeCache::global()
        .get::<ArchiveError, _, _>(&uri, full_start, file_size, || async {
            let bytes = store_clone2
                .get_range(&key_owned2, full_start..file_size)
                .await?
                .ok_or_else(|| ArchiveError::Corrupt(format!("missing data file {key_owned2}")))?;
            Ok(Bytes::from(bytes))
        })
        .await?;
    let total = full.len();
    let footer_bytes = &full[..total - 8];
    let metadata = ParquetMetaDataReader::decode_metadata(footer_bytes)
        .map_err(|e| ArchiveError::Corrupt(format!("parquet footer in {file_key}: {e}")))?;
    Ok(Arc::new(metadata))
}

// --- Row-group statistics pruning ---

#[derive(Clone, Copy, Debug, PartialEq)]
enum GroupVerdict {
    AllMatch,
    NoneMatch,
    NeedsScan,
}

fn find_column(descriptor: &parquet::schema::types::SchemaDescriptor, name: &str) -> Option<usize> {
    descriptor
        .root_schema()
        .get_fields()
        .iter()
        .position(|field| field.name() == name)
}

fn compare_json_with_stat(
    json_value: &Value,
    stats: &Statistics,
    use_min: bool,
) -> Option<Ordering> {
    match stats {
        Statistics::Int64(ref s) => {
            let stat_val = if use_min { s.min_opt()? } else { s.max_opt()? };
            let json_val = json_value
                .as_i64()
                .or_else(|| json_value.as_u64().and_then(|u| i64::try_from(u).ok()))?;
            Some(json_val.cmp(stat_val))
        }
        Statistics::Double(ref s) => {
            let stat_val = if use_min { s.min_opt()? } else { s.max_opt()? };
            let json_val = json_value.as_f64()?;
            json_val.partial_cmp(stat_val)
        }
        Statistics::ByteArray(ref s) => {
            let stat_val = if use_min { s.min_opt()? } else { s.max_opt()? };
            let stat_str = std::str::from_utf8(stat_val.data()).ok()?;
            let json_str = json_value.as_str()?;
            Some(json_str.cmp(stat_str))
        }
        Statistics::Boolean(ref s) => {
            let stat_val = if use_min { s.min_opt()? } else { s.max_opt()? };
            let json_val = json_value.as_bool()?;
            Some(json_val.cmp(stat_val))
        }
        _ => None,
    }
}

fn compare_verdict(op: Op, value: &Value, stats: &Statistics, num_rows: u64) -> GroupVerdict {
    if value.is_null() {
        let Some(nulls) = stats.null_count_opt() else {
            return GroupVerdict::NeedsScan;
        };
        return match op {
            Op::Eq => {
                if nulls == 0 {
                    GroupVerdict::NoneMatch
                } else if nulls == num_rows {
                    GroupVerdict::AllMatch
                } else {
                    GroupVerdict::NeedsScan
                }
            }
            Op::NotEq => {
                if nulls == num_rows {
                    GroupVerdict::NoneMatch
                } else if nulls == 0 {
                    GroupVerdict::AllMatch
                } else {
                    GroupVerdict::NeedsScan
                }
            }
            _ => GroupVerdict::NeedsScan,
        };
    }
    let vs_min = compare_json_with_stat(value, stats, true);
    let vs_max = compare_json_with_stat(value, stats, false);
    let no_nulls = stats.null_count_opt() == Some(0);
    match op {
        Op::Eq => match (vs_min, vs_max) {
            (Some(Ordering::Less), _) | (_, Some(Ordering::Greater)) => GroupVerdict::NoneMatch,
            (Some(Ordering::Equal), Some(Ordering::Equal)) if no_nulls => GroupVerdict::AllMatch,
            _ => GroupVerdict::NeedsScan,
        },
        Op::NotEq => match (vs_min, vs_max) {
            (Some(Ordering::Less), _) | (_, Some(Ordering::Greater)) if no_nulls => {
                GroupVerdict::AllMatch
            }
            (Some(Ordering::Equal), Some(Ordering::Equal)) if no_nulls => GroupVerdict::NoneMatch,
            _ => GroupVerdict::NeedsScan,
        },
        Op::Gt => {
            // rows where attr > value
            match vs_max {
                Some(Ordering::Greater | Ordering::Equal) => GroupVerdict::NoneMatch,
                _ => match vs_min {
                    Some(Ordering::Less) if no_nulls => GroupVerdict::AllMatch,
                    _ => GroupVerdict::NeedsScan,
                },
            }
        }
        Op::Gte => match vs_max {
            Some(Ordering::Greater) => GroupVerdict::NoneMatch,
            _ => match vs_min {
                Some(Ordering::Less | Ordering::Equal) if no_nulls => GroupVerdict::AllMatch,
                _ => GroupVerdict::NeedsScan,
            },
        },
        Op::Lt => match vs_min {
            Some(Ordering::Less | Ordering::Equal) => GroupVerdict::NoneMatch,
            _ => match vs_max {
                Some(Ordering::Greater) if no_nulls => GroupVerdict::AllMatch,
                _ => GroupVerdict::NeedsScan,
            },
        },
        Op::Lte => match vs_min {
            Some(Ordering::Less) => GroupVerdict::NoneMatch,
            _ => match vs_max {
                Some(Ordering::Greater | Ordering::Equal) if no_nulls => GroupVerdict::AllMatch,
                _ => GroupVerdict::NeedsScan,
            },
        },
        Op::In => {
            let Some(set) = value.as_array() else {
                return GroupVerdict::NeedsScan;
            };
            for item in set {
                match (
                    compare_json_with_stat(item, stats, true),
                    compare_json_with_stat(item, stats, false),
                ) {
                    (Some(min), Some(max)) if min.is_lt() || max.is_gt() => {}
                    _ => return GroupVerdict::NeedsScan,
                }
            }
            GroupVerdict::NoneMatch
        }
        Op::NotIn => GroupVerdict::NeedsScan,
    }
}

fn filter_verdict(
    filter: &Filter,
    row_group: &parquet::file::metadata::RowGroupMetaData,
    descriptor: &parquet::schema::types::SchemaDescriptor,
) -> GroupVerdict {
    match filter {
        Filter::Compare {
            attribute,
            op,
            value,
        } => {
            if attribute == ID_COLUMN {
                return GroupVerdict::NeedsScan;
            }
            let Some(col_idx) = find_column(descriptor, attribute) else {
                return GroupVerdict::NeedsScan;
            };
            let col = row_group.column(col_idx);
            let Some(stats) = col.statistics() else {
                return GroupVerdict::NeedsScan;
            };
            compare_verdict(*op, value, stats, row_group.num_rows() as u64)
        }
        Filter::And(filters) => {
            let mut all_match = true;
            for f in filters {
                match filter_verdict(f, row_group, descriptor) {
                    GroupVerdict::NoneMatch => return GroupVerdict::NoneMatch,
                    GroupVerdict::NeedsScan => all_match = false,
                    GroupVerdict::AllMatch => {}
                }
            }
            if all_match {
                GroupVerdict::AllMatch
            } else {
                GroupVerdict::NeedsScan
            }
        }
        Filter::Or(filters) => {
            let mut all_none = true;
            for f in filters {
                match filter_verdict(f, row_group, descriptor) {
                    GroupVerdict::AllMatch => return GroupVerdict::AllMatch,
                    GroupVerdict::NeedsScan => all_none = false,
                    GroupVerdict::NoneMatch => {}
                }
            }
            if all_none {
                GroupVerdict::NoneMatch
            } else {
                GroupVerdict::NeedsScan
            }
        }
        Filter::Not(inner) => match filter_verdict(inner, row_group, descriptor) {
            GroupVerdict::AllMatch => GroupVerdict::NoneMatch,
            GroupVerdict::NoneMatch => GroupVerdict::AllMatch,
            GroupVerdict::NeedsScan => GroupVerdict::NeedsScan,
        },
    }
}

// --- Count scan for a single row group ---

struct CountContext {
    filter: Filter,
    filter_schema: NamespaceSchema,
    overlay: Overlay,
    has_overlay: bool,
}

fn count_group(
    context: &CountContext,
    metadata: Arc<ParquetMetaData>,
    file: Sparse,
    row_group: usize,
    wanted: &[String],
    deletes: Option<(Arc<[i64]>, i64)>,
) -> Result<(u64, u64, u64)> {
    let parquet_error = |e: ParquetError| ArchiveError::Corrupt(format!("cold count: {e}"));
    let descriptor = metadata.file_metadata().schema_descr_ptr();
    let roots: Vec<usize> = descriptor
        .root_schema()
        .get_fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| wanted.iter().any(|name| name == field.name()))
        .map(|(index, _)| index)
        .collect();
    let arrow =
        ArrowReaderMetadata::try_new(metadata, ArrowReaderOptions::new()).map_err(parquet_error)?;
    let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file, arrow)
        .with_row_groups(vec![row_group])
        .with_projection(ProjectionMask::roots(&descriptor, roots))
        .with_batch_size(4096)
        .build()
        .map_err(parquet_error)?;
    let mut count = 0_u64;
    let mut scanned = 0_u64;
    let mut suppressed_inserts = 0_u64;
    for batch in reader {
        let batch = batch.map_err(|e| ArchiveError::Corrupt(format!("cold count: {e}")))?;
        let decoded = decode_batch(&context.filter_schema, &batch)?;
        for (index, dec) in decoded.into_iter().enumerate() {
            let position = scanned as i64;
            scanned += 1;
            if deletes.as_ref().is_some_and(|(positions, first_row)| {
                positions.binary_search(&(first_row + position)).is_ok()
            }) {
                continue;
            }
            let mut row = dec.row;
            if context.has_overlay {
                let id = row_id(&batch, index)?;
                if context.overlay.touches(&id) {
                    continue;
                }
                if let Some(insert) = context.overlay.insert_if_absent.get(&id) {
                    suppressed_inserts += u64::from(context.filter.matches(&insert.row));
                }
                if let Some(patch) = context.overlay.patched.get(&id) {
                    row.extend(patch.clone());
                }
            }
            if context.filter.matches(&row) {
                count += 1;
            }
        }
    }
    Ok((count, scanned, suppressed_inserts))
}

/// Answer a filtered count from the archive's data files. `None` means the
/// filter uses an unsupported predicate and the caller should fall back.
pub async fn cold_filtered_count(
    store: &ArchiveStore,
    manifest: &Manifest,
    filter_value: &Value,
    options: &ColdOptions,
) -> Result<Option<ColdCount>> {
    let Some(filter) = Filter::parse(filter_value, &manifest.schema) else {
        return Ok(None);
    };
    let Some(table) = &manifest.table else {
        return Ok(None);
    };
    if manifest.deleted_at.is_some() {
        return Ok(None);
    }
    let has_tail = manifest
        .wal
        .tail
        .as_ref()
        .is_some_and(|tail| tail.sequence > table.compacted_seq);
    if has_tail {
        let Some((overlay, tail_segments)) =
            build_overlay_inner(store, manifest, table.compacted_seq, true).await?
        else {
            return Ok(None);
        };
        return cold_filtered_count_inner(
            store,
            manifest,
            table,
            filter,
            overlay,
            tail_segments,
            options,
        )
        .await;
    }
    cold_filtered_count_inner(
        store,
        manifest,
        table,
        filter,
        Overlay::default(),
        0,
        options,
    )
    .await
}

fn summary_count(
    schema: &NamespaceSchema,
    table: &crate::manifest::TableBlock,
    filter: &Filter,
    overlay: &Overlay,
) -> Option<u64> {
    let Filter::Compare {
        attribute,
        op,
        value,
    } = filter
    else {
        return None;
    };
    if !matches!(op, Op::Eq | Op::NotEq | Op::In | Op::NotIn) {
        return None;
    }
    if schema
        .attributes
        .get(attribute)?
        .flags
        .get("filterable")
        .and_then(Value::as_bool)
        == Some(false)
    {
        return None;
    }
    let raw = table.extra.get(crate::value_counts::EXTRA)?.as_str()?;
    let summary = crate::value_counts::Summary::decode(raw, table.row_count)?;
    // An upsert is only a proven insert when its ID cannot be in the
    // snapshot. In-bound IDs must be resolved by the Parquet scan.
    if overlay
        .replaced
        .keys()
        .chain(&overlay.deleted)
        .chain(overlay.patched.keys())
        .any(|id| !summary.excludes_id(id))
    {
        return None;
    }
    let count = summary.count(attribute, |actual| matches_value(*op, actual, value))?;
    count.checked_add(
        overlay
            .replaced
            .values()
            .chain(overlay.insert_if_absent.values())
            .filter(|row| filter.matches(&row.row))
            .count() as u64,
    )
}

async fn cold_filtered_count_inner(
    store: &ArchiveStore,
    manifest: &Manifest,
    table: &crate::manifest::TableBlock,
    filter: Filter,
    overlay: Overlay,
    tail_segments: usize,
    options: &ColdOptions,
) -> Result<Option<ColdCount>> {
    if let Some(count) = summary_count(&manifest.schema, table, &filter, &overlay) {
        return Ok(Some(ColdCount {
            count,
            stats: ColdCountStats {
                tail_segments,
                ..ColdCountStats::default()
            },
        }));
    }
    let table_ref =
        crate::iceberg::TableRef::new(store, &manifest.namespace, &manifest.incarnation);
    let table_state =
        crate::iceberg::load_version(store, &table_ref, table.metadata_version).await?;
    let files = crate::iceberg::live_files(store, &table_ref, &table_state).await?;
    let mut deletes = HashMap::new();
    for file in files
        .iter()
        .filter(|f| f.content == crate::iceberg::FileContent::PositionDeletes)
    {
        let bytes = Bytes::from(store.require(&table_ref.key_of(&file.path)?).await?);
        crate::files::read_position_deletes(&bytes, &mut deletes)?;
    }
    let deletes: HashMap<_, Arc<[i64]>> = deletes
        .into_iter()
        .map(|(path, mut positions)| {
            positions.sort_unstable();
            (path, Arc::from(positions))
        })
        .collect();
    let data_files: Vec<_> = files
        .iter()
        .filter(|f| f.content == crate::iceberg::FileContent::Data)
        .collect();

    let has_overlay = !overlay.is_empty();

    let mut filter_attrs = Vec::new();
    filter.attributes(&mut filter_attrs);
    let filter_schema = subschema(&manifest.schema, &filter_attrs, &[]);

    // The projected batch still needs an ID for the shared row decoder.
    let mut wanted = filter_attrs;
    wanted.push(ID_COLUMN.to_string());

    let mut stats = ColdCountStats {
        data_files: data_files.len(),
        tail_segments,
        ..ColdCountStats::default()
    };

    // Phase 1: read Parquet footers in parallel.
    let mut footer_tasks = FuturesUnordered::new();
    for (file_idx, file) in data_files.iter().enumerate() {
        let key = store.key_of(&file.path).ok_or_else(|| {
            ArchiveError::Corrupt(format!("data file outside archive: {}", file.path))
        })?;
        let store = store.clone();
        footer_tasks.push(async move {
            let metadata = read_parquet_metadata(&store, &key, file.file_size as u64).await?;
            Ok::<_, ArchiveError>((file_idx, key, metadata))
        });
    }

    struct GroupPlan {
        file_key: String,
        row_group: usize,
        metadata: Arc<ParquetMetaData>,
        file_size: u64,
        deletes: Option<(Arc<[i64]>, i64)>,
    }
    let mut total_count = 0_u64;
    let mut scan_plans: Vec<GroupPlan> = Vec::new();

    let mut footers: Vec<Option<(String, Arc<ParquetMetaData>)>> = vec![None; data_files.len()];
    while let Some(result) = footer_tasks.next().await {
        let (file_idx, key, metadata) = result?;
        footers[file_idx] = Some((key, metadata));
    }
    drop(footer_tasks);

    // Phase 2: evaluate row-group statistics and plan scans.
    for (file_idx, entry) in footers.iter().enumerate() {
        let Some((key, metadata)) = entry else {
            continue;
        };
        let descriptor = metadata.file_metadata().schema_descr();
        let mut first_row = 0;
        let file_deletes = deletes.get(&data_files[file_idx].path);
        for rg_idx in 0..metadata.num_row_groups() {
            stats.row_groups_total += 1;
            let row_group = metadata.row_group(rg_idx);
            let deletes = file_deletes.map(|positions| (Arc::clone(positions), first_row));
            first_row += row_group.num_rows();
            let verdict = filter_verdict(&filter, row_group, descriptor);
            match verdict {
                // A WAL patch can make an archived row match the filter.
                GroupVerdict::NoneMatch if overlay.patched.is_empty() => {
                    stats.row_groups_pruned += 1;
                }
                GroupVerdict::AllMatch if !has_overlay && deletes.is_none() => {
                    stats.row_groups_fast_counted += 1;
                    total_count += row_group.num_rows() as u64;
                }
                _ => {
                    scan_plans.push(GroupPlan {
                        file_key: key.clone(),
                        row_group: rg_idx,
                        metadata: Arc::clone(metadata),
                        file_size: data_files[file_idx].file_size as u64,
                        deletes,
                    });
                }
            }
        }
    }
    stats.row_groups_scanned = scan_plans.len();

    // Phase 3: fetch column ranges for groups that need scanning.
    struct Fetch {
        plan_idx: usize,
        range: (u64, u64),
    }
    let mut fetches = Vec::new();
    for (plan_idx, plan) in scan_plans.iter().enumerate() {
        for range in column_ranges(
            &plan.metadata,
            plan.row_group,
            &wanted,
            options.coalesce_gap,
        ) {
            fetches.push(Fetch { plan_idx, range });
        }
    }
    stats.range_gets = fetches.len();

    let store_clone = store.clone();
    let mut pending = futures::stream::iter(fetches.into_iter().map(|fetch| {
        let plan = &scan_plans[fetch.plan_idx];
        let key = plan.file_key.clone();
        let store = store_clone.clone();
        let (start, end) = fetch.range;
        let uri = format!("{}{key}", store.uri());
        async move {
            let bytes = crate::range_cache::RangeCache::global()
                .get(&uri, start, end, || async {
                    let bytes = store
                        .get_range(&key, start..end)
                        .await?
                        .ok_or_else(|| ArchiveError::Corrupt(format!("missing data file {key}")))?;
                    if bytes.len() as u64 != end - start {
                        return Err(ArchiveError::Corrupt(format!(
                            "short range read of {key}: {} of {} bytes",
                            bytes.len(),
                            end - start
                        )));
                    }
                    Ok(Bytes::from(bytes))
                })
                .await?;
            Ok::<_, ArchiveError>((fetch.plan_idx, start, bytes))
        }
    }))
    .buffer_unordered(options.parallelism.max(1));

    let mut segments: Vec<Vec<(u64, Bytes)>> = vec![Vec::new(); scan_plans.len()];
    while let Some(fetched) = pending.next().await {
        let (plan_idx, start, bytes) = fetched?;
        stats.bytes_read += bytes.len() as u64;
        segments[plan_idx].push((start, bytes));
    }
    drop(pending);

    // Phase 4: decode and count matching rows.
    let context = Arc::new(CountContext {
        filter,
        filter_schema,
        overlay,
        has_overlay,
    });
    let wanted = Arc::new(wanted);
    let mut workers = FuturesUnordered::new();
    for (plan_idx, plan) in scan_plans.iter().enumerate() {
        let context = Arc::clone(&context);
        let wanted = Arc::clone(&wanted);
        let meta = Arc::clone(&plan.metadata);
        let file = Sparse {
            len: plan.file_size,
            segments: Arc::new(std::mem::take(&mut segments[plan_idx])),
        };
        let row_group = plan.row_group;
        let deletes = plan.deletes.clone();
        workers.push(async move {
            let Ok(_permit) = scan_permits().acquire().await else {
                return Err(ArchiveError::Engine("cold scan pool closed".into()));
            };
            match tokio::task::spawn_blocking(move || {
                count_group(&context, meta, file, row_group, &wanted, deletes)
            })
            .await
            {
                Ok(result) => result,
                Err(e) => Err(ArchiveError::Engine(format!("cold count task: {e}"))),
            }
        });
    }
    let mut suppressed_inserts = 0;
    while let Some(done) = workers.next().await {
        let (count, scanned, suppressed) = done?;
        suppressed_inserts += suppressed;
        total_count += count;
        stats.rows_scanned += scanned;
    }

    // Phase 5: count overlay replacements that match the filter.
    for row in context
        .overlay
        .replaced
        .values()
        .chain(context.overlay.insert_if_absent.values())
    {
        if context.filter.matches(&row.row) {
            total_count += 1;
        }
    }

    Ok(Some(ColdCount {
        count: total_count
            .checked_sub(suppressed_inserts)
            .ok_or_else(|| ArchiveError::Corrupt("duplicate archived IDs in cold count".into()))?,
        stats,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema(extra: Value) -> NamespaceSchema {
        NamespaceSchema::from_wire(&extra, Some("cosine_distance")).unwrap()
    }

    fn test_schema() -> NamespaceSchema {
        schema(json!({
            "status": {"type": "string"},
            "views": "int",
            "score": "float",
            "active": "bool",
            "vector": "[4]f32",
        }))
    }

    fn int64_stats(min: i64, max: i64, nulls: u64) -> Statistics {
        Statistics::int64(Some(min), Some(max), None, Some(nulls), false)
    }

    fn double_stats(min: f64, max: f64, nulls: u64) -> Statistics {
        Statistics::double(Some(min), Some(max), None, Some(nulls), false)
    }

    fn byte_array_stats(min: &str, max: &str, nulls: u64) -> Statistics {
        use parquet::data_type::ByteArray;
        Statistics::byte_array(
            Some(ByteArray::from(min.as_bytes())),
            Some(ByteArray::from(max.as_bytes())),
            None,
            Some(nulls),
            false,
        )
    }

    fn bool_stats(min: bool, max: bool, nulls: u64) -> Statistics {
        Statistics::boolean(Some(min), Some(max), None, Some(nulls), false)
    }

    const COUNT_NS: &str = "cold-filtered-count";

    async fn count_snapshot() -> ArchiveStore {
        use crate::compact::{compact_with_options, CompactOptions};
        use vectorstore_core::s3::MockS3Client;

        let store = ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://memory/filtered-count");
        wal::append(
            &store,
            COUNT_NS,
            &json!({
                "distance_metric": "cosine_distance",
                "schema": {"views": {"type": "int", "filterable": false}},
                "upsert_rows": [
                    {"id": "a", "views": 10},
                    {"id": "b", "views": 20},
                ],
            }),
        )
        .await
        .unwrap();
        compact_with_options(
            &store,
            COUNT_NS,
            &CompactOptions {
                cluster: false,
                ..CompactOptions::default()
            },
        )
        .await
        .unwrap();
        store
    }

    async fn run_count(store: &ArchiveStore, filter: Value) -> ColdCount {
        let manifest = crate::manifest::read(store, COUNT_NS)
            .await
            .unwrap()
            .unwrap()
            .manifest;
        cold_filtered_count(store, &manifest, &filter, &ColdOptions::default())
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn filtered_count_without_overlay_scans_prunes_and_fast_counts() {
        let store = count_snapshot().await;
        for (filter, count, scanned, pruned, fast) in [
            (json!(["views", "Eq", 10]), 1, 2, 0, 0),
            (json!(["views", "Eq", 30]), 0, 0, 1, 0),
            (json!(["views", "Gte", 10]), 2, 0, 0, 1),
        ] {
            let result = run_count(&store, filter).await;
            assert_eq!(result.count, count);
            assert_eq!(result.stats.row_groups_total, 1);
            assert_eq!(result.stats.rows_scanned, scanned);
            assert_eq!(result.stats.row_groups_pruned, pruned);
            assert_eq!(result.stats.row_groups_fast_counted, fast);
        }
    }

    #[tokio::test]
    async fn filtered_count_scans_prunable_groups_when_wal_patches_can_match() {
        let store = count_snapshot().await;
        wal::append(
            &store,
            COUNT_NS,
            &json!({"patch_rows": [{"id": "b", "views": 30}]}),
        )
        .await
        .unwrap();

        let result = run_count(&store, json!(["views", "Eq", 30])).await;
        assert_eq!(result.count, 1);
        assert_eq!(result.stats.tail_segments, 1);
        assert_eq!(result.stats.rows_scanned, 2);
        assert_eq!(result.stats.row_groups_pruned, 0);
    }

    #[tokio::test]
    async fn filtered_count_summary_cutoff_nulls_and_wal_exactness() {
        use vectorstore_core::s3::MockS3Client;

        let store = ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://memory/count-summary");
        let rows: Vec<_> = (0..1025)
            .map(|n| {
                json!({
                    "id": format!("row-{n:04}"),
                    "category": if n < 2 { Some("a") } else { None },
                    "at_limit": n.min(1023),
                    "above_limit": n,
                    "flag": n != 0,
                    "unsigned": n % 2,
                })
            })
            .collect();
        wal::append(
            &store,
            COUNT_NS,
            &json!({
                "schema": {"unsigned": "uint"},
                "upsert_rows": rows,
            }),
        )
        .await
        .unwrap();
        crate::compact::compact(&store, COUNT_NS).await.unwrap();

        for (filter, expected) in [
            (json!(["category", "Eq", "a"]), 2),
            (json!(["category", "Eq", null]), 1023),
            (json!(["category", "NotEq", "a"]), 1023),
            (json!(["category", "In", ["a", "a", "b"]]), 2),
            (json!(["category", "NotIn", ["a"]]), 1023),
            (json!(["at_limit", "Eq", 1023.0]), 2),
            (json!(["flag", "Eq", false]), 1),
            (json!(["unsigned", "Eq", 1]), 512),
        ] {
            let result = run_count(&store, filter.clone()).await;
            assert_eq!(result.count, expected, "{filter}");
            assert_eq!(result.stats.range_gets, 0, "{filter}");
            assert_eq!(result.stats.bytes_read, 0);
            assert_eq!(result.stats.rows_scanned, 0);
            assert_eq!(result.stats.row_groups_total, 0);
        }
        for (filter, expected) in [
            (json!(["above_limit", "Eq", 1023]), 1),
            (json!(["above_limit", "Lt", 512]), 512),
            (
                json!(["And", [["category", "Eq", "a"], ["flag", "Eq", true]]]),
                1,
            ),
        ] {
            let result = run_count(&store, filter).await;
            assert_eq!(result.count, expected);
            assert!(result.stats.range_gets > 0);
        }

        let filter = json!(["category", "Eq", "a"]);
        let mut manifest = crate::manifest::read(&store, COUNT_NS)
            .await
            .unwrap()
            .unwrap()
            .manifest;
        manifest.table.as_mut().unwrap().extra.insert(
            crate::value_counts::EXTRA.into(),
            json!("x".repeat(crate::value_counts::MAX_SUMMARY_BYTES + 1)),
        );
        let result = cold_filtered_count(&store, &manifest, &filter, &ColdOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.count, 2);
        assert_eq!(result.stats.rows_scanned, 1025);

        for (mutation, expected, scans) in [
            (
                json!({"upsert_rows": [{"id": "z", "category": "a"}]}),
                3,
                false,
            ),
            (
                json!({"upsert_rows": [{"id": "row-0000", "category": "b"}]}),
                2,
                true,
            ),
            (
                json!({"patch_rows": [{"id": "row-0001", "category": "a"}]}),
                2,
                true,
            ),
            (
                json!({"patch_rows": [{"id": "row-0002", "category": "a"}]}),
                3,
                true,
            ),
            (json!({"deletes": ["row-0001"]}), 2, true),
        ] {
            wal::append(&store, COUNT_NS, &mutation).await.unwrap();
            let result = run_count(&store, filter.clone()).await;
            assert_eq!(result.count, expected, "{mutation}");
            assert_eq!(result.stats.rows_scanned > 0, scans, "{mutation}");
        }
    }

    #[tokio::test]
    async fn filtered_count_resolves_same_write_patch_and_upsert_against_the_base() {
        let store = count_snapshot().await;
        wal::append(
            &store,
            COUNT_NS,
            &json!({
                "patch_rows": [{"id": "a", "views": 30}, {"id": "c", "views": 30}],
                "upsert_rows": [{"id": "a", "views": 40}, {"id": "c", "views": 40}],
            }),
        )
        .await
        .unwrap();
        assert_eq!(run_count(&store, json!(["views", "Eq", 30])).await.count, 1);
        assert_eq!(run_count(&store, json!(["views", "Eq", 40])).await.count, 1);
    }

    // ---- Filter::parse tests ----

    #[test]
    fn parse_eq_string() {
        let s = test_schema();
        let f = Filter::parse(&json!(["status", "Eq", "active"]), &s).unwrap();
        assert!(matches!(f, Filter::Compare { .. }));
    }

    #[test]
    fn parse_eq_int() {
        let s = test_schema();
        let f = Filter::parse(&json!(["views", "Gte", 100]), &s).unwrap();
        assert!(matches!(f, Filter::Compare { .. }));
    }

    #[test]
    fn parse_in_string() {
        let s = test_schema();
        let f = Filter::parse(&json!(["status", "In", ["a", "b"]]), &s).unwrap();
        assert!(matches!(f, Filter::Compare { .. }));
    }

    #[test]
    fn parse_and_or() {
        let s = test_schema();
        let f = Filter::parse(
            &json!(["And", [["status", "Eq", "active"], ["views", "Gt", 10]]]),
            &s,
        )
        .unwrap();
        assert!(matches!(f, Filter::And(_)));
    }

    #[test]
    fn parse_not() {
        let s = test_schema();
        let f = Filter::parse(&json!(["Not", ["status", "Eq", "gone"]]), &s).unwrap();
        assert!(matches!(f, Filter::Not(_)));
    }

    #[test]
    fn parse_unsupported_op_returns_none() {
        let s = test_schema();
        assert!(Filter::parse(&json!(["status", "Glob", "a*"]), &s).is_none());
    }

    #[test]
    fn parse_unknown_attribute_returns_none() {
        let s = test_schema();
        assert!(Filter::parse(&json!(["missing_col", "Eq", "x"]), &s).is_none());
    }

    // ---- Filter::matches tests ----

    fn row(pairs: Value) -> Map<String, Value> {
        pairs.as_object().unwrap().clone()
    }

    #[test]
    fn matches_eq_string() {
        let s = test_schema();
        let f = Filter::parse(&json!(["status", "Eq", "active"]), &s).unwrap();
        assert!(f.matches(&row(json!({"status": "active"}))));
        assert!(!f.matches(&row(json!({"status": "inactive"}))));
    }

    #[test]
    fn matches_eq_null() {
        let s = test_schema();
        let f = Filter::parse(&json!(["status", "Eq", null]), &s).unwrap();
        assert!(f.matches(&row(json!({}))));
        assert!(!f.matches(&row(json!({"status": "active"}))));
    }

    #[test]
    fn matches_not_eq() {
        let s = test_schema();
        let f = Filter::parse(&json!(["status", "NotEq", "gone"]), &s).unwrap();
        assert!(f.matches(&row(json!({"status": "active"}))));
        assert!(!f.matches(&row(json!({"status": "gone"}))));
    }

    #[test]
    fn matches_gt_int() {
        let s = test_schema();
        let f = Filter::parse(&json!(["views", "Gt", 100]), &s).unwrap();
        assert!(f.matches(&row(json!({"views": 200}))));
        assert!(!f.matches(&row(json!({"views": 100}))));
        assert!(!f.matches(&row(json!({"views": 50}))));
    }

    #[test]
    fn matches_gte_int() {
        let s = test_schema();
        let f = Filter::parse(&json!(["views", "Gte", 100]), &s).unwrap();
        assert!(f.matches(&row(json!({"views": 100}))));
        assert!(!f.matches(&row(json!({"views": 99}))));
    }

    #[test]
    fn matches_lt_float() {
        let s = test_schema();
        let f = Filter::parse(&json!(["score", "Lt", 0.5]), &s).unwrap();
        assert!(f.matches(&row(json!({"score": 0.3}))));
        assert!(!f.matches(&row(json!({"score": 0.5}))));
    }

    #[test]
    fn matches_in_set() {
        let s = test_schema();
        let f = Filter::parse(&json!(["status", "In", ["a", "b", "c"]]), &s).unwrap();
        assert!(f.matches(&row(json!({"status": "b"}))));
        assert!(!f.matches(&row(json!({"status": "d"}))));
    }

    #[test]
    fn matches_and_compound() {
        let s = test_schema();
        let f = Filter::parse(
            &json!(["And", [["status", "Eq", "active"], ["views", "Gt", 10]]]),
            &s,
        )
        .unwrap();
        assert!(f.matches(&row(json!({"status": "active", "views": 20}))));
        assert!(!f.matches(&row(json!({"status": "active", "views": 5}))));
        assert!(!f.matches(&row(json!({"status": "gone", "views": 20}))));
    }

    #[test]
    fn matches_or_compound() {
        let s = test_schema();
        let f = Filter::parse(
            &json!(["Or", [["status", "Eq", "a"], ["status", "Eq", "b"]]]),
            &s,
        )
        .unwrap();
        assert!(f.matches(&row(json!({"status": "a"}))));
        assert!(f.matches(&row(json!({"status": "b"}))));
        assert!(!f.matches(&row(json!({"status": "c"}))));
    }

    #[test]
    fn matches_not_filter() {
        let s = test_schema();
        let f = Filter::parse(&json!(["Not", ["status", "Eq", "gone"]]), &s).unwrap();
        assert!(f.matches(&row(json!({"status": "active"}))));
        assert!(!f.matches(&row(json!({"status": "gone"}))));
    }

    // ---- compare_verdict tests ----

    #[test]
    fn in_scans_when_any_candidate_cannot_be_compared_to_both_bounds() {
        let missing_min = Statistics::int64(None, Some(20), None, Some(0), false);
        let stats_with_nulls = int64_stats(10, 20, 1);
        for (set, stats) in [
            (json!([30]), missing_min),
            (json!([5, null, 30]), stats_with_nulls),
        ] {
            assert_eq!(
                compare_verdict(Op::In, &set, &stats, 100),
                GroupVerdict::NeedsScan,
            );
        }
    }

    #[test]
    fn unknown_null_counts_require_scans_for_null_dependent_verdicts() {
        let stats = Statistics::int64(Some(42), Some(42), None, None, false);
        for (op, value) in [
            (Op::Eq, Value::Null),
            (Op::NotEq, Value::Null),
            (Op::Eq, json!(42)),
            (Op::NotEq, json!(42)),
            (Op::Gt, json!(41)),
        ] {
            assert_eq!(
                compare_verdict(op, &value, &stats, 100),
                GroupVerdict::NeedsScan,
            );
        }
        assert_eq!(
            compare_verdict(Op::Eq, &json!(43), &stats, 100),
            GroupVerdict::NoneMatch,
        );
    }

    #[test]
    fn unsigned_stat_comparison_does_not_wrap_above_i64_max() {
        let stats = int64_stats(i64::MIN, i64::MIN, 0);
        let unsigned = json!(i64::MAX as u64 + 1);
        assert_eq!(compare_json_with_stat(&unsigned, &stats, true), None);
        assert_eq!(
            compare_verdict(Op::Eq, &unsigned, &stats, 1),
            GroupVerdict::NeedsScan,
        );
    }

    #[test]
    fn eq_prunes_out_of_range() {
        let stats = int64_stats(10, 20, 0);
        assert_eq!(
            compare_verdict(Op::Eq, &json!(5), &stats, 100),
            GroupVerdict::NoneMatch,
        );
        assert_eq!(
            compare_verdict(Op::Eq, &json!(25), &stats, 100),
            GroupVerdict::NoneMatch,
        );
    }

    #[test]
    fn eq_all_match_single_value() {
        let stats = int64_stats(42, 42, 0);
        assert_eq!(
            compare_verdict(Op::Eq, &json!(42), &stats, 100),
            GroupVerdict::AllMatch,
        );
    }

    #[test]
    fn eq_needs_scan_in_range() {
        let stats = int64_stats(10, 20, 0);
        assert_eq!(
            compare_verdict(Op::Eq, &json!(15), &stats, 100),
            GroupVerdict::NeedsScan,
        );
    }

    #[test]
    fn eq_null_all_nulls() {
        let stats = int64_stats(0, 0, 100);
        assert_eq!(
            compare_verdict(Op::Eq, &Value::Null, &stats, 100),
            GroupVerdict::AllMatch,
        );
    }

    #[test]
    fn eq_null_no_nulls() {
        let stats = int64_stats(10, 20, 0);
        assert_eq!(
            compare_verdict(Op::Eq, &Value::Null, &stats, 100),
            GroupVerdict::NoneMatch,
        );
    }

    #[test]
    fn not_eq_all_outside() {
        let stats = int64_stats(10, 20, 0);
        assert_eq!(
            compare_verdict(Op::NotEq, &json!(5), &stats, 100),
            GroupVerdict::AllMatch,
        );
    }

    #[test]
    fn not_eq_single_value_all_match() {
        let stats = int64_stats(42, 42, 0);
        assert_eq!(
            compare_verdict(Op::NotEq, &json!(42), &stats, 100),
            GroupVerdict::NoneMatch,
        );
    }

    #[test]
    fn gt_prune_when_max_le_value() {
        let stats = int64_stats(10, 20, 0);
        assert_eq!(
            compare_verdict(Op::Gt, &json!(20), &stats, 100),
            GroupVerdict::NoneMatch,
        );
        assert_eq!(
            compare_verdict(Op::Gt, &json!(25), &stats, 100),
            GroupVerdict::NoneMatch,
        );
    }

    #[test]
    fn gt_all_when_min_gt_value() {
        let stats = int64_stats(10, 20, 0);
        assert_eq!(
            compare_verdict(Op::Gt, &json!(5), &stats, 100),
            GroupVerdict::AllMatch,
        );
    }

    #[test]
    fn lt_prune_when_min_ge_value() {
        let stats = int64_stats(10, 20, 0);
        assert_eq!(
            compare_verdict(Op::Lt, &json!(10), &stats, 100),
            GroupVerdict::NoneMatch,
        );
    }

    #[test]
    fn lt_all_when_max_lt_value() {
        let stats = int64_stats(10, 20, 0);
        assert_eq!(
            compare_verdict(Op::Lt, &json!(25), &stats, 100),
            GroupVerdict::AllMatch,
        );
    }

    #[test]
    fn gte_prune_when_max_lt_value() {
        let stats = int64_stats(10, 20, 0);
        assert_eq!(
            compare_verdict(Op::Gte, &json!(21), &stats, 100),
            GroupVerdict::NoneMatch,
        );
    }

    #[test]
    fn lte_prune_when_min_gt_value() {
        let stats = int64_stats(10, 20, 0);
        assert_eq!(
            compare_verdict(Op::Lte, &json!(9), &stats, 100),
            GroupVerdict::NoneMatch,
        );
    }

    #[test]
    fn in_prune_when_all_outside() {
        let stats = int64_stats(10, 20, 0);
        assert_eq!(
            compare_verdict(Op::In, &json!([5, 25, 30]), &stats, 100),
            GroupVerdict::NoneMatch,
        );
    }

    #[test]
    fn in_needs_scan_when_any_in_range() {
        let stats = int64_stats(10, 20, 0);
        assert_eq!(
            compare_verdict(Op::In, &json!([5, 15, 30]), &stats, 100),
            GroupVerdict::NeedsScan,
        );
    }

    #[test]
    fn double_stats_eq() {
        let stats = double_stats(1.0, 5.0, 0);
        assert_eq!(
            compare_verdict(Op::Eq, &json!(0.5), &stats, 100),
            GroupVerdict::NoneMatch,
        );
        assert_eq!(
            compare_verdict(Op::Eq, &json!(3.0), &stats, 100),
            GroupVerdict::NeedsScan,
        );
    }

    #[test]
    fn byte_array_stats_eq() {
        let stats = byte_array_stats("apple", "mango", 0);
        assert_eq!(
            compare_verdict(Op::Eq, &json!("banana"), &stats, 100),
            GroupVerdict::NeedsScan,
        );
        assert_eq!(
            compare_verdict(Op::Eq, &json!("zebra"), &stats, 100),
            GroupVerdict::NoneMatch,
        );
    }

    #[test]
    fn bool_stats_eq() {
        let stats = bool_stats(false, false, 0);
        assert_eq!(
            compare_verdict(Op::Eq, &json!(true), &stats, 100),
            GroupVerdict::NoneMatch,
        );
        assert_eq!(
            compare_verdict(Op::Eq, &json!(false), &stats, 100),
            GroupVerdict::AllMatch,
        );
    }

    #[test]
    fn nulls_prevent_all_match_for_gt() {
        let stats = int64_stats(10, 20, 5);
        assert_eq!(
            compare_verdict(Op::Gt, &json!(5), &stats, 100),
            GroupVerdict::NeedsScan,
        );
    }
}
