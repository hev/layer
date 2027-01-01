//! Fold a fixed committed WAL prefix into a replacement Iceberg snapshot.
//! Older snapshots retain their files. The committed snapshot carries its own
//! watermark so manifest repair can recover after a crash between commits.

use std::collections::{BTreeMap, HashMap};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Map, Value};

use parquet::file::metadata::ParquetMetaDataReader;

use crate::centroids;
use crate::compact_spill::Spill;

use crate::export::{repair_manifest, table_block};
use crate::files::{read_position_deletes, read_row_group, row_groups, DataFileWriter, Sizing};
use crate::iceberg::{self, Commit, FileContent, Operation, TableFile, TableRef};
use crate::manifest::{self, TableBlock};
use crate::rows::{decode_batch, DecodedRow, RowEncoder, Stamp};
use crate::store::{check_namespace, ArchiveError, ArchiveStore, Result};
use crate::{value_counts, wal};

pub(crate) fn id_text(id: &Value) -> Result<String> {
    if let Some(id) = id.as_str() {
        Ok(id.to_owned())
    } else if let Some(id) = id.as_u64() {
        Ok(id.to_string())
    } else {
        Err(ArchiveError::Invalid("WAL row has an invalid id".into()))
    }
}

fn json_error(error: serde_json::Error) -> ArchiveError {
    ArchiveError::Corrupt(format!("compaction JSON: {error}"))
}

/// The WAL payload remains in its encoded form. Walk array elements by byte
/// offset, and transpose column-form writes one row at a time.
struct RawArray<'a>(&'a str);

impl<'a> RawArray<'a> {
    fn new(raw: &'a RawValue) -> Option<Self> {
        raw.get().strip_prefix('[').map(Self)
    }

    fn next(&mut self) -> Result<Option<Value>> {
        let rest = self.0.trim_start();
        if rest == "]" {
            return Ok(None);
        }
        let mut values = serde_json::Deserializer::from_str(rest).into_iter::<Value>();
        let value = values.next().transpose().map_err(json_error)?;
        let remaining = rest[values.byte_offset()..].trim_start();
        self.0 = remaining.strip_prefix(',').unwrap_or(remaining);
        Ok(value)
    }
}

fn for_each_row(
    body: &BTreeMap<String, &RawValue>,
    row_key: &str,
    column_key: &str,
    mut visit: impl FnMut(Map<String, Value>) -> Result<()>,
) -> Result<()> {
    if let Some(mut rows) = body.get(row_key).and_then(|raw| RawArray::new(raw)) {
        while let Some(row) = rows.next()? {
            let Value::Object(row) = row else {
                return Err(ArchiveError::Invalid(format!(
                    "{row_key} entries must be objects"
                )));
            };
            visit(row)?;
        }
    }
    if let Some(raw) = body
        .get(column_key)
        .filter(|raw| raw.get().starts_with('{'))
    {
        let columns: BTreeMap<String, &RawValue> =
            serde_json::from_str(raw.get()).map_err(json_error)?;
        let mut columns = columns
            .into_iter()
            .map(|(name, raw)| {
                let array = RawArray::new(raw).ok_or_else(|| {
                    ArchiveError::Invalid(format!("{column_key}.{name} length mismatch"))
                })?;
                Ok((name, array))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let mut ids = columns
            .remove("id")
            .ok_or_else(|| ArchiveError::Invalid(format!("{column_key} requires an id column")))?;
        while let Some(id) = ids.next()? {
            let mut row = Map::new();
            row.insert("id".into(), id);
            for (name, array) in &mut columns {
                let value = array.next()?.ok_or_else(|| {
                    ArchiveError::Invalid(format!("{column_key}.{name} length mismatch"))
                })?;
                row.insert(name.clone(), value);
            }
            visit(row)?;
        }
        for (name, mut array) in columns {
            if array.next()?.is_some() {
                return Err(ArchiveError::Invalid(format!(
                    "{column_key}.{name} length mismatch"
                )));
            }
        }
    }
    Ok(())
}

#[derive(Clone, Deserialize, Serialize)]
pub(crate) enum Mutation {
    Base(DecodedRow),
    Patch(DecodedRow),
    Upsert(DecodedRow),
    Delete,
}

fn push(spill: &mut Spill, id: String, mutation: Mutation) -> Result<()> {
    spill.push(id, crate::spill_codec::encode(&mutation)?)
}

/// Where the mutations of a WAL segment go: the compaction spill, or an
/// in-memory overlay for a cold read.
pub(crate) type Sink<'a> = dyn FnMut(String, Mutation) -> Result<()> + 'a;

pub(crate) fn spill_segment(
    spill: &mut Sink<'_>,
    payload: &[u8],
    seq: i64,
    ts_micros: i64,
) -> Result<()> {
    // A null or non-object historical payload has no row mutations.
    let raw: &RawValue = serde_json::from_slice(payload).map_err(json_error)?;
    if !raw.get().starts_with('{') {
        return Ok(());
    }
    let body: BTreeMap<String, &RawValue> = serde_json::from_str(raw.get()).map_err(json_error)?;
    let embed = body
        .get(vectorstore_core::turbopuffer::EMBEDDING_PROFILES_KEY)
        .filter(|raw| raw.get() != "null")
        .map(|raw| serde_json::from_str(raw.get()).map(|value| manifest::profile_set_id(&value)))
        .transpose()
        .map_err(json_error)?;
    for_each_row(&body, "patch_rows", "patch_columns", |row| {
        let id = id_text(row.get("id").unwrap_or(&Value::Null))?;
        spill(
            id,
            Mutation::Patch(DecodedRow {
                row,
                seq,
                ts_micros,
                embed: None,
            }),
        )
    })?;
    for_each_row(&body, "upsert_rows", "upsert_columns", |row| {
        let id = id_text(row.get("id").unwrap_or(&Value::Null))?;
        spill(
            id,
            Mutation::Upsert(DecodedRow {
                row,
                seq,
                ts_micros,
                embed: embed.clone(),
            }),
        )
    })?;
    if let Some(mut deletes) = body.get("deletes").and_then(|raw| RawArray::new(raw)) {
        while let Some(id) = deletes.next()? {
            spill(id_text(&id)?, Mutation::Delete)?;
        }
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct Winner {
    pub(crate) row: Option<DecodedRow>,
    pub(crate) patched_seq: Option<i64>,
}

impl Winner {
    pub(crate) fn apply(&mut self, mutation: Mutation) {
        match mutation {
            Mutation::Base(row) => self.row = Some(row),
            Mutation::Patch(patch) => {
                // Patches run before upserts. The first patch that sees a
                // pre-existing row wins over both later patches and upserts.
                if let Some(row) = self
                    .row
                    .as_mut()
                    .filter(|_| self.patched_seq != Some(patch.seq))
                {
                    row.row.extend(patch.row);
                    row.seq = patch.seq;
                    row.ts_micros = patch.ts_micros;
                    self.patched_seq = Some(patch.seq);
                }
            }
            Mutation::Upsert(row) => {
                if self.patched_seq != Some(row.seq) {
                    self.row = Some(row);
                }
            }
            Mutation::Delete => self.row = None,
        }
    }
}

/// Compaction settings. The defaults suit the gateway; tests shrink them.
#[derive(Clone, Debug)]
pub struct CompactOptions {
    /// Memory held by each external sort before it spills a run to disk.
    pub spill_budget: usize,
    /// Cluster a vector namespace by IVF centroid and write `centroids.bin`.
    /// `LAYER_ARCHIVE_COLD_CLUSTER=off` turns it off.
    pub cluster: bool,
    /// Centroid count. `None` is `clamp(round(sqrt(rows)), 1, 4096)`;
    /// `LAYER_ARCHIVE_NLIST` overrides it.
    pub nlist: Option<usize>,
    pub kmeans_iterations: usize,
    pub threads: usize,
    pub sizing: Sizing,
}

impl Default for CompactOptions {
    fn default() -> Self {
        let env = |name: &str| std::env::var(name).ok();
        Self {
            spill_budget: 32 * 1024 * 1024,
            cluster: !matches!(
                env("LAYER_ARCHIVE_COLD_CLUSTER").as_deref(),
                Some("off" | "false" | "0")
            ),
            nlist: env("LAYER_ARCHIVE_NLIST").and_then(|value| value.parse().ok()),
            kmeans_iterations: 10,
            threads: centroids::default_threads(),
            sizing: Sizing {
                target_file_bytes: 64 * 1024 * 1024,
                ..Sizing::default()
            },
        }
    }
}

/// A data file as uploaded, with the cluster directory of its row groups.
struct Uploaded {
    file: TableFile,
    key: String,
    footer: Vec<u8>,
    size: u64,
    /// `(centroid, row_group, rows, start, len)`
    groups: Vec<GroupCoordinates>,
    /// Per-group max distance from centroid to any vector, parallel to `groups`.
    group_bounds: Vec<f32>,
}

/// Map each row group of a finished file to the one cluster it holds. A
/// cluster boundary always closes the row group, so a group never straddles.
/// `(centroid, row_group, rows, start, len)`
type GroupCoordinates = (u32, u32, u32, u64, u64);

fn cluster_groups(footer: &[u8], runs: &[(u32, u64)]) -> Result<Vec<GroupCoordinates>> {
    let metadata = ParquetMetaDataReader::decode_metadata(footer)
        .map_err(|error| ArchiveError::Corrupt(format!("parquet footer: {error}")))?;
    let mut out = Vec::new();
    let (mut run, mut run_end, mut first) = (0_usize, runs.first().map_or(0, |r| r.1), 0_u64);
    for (index, group) in metadata.row_groups().iter().enumerate() {
        let rows = group.num_rows() as u64;
        while first >= run_end && run + 1 < runs.len() {
            run += 1;
            run_end += runs[run].1;
        }
        if first + rows > run_end {
            return Err(ArchiveError::Corrupt(
                "a row group straddles two vector clusters".into(),
            ));
        }
        let start = group
            .columns()
            .iter()
            .map(|c| c.byte_range().0)
            .min()
            .unwrap_or(0);
        let end = group
            .columns()
            .iter()
            .map(|c| c.byte_range().0 + c.byte_range().1)
            .max()
            .unwrap_or(0);
        out.push((
            runs[run].0,
            index as u32,
            rows as u32,
            start,
            end.saturating_sub(start),
        ));
        first += rows;
    }
    Ok(out)
}

async fn upload(
    store: &ArchiveStore,
    table: &TableRef,
    writer: DataFileWriter,
    runs: &[(u32, u64)],
    group_bounds: Vec<f32>,
) -> Result<Uploaded> {
    let (bytes, record_count) = writer.finish()?;
    let file_size = bytes.len() as i64;
    let path = format!("data/{}.parquet", uuid::Uuid::new_v4());
    let (footer, groups) = if runs.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        let footer = centroids::footer_of(&bytes)?;
        let groups = cluster_groups(&footer, runs)?;
        (footer, groups)
    };
    let key = table.key(&path);
    if !store.create(&key, bytes).await? {
        return Err(ArchiveError::Conflict(format!("{path} already exists")));
    }
    Ok(Uploaded {
        file: TableFile {
            content: FileContent::Data,
            path: table.uri(&path),
            record_count,
            file_size,
        },
        key,
        footer,
        size: file_size as u64,
        groups,
        group_bounds,
    })
}

/// `f32::max` returns the non-NaN argument, hiding non-finite radii.
/// This helper propagates NaN so query-time falls back to unpruned.
fn nan_max(a: f32, b: f32) -> f32 {
    if a.is_nan() || b.is_nan() {
        f32::NAN
    } else {
        a.max(b)
    }
}

/// The sorted live rows become data files. With centroids the rows arrive
/// in `(centroid, id)` order and every cluster starts a new row group.
struct Output<'a> {
    store: &'a ArchiveStore,
    table: &'a TableRef,
    schema: &'a crate::schema::NamespaceSchema,
    sizing: Sizing,
    writer: DataFileWriter,
    encoder: RowEncoder,
    files: Vec<Uploaded>,
    runs: Vec<(u32, u64)>,
    last_cluster: Option<u32>,
    rows: u64,
    /// Max radius of rows already committed to the current parquet row group.
    /// `None` when no rows have been written since the last roll/end_group.
    rg_max_radius: Option<f32>,
    /// Max radius of rows in the encoder buffer (not yet written to parquet).
    batch_max_radius: f32,
    group_bounds: Vec<f32>,
}

impl<'a> Output<'a> {
    fn new(
        store: &'a ArchiveStore,
        table: &'a TableRef,
        schema: &'a crate::schema::NamespaceSchema,
        sizing: Sizing,
    ) -> Result<Self> {
        Ok(Self {
            store,
            table,
            schema,
            sizing,
            writer: DataFileWriter::new(schema, sizing)?,
            encoder: RowEncoder::new(schema)?,
            files: Vec::new(),
            runs: Vec::new(),
            last_cluster: None,
            rows: 0,
            rg_max_radius: None,
            batch_max_radius: 0.0,
            group_bounds: Vec::new(),
        })
    }

    fn write_batch(&mut self) -> Result<()> {
        let bytes = self.encoder.buffered_bytes();
        let batch = self.encoder.finish()?;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let flushed = self.writer.write(&batch, bytes)?;
        if flushed {
            // The previous row group was auto-closed before writing this batch.
            if let Some(rg_max) = self.rg_max_radius {
                self.group_bounds.push(rg_max);
            }
            self.rg_max_radius = Some(self.batch_max_radius);
        } else {
            self.rg_max_radius = Some(match self.rg_max_radius {
                Some(r) => nan_max(r, self.batch_max_radius),
                None => self.batch_max_radius,
            });
        }
        self.batch_max_radius = 0.0;
        Ok(())
    }

    async fn roll(&mut self) -> Result<()> {
        let writer = std::mem::replace(
            &mut self.writer,
            DataFileWriter::new(self.schema, self.sizing)?,
        );
        let runs = std::mem::take(&mut self.runs);
        let group_bounds = std::mem::take(&mut self.group_bounds);
        let uploaded = upload(self.store, self.table, writer, &runs, group_bounds).await?;
        self.files.push(uploaded);
        Ok(())
    }

    async fn add(
        &mut self,
        id: &str,
        mut row: DecodedRow,
        cluster: Option<u32>,
        radius: f32,
    ) -> Result<()> {
        if let Some(cluster) = cluster {
            if self.last_cluster.is_some_and(|last| last != cluster) {
                // Flush remaining encoder buffer for the old cluster.
                self.write_batch()?;
                // Push bounds for the row group that held the old cluster's tail,
                // but only if data was actually written to it.
                if let Some(rg_max) = self.rg_max_radius {
                    self.group_bounds.push(rg_max);
                }
                self.rg_max_radius = None;
                self.batch_max_radius = 0.0;
                self.writer.end_group()?;
                if self.writer.is_full() {
                    self.roll().await?;
                }
            }
            self.last_cluster = Some(cluster);
            self.batch_max_radius = nan_max(self.batch_max_radius, radius);
            match self.runs.last_mut() {
                Some((last, rows)) if *last == cluster => *rows += 1,
                _ => self.runs.push((cluster, 1)),
            }
        }
        self.rows += 1;
        row.row.retain(|_, value| !value.is_null());
        self.encoder.push(
            id,
            &row.row,
            Stamp {
                seq: row.seq,
                ts_micros: row.ts_micros,
                embed: row.embed.as_deref(),
            },
        )?;
        if self.encoder.buffered_bytes()
            >= (self.sizing.max_row_group_bytes / 4).clamp(1, 8 * 1024 * 1024)
        {
            self.write_batch()?;
            if self.writer.is_full() {
                // Mid-cluster file roll: push bounds for the still-open row
                // group before finishing this file.
                if let Some(rg_max) = self.rg_max_radius {
                    self.group_bounds.push(rg_max);
                }
                self.rg_max_radius = None;
                self.batch_max_radius = 0.0;
                self.roll().await?;
            }
        }
        Ok(())
    }

    async fn finish(&mut self) -> Result<()> {
        self.write_batch()?;
        if self.last_cluster.is_some() {
            if let Some(rg_max) = self.rg_max_radius {
                self.group_bounds.push(rg_max);
            }
            self.rg_max_radius = None;
        }
        if self.writer.rows() > 0 {
            self.roll().await?;
        }
        Ok(())
    }
}

/// Counts and samples vectors as mutations are spilled, so centroids train
/// without a second pass and without holding the corpus.
struct Ingest {
    spill: Spill,
    sampler: Option<Sampler>,
}

struct Sampler {
    column: String,
    reservoir: centroids::Reservoir,
}

pub(crate) fn vector_of(row: &Map<String, Value>, column: &str, dims: usize) -> Option<Vec<f32>> {
    let values = row.get(column)?.as_array()?;
    if values.len() != dims {
        return None;
    }
    values
        .iter()
        .map(|v| v.as_f64().map(|f| f as f32))
        .collect()
}

impl Ingest {
    fn push(&mut self, id: String, mutation: Mutation) -> Result<()> {
        if let (Some(sampler), Mutation::Base(row) | Mutation::Upsert(row)) =
            (&mut self.sampler, &mutation)
        {
            let dims = sampler.reservoir.dims();
            if let Some(vector) = vector_of(&row.row, &sampler.column, dims) {
                sampler.reservoir.push(&vector);
            }
        }
        push(&mut self.spill, id, mutation)
    }
}

fn clustered_key(cluster: u32, id: &str) -> String {
    format!("{cluster:010}|{id}")
}

/// A live row waiting for its centroid. The vector is held beside the row,
/// not in it, and spilled as raw floats.
fn encode_clustered(mut row: DecodedRow, column: &str, vector: Option<&[f32]>) -> Result<Vec<u8>> {
    row.row.remove(column);
    let json = serde_json::to_vec(&row).map_err(json_error)?;
    let vector = vector.unwrap_or(&[]);
    let mut out = Vec::with_capacity(8 + vector.len() * 4 + json.len());
    out.extend_from_slice(&(vector.len() as u32).to_le_bytes());
    for byte in 0..4 {
        for value in vector {
            out.push(value.to_le_bytes()[byte]);
        }
    }
    out.extend_from_slice(&json);
    Ok(out)
}

fn decode_clustered(payload: &[u8], column: &str) -> Result<DecodedRow> {
    let corrupt = || ArchiveError::Corrupt("clustered spill record is truncated".into());
    let len = u32::from_le_bytes(payload.get(..4).ok_or_else(corrupt)?.try_into().unwrap());
    let end = 4 + len as usize * 4;
    let floats = payload.get(4..end).ok_or_else(corrupt)?;
    let mut row: DecodedRow = serde_json::from_slice(&payload[end..]).map_err(json_error)?;
    if len > 0 {
        let n = len as usize;
        let vector = (0..n)
            .map(|i| {
                Value::from(f32::from_le_bytes([
                    floats[i],
                    floats[n + i],
                    floats[2 * n + i],
                    floats[3 * n + i],
                ]) as f64)
            })
            .collect();
        row.row.insert(column.to_string(), Value::Array(vector));
    }
    Ok(row)
}

/// The namespace's vector column that cold queries use: `vector`, else the
/// first one, when its metric is one we can score.
fn primary_vector(
    schema: &crate::schema::NamespaceSchema,
) -> Option<(String, usize, centroids::Metric)> {
    let (name, spec) = schema
        .vectors
        .get_key_value("vector")
        .or_else(|| schema.vectors.iter().next())?;
    Some((
        name.clone(),
        spec.dimensions as usize,
        centroids::Metric::parse(&spec.metric)?,
    ))
}

/// Incremental reads use the committed watermark. Decoded rows are sorted
/// through a scoped local spill before rewriting the live data files. A
/// vector namespace is also clustered by centroid, see [`CompactOptions`].
pub async fn compact(store: &ArchiveStore, namespace: &str) -> Result<TableBlock> {
    compact_with_options(store, namespace, &CompactOptions::default()).await
}

pub async fn compact_with_options(
    store: &ArchiveStore,
    namespace: &str,
    options: &CompactOptions,
) -> Result<TableBlock> {
    check_namespace(namespace)?;
    let manifest = repair_manifest(store, namespace)
        .await?
        .filter(|manifest| manifest.deleted_at.is_none())
        .ok_or_else(|| ArchiveError::NotFound(format!("no archive for {namespace:?}")))?;
    let table = TableRef::new(store, namespace, &manifest.incarnation);
    let base = match &manifest.table {
        Some(block) => Some(iceberg::load_version(store, &table, block.metadata_version).await?),
        None => None,
    };
    let watermark = manifest
        .table
        .as_ref()
        .map_or(0, |block| block.compacted_seq);
    let segments = wal::segments_after(store, &manifest, watermark).await?;
    let end = match segments.last() {
        Some(segment) => segment.sequence,
        None if base
            .as_ref()
            .is_some_and(|state| state.summary(value_counts::SUMMARY).is_none()) =>
        {
            // Rewrite a legacy snapshot even when its WAL is already compacted.
            watermark
        }
        None => {
            return manifest
                .table
                .ok_or_else(|| ArchiveError::NotFound("no committed WAL".into()))
        }
    };
    let vector = options
        .cluster
        .then(|| primary_vector(&manifest.schema))
        .flatten();
    let mut ingest = Ingest {
        spill: Spill::new(options.spill_budget)?,
        sampler: vector.as_ref().map(|(column, dims, _)| Sampler {
            column: column.clone(),
            reservoir: match options.nlist {
                Some(nlist) => {
                    centroids::Reservoir::new(*dims, centroids::sample_size(nlist, u64::MAX))
                }
                None => centroids::Reservoir::adaptive(*dims),
            },
        }),
    };
    if let Some(state) = &base {
        let files = iceberg::live_files(store, &table, state).await?;
        let mut deletes: HashMap<String, Vec<i64>> = HashMap::new();
        for file in files
            .iter()
            .filter(|f| f.content == FileContent::PositionDeletes)
        {
            let bytes = Bytes::from(store.require(&table.key_of(&file.path)?).await?);
            read_position_deletes(&bytes, &mut deletes)?;
        }
        for file in files.iter().filter(|f| f.content == FileContent::Data) {
            let bytes = Bytes::from(store.require(&table.key_of(&file.path)?).await?);
            let mut positions = deletes.remove(&file.path).unwrap_or_default();
            positions.sort_unstable();
            for group in row_groups(&bytes)? {
                let mut position = group.first_row;
                for batch in read_row_group(&bytes, group.index, 1024)? {
                    for row in decode_batch(&manifest.schema, &batch?)? {
                        if positions.binary_search(&position).is_err() {
                            ingest.push(id_text(&row.row["id"])?, Mutation::Base(row))?;
                        }
                        position += 1;
                    }
                }
            }
        }
    }
    let now = chrono::Utc::now();
    for segment in segments {
        let (payload, _) = wal::read_payload(store, &manifest, &segment).await?;
        spill_segment(
            &mut |id, mutation| ingest.push(id, mutation),
            &payload,
            segment.sequence,
            now.timestamp_micros(),
        )?;
    }
    let Ingest { mut spill, sampler } = ingest;

    // Train on the bounded sample. `seen` counts every vector written or
    // upserted, an upper bound on the live rows.
    let train_start = std::time::Instant::now();
    let model = match (&vector, sampler) {
        (Some((_, dims, metric)), Some(sampler)) if !sampler.reservoir.is_empty() => {
            let seen = sampler.reservoir.seen();
            let nlist = options
                .nlist
                .unwrap_or_else(|| centroids::default_nlist(seen))
                .max(1);
            Some(centroids::train(
                sampler.reservoir.into_flat(),
                *dims,
                nlist,
                *metric,
                options.kmeans_iterations,
                options.threads,
            )?)
        }
        _ => None,
    };
    let train_ms = train_start.elapsed().as_millis() as u64;

    let mut counts = value_counts::Builder::new(&manifest.schema);
    let mut bm25 = crate::bm25_sidecar::Builder::new(&manifest.schema, options.spill_budget)?;
    let bm25_key = table.key(&format!("bm25/{}", uuid::Uuid::new_v4()));
    let mut output = Output::new(store, &table, &manifest.schema, options.sizing)?;
    {
        let mut merge = spill.finish()?;
        let mut next = merge.next()?;
        let mut clustered = match (&model, &vector) {
            (Some(_), Some((column, _, _))) => Some((
                Spill::new(options.spill_budget)?,
                column.clone(),
                Vec::<(String, DecodedRow, Option<Vec<f32>>)>::new(),
            )),
            _ => None,
        };
        while let Some((id, payload)) = next.take() {
            let mut winner = Winner::default();
            winner.apply(crate::spill_codec::decode(&payload)?);
            next = merge.next()?;
            while next.as_ref().is_some_and(|(candidate, _)| candidate == &id) {
                let (_, payload) = next.take().expect("same ID was just checked");
                winner.apply(crate::spill_codec::decode(&payload)?);
                next = merge.next()?;
            }
            let Some(row) = winner.row else { continue };
            counts.add(&id, &row.row);
            if let Some(builder) = &mut bm25 {
                builder.add(store, &bm25_key, &id, &row.row).await?;
            }
            match (&mut clustered, &model, &vector) {
                (Some((spill2, column, pending)), Some(model), Some((_, dims, _))) => {
                    let vector = vector_of(&row.row, column, *dims);
                    pending.push((id, row, vector));
                    if pending.len() >= 512 {
                        flush_pending(spill2, column, model, pending, options.threads)?;
                    }
                }
                _ => output.add(&id, row, None, 0.0).await?,
            }
        }
        drop(merge);
        if let (Some((mut spill2, column, mut pending)), Some(model)) = (clustered, &model) {
            flush_pending(&mut spill2, &column, model, &mut pending, options.threads)?;
            let mut merge = spill2.finish()?;
            while let Some((key, payload)) = merge.next()? {
                let cluster: u32 = key[..10].parse().expect("clustered key");
                let row = decode_clustered(&payload, &column)?;
                let id = id_text(&row.row["id"])?;
                let radius = match vector.as_ref() {
                    Some((col, dims, _)) if cluster != centroids::UNCLUSTERED => {
                        vector_of(&row.row, col, *dims)
                            .map(|v| model.radius_dist(cluster as usize, &v))
                            .unwrap_or(0.0)
                    }
                    _ => 0.0,
                };
                output.add(&id, row, Some(cluster), radius).await?;
            }
        }
    }
    drop(spill);
    output.finish().await?;
    let row_count = output.rows;
    let logical_bytes = output.encoder.logical_bytes();
    let uploaded = std::mem::take(&mut output.files);
    let files: Vec<TableFile> = uploaded.iter().map(|u| u.file.clone()).collect();
    let mut properties = manifest.schema.vector_properties();
    properties.insert(iceberg::PROPERTY_NAMESPACE.into(), namespace.to_string());
    properties.insert(
        iceberg::PROPERTY_MANIFEST_FORMAT.into(),
        manifest::FORMAT_VERSION.to_string(),
    );
    let mut summary = BTreeMap::from([
        (iceberg::SUMMARY_COMPACTED_SEQ.into(), end.to_string()),
        (iceberg::SUMMARY_ROWS.into(), row_count.to_string()),
        (
            iceberg::SUMMARY_LOGICAL_BYTES.into(),
            logical_bytes.to_string(),
        ),
    ]);
    summary.insert(value_counts::SUMMARY.into(), counts.finish(row_count)?);
    if let Some(builder) = bm25 {
        let reference = builder.finish(store, &bm25_key).await?;
        summary.insert(crate::bm25_sidecar::SUMMARY.into(), reference.to_string());
    }
    let state = iceberg::commit(
        store,
        &table,
        base.as_ref(),
        &manifest.schema,
        Commit {
            operation: Operation::Replace,
            data_files: files,
            delete_files: Vec::new(),
            summary,
            properties,
            timestamp_ms: now.timestamp_millis(),
        },
    )
    .await?;
    // The derived sidecar, named by the snapshot it describes. A crash
    // before the manifest points at it leaves a table cold queries skip.
    let mut sidecar_ref = None;
    if let (Some(model), Some((column, _, _))) = (model, vector) {
        let snapshot_id = state.current_snapshot_id().unwrap_or(-1);
        let nlist = model.nlist;
        let mut file_entries = Vec::new();
        let mut groups = Vec::new();
        let mut bounds = Vec::new();
        for (index, file) in uploaded.iter().enumerate() {
            file_entries.push(centroids::FileEntry {
                key: file.key.clone(),
                size: file.size,
                footer: file.footer.clone(),
            });
            if file.group_bounds.len() != file.groups.len() {
                return Err(ArchiveError::Corrupt(format!(
                    "group_bounds length {} does not match groups length {}",
                    file.group_bounds.len(),
                    file.groups.len(),
                )));
            }
            for (gi, &(centroid, row_group, rows, start, len)) in file.groups.iter().enumerate() {
                groups.push(centroids::GroupEntry {
                    centroid,
                    file: index as u32,
                    row_group,
                    rows,
                    start,
                    len,
                });
                bounds.push(file.group_bounds[gi]);
            }
        }
        let sidecar = centroids::Sidecar::with_bounds(
            column,
            row_count,
            snapshot_id,
            file_entries,
            groups,
            model,
            Some(bounds),
        );
        let bytes = sidecar.encode();
        let relative = format!("centroids/{snapshot_id}.bin");
        let size = bytes.len();
        store.put(&table.key(&relative), bytes).await?;
        tracing::info!(%namespace, nlist, rows = row_count, files = uploaded.len(), train_ms,
            sidecar_bytes = size, "clustered compaction wrote centroids.bin");
        sidecar_ref = Some(serde_json::json!({
            "key": table.key(&relative),
            "snapshotId": snapshot_id,
            "nlist": nlist,
            "rows": row_count,
            "bytes": size,
            "dims": sidecar.dims,
            "metric": sidecar.centroids.metric.name(),
            "column": sidecar.column,
        }));
    }
    let block = table_block(&state);
    let repaired = repair_manifest(store, namespace).await?;
    if !repaired.is_some_and(|m| m.incarnation == manifest.incarnation && m.deleted_at.is_none()) {
        return Err(ArchiveError::Conflict(format!(
            "{namespace:?} changed incarnation during compaction"
        )));
    }
    // Point the manifest at the sidecar, or drop a stale pointer.
    let incarnation = manifest.incarnation.clone();
    let updated = manifest::update(store, namespace, |current| {
        if current.incarnation != incarnation {
            return Ok(());
        }
        if let Some(table_block) = current
            .table
            .as_mut()
            .filter(|t| t.snapshot_id == block.snapshot_id)
        {
            match &sidecar_ref {
                Some(reference) => {
                    table_block
                        .extra
                        .insert("centroids".into(), reference.clone());
                }
                None => {
                    table_block.extra.remove("centroids");
                }
            }
        }
        Ok(())
    })
    .await?;
    Ok(updated.table.unwrap_or(block))
}

/// Assign the pending winners their centroids and spill them in cluster order.
fn flush_pending(
    spill: &mut Spill,
    column: &str,
    model: &centroids::Centroids,
    pending: &mut Vec<(String, DecodedRow, Option<Vec<f32>>)>,
    threads: usize,
) -> Result<()> {
    let mut flat = Vec::with_capacity(pending.len() * model.dims);
    for vector in pending.iter().filter_map(|(_, _, vector)| vector.as_ref()) {
        flat.extend_from_slice(vector);
    }
    let mut assigned = model.assign_many(&flat, threads).into_iter();
    for (id, row, vector) in pending.drain(..) {
        let cluster = match vector {
            Some(_) => assigned.next().expect("one centroid per vector"),
            None => centroids::UNCLUSTERED,
        };
        let payload = encode_clustered(row, column, vector.as_deref())?;
        spill.push(clustered_key(cluster, &id), payload)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;
    use vectorstore_core::s3::MockS3Client;

    use super::*;
    use crate::files::write_position_deletes;

    const NS: &str = "docs";
    const COUNT: usize = 3_000;

    /// Row order is part of this test's expectations, so it opts out of
    /// clustering; the clustered layout has its own tests.
    fn opts(spill_budget: usize) -> CompactOptions {
        CompactOptions {
            spill_budget,
            cluster: false,
            ..CompactOptions::default()
        }
    }

    fn id(index: usize) -> String {
        format!("doc-{index:05}")
    }

    fn vector(index: usize) -> Value {
        json!([index as f32 * 0.03125, -2.0, 3.125, 4.5])
    }

    fn base_row(index: usize) -> Value {
        json!({"id": id(index), "vector": vector(index), "label": "base", "rank": index})
    }

    async fn snapshot(store: &ArchiveStore) -> (manifest::Manifest, TableRef, iceberg::TableState) {
        let manifest = manifest::read(store, NS).await.unwrap().unwrap().manifest;
        let table = TableRef::new(store, NS, &manifest.incarnation);
        let state = iceberg::load(store, &table).await.unwrap().unwrap();
        (manifest, table, state)
    }

    #[tokio::test]
    async fn compaction_coalesces_a_legacy_snapshot_without_new_wal() {
        use crate::cold_query::{cold_filtered_count, ColdOptions};

        let store = ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://bucket/coalesce");
        let rows = (0..COUNT).map(base_row).collect::<Vec<_>>();
        wal::append(&store, NS, &json!({"upsert_rows": rows}))
            .await
            .unwrap();
        let mut options = opts(8 * 1024);
        options.sizing = Sizing {
            target_file_bytes: 1024,
            max_row_group_bytes: 2048,
        };
        let first = compact_with_options(&store, NS, &options).await.unwrap();
        let (manifest, table, state) = snapshot(&store).await;
        let small_files = iceberg::live_files(&store, &table, &state).await.unwrap();
        assert!(small_files.len() > 10, "{}", small_files.len());

        // A legacy Iceberg snapshot with small files and no value counts.
        let legacy = iceberg::commit(
            &store,
            &table,
            Some(&state),
            &manifest.schema,
            Commit {
                operation: Operation::Replace,
                data_files: small_files,
                delete_files: Vec::new(),
                summary: [(iceberg::SUMMARY_COMPACTED_SEQ.into(), "1".into())].into(),
                properties: BTreeMap::new(),
                timestamp_ms: chrono::Utc::now().timestamp_millis(),
            },
        )
        .await
        .unwrap();
        let previous = repair_manifest(&store, NS).await.unwrap().unwrap();
        assert!(!previous
            .table
            .unwrap()
            .extra
            .contains_key(value_counts::EXTRA));
        manifest::update(&store, NS, |manifest| {
            manifest
                .table
                .as_mut()
                .unwrap()
                .extra
                .insert("futureField".into(), json!(42));
            Ok(())
        })
        .await
        .unwrap();

        options.sizing = Sizing {
            target_file_bytes: 64 * 1024,
            max_row_group_bytes: 16 * 1024,
        };
        let result = compact_with_options(&store, NS, &options).await.unwrap();
        assert_eq!(result.row_count, COUNT as u64);
        assert_eq!(result.compacted_seq, first.compacted_seq);
        let (manifest, table, state) = snapshot(&store).await;
        assert_eq!(state.metadata["format-version"], 2);
        assert_eq!(
            state.current_snapshot().unwrap()["parent-snapshot-id"].as_i64(),
            legacy.current_snapshot_id()
        );
        let coalesced = iceberg::live_files(&store, &table, &state).await.unwrap();
        assert!((1..=2).contains(&coalesced.len()), "{}", coalesced.len());
        let target = options.sizing.target_file_bytes as i64;
        for file in &coalesced {
            assert!(
                file.file_size <= target * 2,
                "coalesced file has {} bytes for a {target}-byte target",
                file.file_size,
            );
            let bytes = Bytes::from(
                store
                    .require(&table.key_of(&file.path).unwrap())
                    .await
                    .unwrap(),
            );
            let groups = row_groups(&bytes).unwrap();
            assert!(groups.iter().all(|group| {
                group.uncompressed_bytes < 2 * options.sizing.max_row_group_bytes as i64
            }));
        }

        let table_block = manifest.table.as_ref().unwrap();
        let expected = table_block.extra[value_counts::EXTRA].clone();
        assert_eq!(table_block.extra["futureField"], 42);
        assert_eq!(serde_json::to_value(&manifest).unwrap()["formatVersion"], 1);
        // Recover a missing summary at the same metadata version.
        manifest::update(&store, NS, |manifest| {
            manifest
                .table
                .as_mut()
                .unwrap()
                .extra
                .remove(value_counts::EXTRA);
            Ok(())
        })
        .await
        .unwrap();
        let repaired = repair_manifest(&store, NS).await.unwrap().unwrap();
        assert_eq!(
            repaired.table.as_ref().unwrap().extra[value_counts::EXTRA],
            expected
        );
        assert_eq!(repaired.table.as_ref().unwrap().extra["futureField"], 42);
        assert_eq!(
            compact_with_options(&store, NS, &options).await.unwrap(),
            result
        );

        for (filter, expected, scanned) in [
            (json!(["label", "Eq", "base"]), COUNT as u64, false),
            (json!(["rank", "Gte", 123]), COUNT as u64 - 123, true),
        ] {
            let count = cold_filtered_count(&store, &repaired, &filter, &ColdOptions::default())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(count.count, expected);
            assert_eq!(count.stats.rows_scanned > 0, scanned);
        }
    }

    #[tokio::test]
    async fn compaction_merges_runs_and_replays_mutations_over_a_position_deleted_base() {
        let store = ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://bucket/archive");
        let profiles = json!({"vector": {"model": "test-model"}});
        let mut seed = json!({"upsert_rows": (0..COUNT).rev().map(base_row).collect::<Vec<_>>()});
        seed[vectorstore_core::turbopuffer::EMBEDDING_PROFILES_KEY] = profiles.clone();
        wal::append(&store, NS, &seed).await.unwrap();
        // A tiny budget forces more than one level of external merges.
        let first = compact_with_options(&store, NS, &opts(4096)).await.unwrap();
        assert_eq!(first.compacted_seq, 1);
        assert_eq!(first.row_count, COUNT as u64);

        let (manifest, table, state) = snapshot(&store).await;
        let files = iceberg::live_files(&store, &table, &state).await.unwrap();
        assert_eq!(files.len(), 1);
        let (bytes, records) = write_position_deletes(&[(files[0].path.clone(), 5)]).unwrap();
        let path = "data/position-deletes.parquet";
        let file_size = bytes.len() as i64;
        assert!(store.create(&table.key(path), bytes).await.unwrap());
        let first_write_ms = state
            .snapshot(state.current_snapshot_id().unwrap())
            .unwrap()["timestamp-ms"]
            .as_i64()
            .unwrap();
        iceberg::commit(
            &store,
            &table,
            Some(&state),
            &manifest.schema,
            Commit {
                operation: Operation::RowDelta,
                data_files: vec![],
                delete_files: vec![TableFile {
                    content: FileContent::PositionDeletes,
                    path: table.uri(path),
                    record_count: records,
                    file_size,
                }],
                summary: [(iceberg::SUMMARY_COMPACTED_SEQ.into(), "1".into())].into(),
                properties: BTreeMap::new(),
                timestamp_ms: first_write_ms,
            },
        )
        .await
        .unwrap();

        let repaired = repair_manifest(&store, NS).await.unwrap().unwrap();
        let count = crate::cold_query::cold_filtered_count(
            &store,
            &repaired,
            &json!(["label", "Eq", "base"]),
            &Default::default(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(count.count, COUNT as u64 - 1);

        wal::append(
            &store,
            NS,
            &json!({
                "upsert_rows": [
                    {"id": id(0), "label": "ignored upsert"},
                    {"id": id(1), "label": "overwritten"},
                    {"id": id(COUNT), "label": "absent at segment start"},
                ],
                "upsert_columns": {
                    "id": [id(1), id(2)], "label": ["column winner", "later deleted"],
                    "vector": [vector(19), vector(2)],
                },
                "patch_rows": [
                    {"id": id(0), "rank": 42, "label": "first patch"},
                    {"id": id(0), "rank": 13},
                    {"id": id(5), "label": "position deleted"},
                    {"id": id(COUNT), "label": "ignored patch"},
                ],
                "patch_columns": {
                    "id": [id(0), id(3)], "label": ["ignored patch", null],
                },
                "deletes": [id(4)],
            }),
        )
        .await
        .unwrap();
        wal::append(
            &store,
            NS,
            &json!({
                "patch_columns": {"id": [id(1), id(4)], "rank": [99, 123]},
                "deletes": [id(2)],
            }),
        )
        .await
        .unwrap();

        let result = compact_with_options(&store, NS, &opts(4096)).await.unwrap();
        assert_eq!(result.compacted_seq, 3);
        assert_eq!(result.metadata_version, 3);
        assert_eq!(result.row_count, COUNT as u64 - 3 + 1);
        let (manifest, table, state) = snapshot(&store).await;
        let compact_ms = state
            .snapshot(state.current_snapshot_id().unwrap())
            .unwrap()["timestamp-ms"]
            .as_i64()
            .unwrap();
        let files = iceberg::live_files(&store, &table, &state).await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].content, FileContent::Data);
        let file = Bytes::from(
            store
                .require(&table.key_of(&files[0].path).unwrap())
                .await
                .unwrap(),
        );
        let mut actual = Vec::new();
        for group in row_groups(&file).unwrap() {
            for batch in read_row_group(&file, group.index, 64).unwrap() {
                actual.extend(decode_batch(&manifest.schema, &batch.unwrap()).unwrap());
            }
        }

        let profiles_id = manifest::profile_set_id(&profiles);
        let mut reference = RowEncoder::new(&manifest.schema).unwrap();
        let mut expected = Vec::new();
        let mut base_us = None;
        let mut compact_us = None;
        for (index, actual) in (0..=COUNT)
            .filter(|index| ![2, 4, 5].contains(index))
            .zip(&actual)
        {
            let (row, seq, embed) = match index {
                0 => (
                    json!({"id": id(index), "label": "first patch", "rank": 42, "vector": vector(index)}),
                    2,
                    Some(profiles_id.as_str()),
                ),
                1 => (
                    json!({"id": id(index), "label": "column winner", "rank": 99, "vector": vector(19)}),
                    3,
                    None,
                ),
                3 => (
                    json!({"id": id(index), "rank": index, "vector": vector(index)}),
                    2,
                    Some(profiles_id.as_str()),
                ),
                COUNT => (
                    json!({"id": id(index), "label": "absent at segment start"}),
                    2,
                    None,
                ),
                _ => (base_row(index), 1, Some(profiles_id.as_str())),
            };
            let (milliseconds, micros) = if seq == 1 {
                (first_write_ms, &mut base_us)
            } else {
                (compact_ms, &mut compact_us)
            };
            assert_eq!(actual.ts_micros / 1000, milliseconds);
            assert_eq!(actual.ts_micros, *micros.get_or_insert(actual.ts_micros));
            let Value::Object(row) = row else {
                unreachable!()
            };
            reference
                .push(
                    &id(index),
                    &row,
                    Stamp {
                        seq,
                        ts_micros: actual.ts_micros,
                        embed,
                    },
                )
                .unwrap();
            expected.push(DecodedRow {
                row,
                seq,
                ts_micros: actual.ts_micros,
                embed: embed.map(str::to_owned),
            });
        }
        assert_eq!(actual.len() as u64, result.row_count);
        assert_eq!(actual, expected);
        assert_eq!(result.logical_bytes, reference.logical_bytes());

        // Simulate a crash after the metadata commit but before manifest repair.
        manifest::update(&store, NS, |manifest| {
            manifest.table = Some(first.clone());
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(compact(&store, NS).await.unwrap(), result);
    }
}
