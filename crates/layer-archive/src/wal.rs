//! Immutable write-ahead segments under `<namespace>/_wal/<incarnation>/`.
//!
//! The manifest CAS publishes the tail. Readers follow predecessor links,
//! so an object uploaded by a writer that lost the CAS is never replayed.

use std::io::{self, Write};
use std::sync::Arc;

use arrow_array::{Array, BinaryArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::manifest::{self, Manifest, Mode};
use crate::schema::{parse_declaration, IdType, NamespaceSchema};
use crate::store::{check_namespace, now_rfc3339, ArchiveError, ArchiveStore, Result};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SegmentRef {
    pub sequence: i64,
    pub name: String,
}

impl SegmentRef {
    fn key(&self, manifest: &Manifest) -> Result<String> {
        let Some((sequence, nonce)) = self
            .name
            .strip_suffix(".parquet")
            .and_then(|name| name.split_once('-'))
        else {
            return Err(corrupt("invalid WAL segment name"));
        };
        if sequence.parse::<i64>().ok() != Some(self.sequence)
            || self.sequence <= 0
            || uuid::Uuid::parse_str(nonce).is_err()
        {
            return Err(corrupt("invalid WAL segment coordinates"));
        }
        Ok(format!(
            "{}/_wal/{}/{}",
            manifest.namespace, manifest.incarnation, self.name
        ))
    }
}

fn corrupt(error: impl std::fmt::Display) -> ArchiveError {
    ArchiveError::Corrupt(format!("WAL: {error}"))
}

fn encode(body: &Value, previous: Option<&SegmentRef>) -> Result<Vec<u8>> {
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_dictionary_enabled(false)
        .set_statistics_enabled(parquet::file::properties::EnabledStatistics::None)
        .set_max_row_group_row_count(Some(8))
        .set_key_value_metadata(Some(vec![KeyValue::new(
            "hevlayer.wal.previous".to_string(),
            Some(serde_json::to_string(&previous).map_err(corrupt)?),
        )]))
        .build();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "wire_json",
        DataType::Binary,
        false,
    )]));
    let writer =
        ArrowWriter::try_new(Vec::new(), schema.clone(), Some(properties)).map_err(corrupt)?;
    let mut sink = PayloadWriter {
        writer,
        schema,
        chunk: Vec::with_capacity(1024 * 1024),
    };
    serde_json::to_writer(&mut sink, body).map_err(corrupt)?;
    sink.flush().map_err(corrupt)?;
    sink.writer.into_inner().map_err(corrupt)
}

struct PayloadWriter {
    writer: ArrowWriter<Vec<u8>>,
    schema: Arc<Schema>,
    chunk: Vec<u8>,
}

impl Write for PayloadWriter {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        let count = input.len().min(self.chunk.capacity() - self.chunk.len());
        self.chunk.extend_from_slice(&input[..count]);
        if self.chunk.len() == self.chunk.capacity() {
            self.flush()?;
        }
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.chunk.is_empty() {
            let batch = RecordBatch::try_new(
                self.schema.clone(),
                vec![Arc::new(BinaryArray::from_vec(vec![self.chunk.as_slice()]))],
            )
            .map_err(io::Error::other)?;
            self.writer.write(&batch).map_err(io::Error::other)?;
            self.chunk.clear();
        }
        Ok(())
    }
}

pub(crate) async fn segments_after(
    store: &ArchiveStore,
    manifest: &Manifest,
    watermark: i64,
) -> Result<Vec<SegmentRef>> {
    let mut segments = Vec::new();
    let mut next = manifest.wal.tail.clone();
    while let Some(segment) = next.filter(|segment| segment.sequence > watermark) {
        next = previous_segment(store, manifest, &segment).await?;
        segments.push(segment);
    }
    segments.reverse();
    Ok(segments)
}

async fn previous_segment(
    store: &ArchiveStore,
    manifest: &Manifest,
    segment: &SegmentRef,
) -> Result<Option<SegmentRef>> {
    let bytes = Bytes::from(store.require(&segment.key(manifest)?).await?);
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(corrupt)?;
    predecessor(&reader, segment)
}

fn predecessor(
    reader: &ParquetRecordBatchReaderBuilder<Bytes>,
    segment: &SegmentRef,
) -> Result<Option<SegmentRef>> {
    let previous: Option<SegmentRef> = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|entries| {
            entries
                .iter()
                .find(|entry| entry.key == "hevlayer.wal.previous")
        })
        .and_then(|entry| entry.value.as_deref())
        .ok_or_else(|| corrupt("missing predecessor metadata"))
        .and_then(|raw| serde_json::from_str(raw).map_err(corrupt))?;
    if previous
        .as_ref()
        .is_some_and(|link| link.sequence != segment.sequence - 1)
        || (previous.is_none() && segment.sequence != 1)
    {
        return Err(corrupt("noncontiguous predecessor"));
    }
    Ok(previous)
}

pub async fn read_segment(
    store: &ArchiveStore,
    manifest: &Manifest,
    segment: &SegmentRef,
) -> Result<(Value, u64)> {
    let (payload, size) = read_payload(store, manifest, segment).await?;
    Ok((serde_json::from_slice(&payload).map_err(corrupt)?, size))
}

pub(crate) async fn read_payload(
    store: &ArchiveStore,
    manifest: &Manifest,
    segment: &SegmentRef,
) -> Result<(Vec<u8>, u64)> {
    let bytes = Bytes::from(store.require(&segment.key(manifest)?).await?);
    let size = bytes.len() as u64;
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(corrupt)?;
    predecessor(&reader, segment)?;
    let mut payload = Vec::new();
    for batch in reader.with_batch_size(8).build().map_err(corrupt)? {
        let batch = batch.map_err(corrupt)?;
        let column = batch
            .column_by_name("wire_json")
            .and_then(|column| column.as_any().downcast_ref::<BinaryArray>())
            .ok_or_else(|| corrupt("missing binary payload"))?;
        for index in 0..column.len() {
            payload.extend_from_slice(column.value(index));
        }
    }
    Ok((payload, size))
}

fn evolve(schema: &mut NamespaceSchema, body: &Value) -> Result<()> {
    let metric = body["distance_metric"]
        .as_str()
        .or_else(|| schema.distance_metric())
        .unwrap_or("cosine_distance")
        .to_string();
    if let Some(declarations) = body["schema"].as_object() {
        for (name, declaration) in declarations
            .iter()
            .filter(|(name, _)| name.as_str() != "id")
        {
            schema.evolve(name, parse_declaration(name, declaration, Some(&metric))?)?;
        }
    }
    for field in ["upsert_rows", "patch_rows"] {
        if let Some(rows) = body[field].as_array() {
            for row in rows.iter().filter_map(Value::as_object) {
                schema.observe_row(row, Some(&metric))?;
            }
        }
    }
    for field in ["upsert_columns", "patch_columns"] {
        if let Some(columns) = body[field].as_object() {
            for (name, values) in columns.iter().filter(|(name, _)| name.as_str() != "id") {
                let Some(values) = values.as_array() else {
                    continue;
                };
                let Some(value) = values.iter().find(|value| !value.is_null()) else {
                    continue;
                };
                if !schema.attributes.contains_key(name) && !schema.vectors.contains_key(name) {
                    if let Some(declared) = crate::schema::infer(name, value, Some(&metric))? {
                        schema.evolve(name, declared)?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn initial_schema(body: &Value) -> Result<NamespaceSchema> {
    if body["schema"]["id"].is_null() {
        let id = ["upsert_rows", "patch_rows"]
            .iter()
            .find_map(|field| body[field].get(0)?.get("id"))
            .or_else(|| {
                ["upsert_columns", "patch_columns"]
                    .iter()
                    .find_map(|field| body[field]["id"].get(0))
            });
        if id.is_some_and(Value::is_u64) {
            return Ok(NamespaceSchema::new(IdType::U64));
        }
        return Ok(NamespaceSchema::new(IdType::String));
    }
    Ok(NamespaceSchema::from_wire(
        &body["schema"],
        body["distance_metric"].as_str(),
    )?)
}

/// Publish a normalized wire write. Filter mutations require resolved IDs
/// because replay must preserve the original ordering and affected rows.
pub async fn append(store: &ArchiveStore, namespace: &str, body: &Value) -> Result<SegmentRef> {
    check_namespace(namespace)?;
    if !body.is_object()
        || !body["delete_by_filter"].is_null()
        || !body["patch_by_filter"].is_null()
    {
        return Err(ArchiveError::Invalid(
            "WAL requires an object with explicit row mutations".into(),
        ));
    }
    for _ in 0..16 {
        let current = manifest::read(store, namespace).await?;
        let mut next = match current
            .as_ref()
            .filter(|current| current.manifest.deleted_at.is_none())
        {
            Some(current) => current.manifest.clone(),
            None => Manifest::new(namespace, initial_schema(body)?, now_rfc3339()),
        };
        let before = next.schema.clone();
        evolve(&mut next.schema, body)?;
        if next.schema != before {
            next.schema_version += 1;
        }
        next.mode = Mode::WriteAhead;
        if let Some(profiles) = body.get(vectorstore_core::turbopuffer::EMBEDDING_PROFILES_KEY) {
            next.set_embedding_profiles(Some(profiles));
        }
        let previous = next.wal.tail.as_ref();
        let sequence = previous
            .map_or(Some(1), |link| link.sequence.checked_add(1))
            .ok_or_else(|| corrupt("sequence overflow"))?;
        let segment = SegmentRef {
            sequence,
            name: format!("{sequence:020}-{}.parquet", uuid::Uuid::new_v4().simple()),
        };
        if !store
            .create(&segment.key(&next)?, encode(body, previous)?)
            .await?
        {
            continue;
        }
        next.wal.first_retained_seq.get_or_insert(sequence);
        next.wal.tail = Some(segment.clone());
        let committed = match current {
            Some(current) => manifest::replace(store, &next, &current.etag).await?,
            None => manifest::create(store, &next).await?,
        };
        if committed {
            return Ok(segment);
        }
    }
    Err(ArchiveError::Conflict(format!(
        "WAL of {namespace:?} kept changing"
    )))
}

/// Mark the current incarnation deleted. Its immutable objects stay isolated
/// from a future incarnation of the same namespace.
pub async fn tombstone(store: &ArchiveStore, namespace: &str) -> Result<()> {
    check_namespace(namespace)?;
    match manifest::update(store, namespace, |manifest| {
        manifest.deleted_at.get_or_insert_with(now_rfc3339);
        Ok(())
    })
    .await
    {
        Ok(_) | Err(ArchiveError::NotFound(_)) => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use vectorstore_core::s3::MockS3Client;

    #[tokio::test]
    async fn concurrent_appends_have_one_contiguous_committed_chain() {
        let store = ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://bucket/archive");
        let writes = (0..8)
            .map(|id| json!({"upsert_columns": {"id": [id], "label": ["hello"]}}))
            .collect::<Vec<_>>();
        let written =
            futures::future::try_join_all(writes.iter().map(|body| append(&store, "docs", body)))
                .await
                .unwrap();
        let mut sequences = written
            .iter()
            .map(|segment| segment.sequence)
            .collect::<Vec<_>>();
        sequences.sort_unstable();
        assert_eq!(sequences, (1..=8).collect::<Vec<_>>());
        let manifest = manifest::read(&store, "docs")
            .await
            .unwrap()
            .unwrap()
            .manifest;
        assert_eq!(manifest.schema.id_type, IdType::U64);
        let tail = segments_after(&store, &manifest, 4).await.unwrap();
        assert_eq!(
            tail,
            (5..=8)
                .map(|seq| written
                    .iter()
                    .find(|segment| segment.sequence == seq)
                    .unwrap()
                    .clone())
                .collect::<Vec<_>>()
        );
        for (segment, expected) in written.iter().zip(writes) {
            let (body, _) = read_segment(&store, &manifest, segment).await.unwrap();
            assert_eq!(body, expected);
        }
    }

    #[tokio::test]
    async fn tombstone_isolates_the_next_incarnation_and_filter_writes_are_refused() {
        let store = ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://bucket/archive");
        let write = json!({"upsert_rows": [{"id":"one","label":"hello"}]});
        append(&store, "docs", &write).await.unwrap();
        let original = manifest::read(&store, "docs")
            .await
            .unwrap()
            .unwrap()
            .manifest;
        assert!(append(
            &store,
            "docs",
            &json!({"delete_by_filter":["id","Eq","one"]})
        )
        .await
        .is_err());
        assert_eq!(
            manifest::read(&store, "docs")
                .await
                .unwrap()
                .unwrap()
                .manifest,
            original
        );
        tombstone(&store, "docs").await.unwrap();
        assert!(manifest::read(&store, "docs")
            .await
            .unwrap()
            .unwrap()
            .manifest
            .deleted_at
            .is_some());
        let next = append(&store, "docs", &write).await.unwrap();
        let recreated = manifest::read(&store, "docs")
            .await
            .unwrap()
            .unwrap()
            .manifest;
        assert_ne!(original.incarnation, recreated.incarnation);
        assert_eq!(next.sequence, 1);
        assert_eq!(
            segments_after(&store, &recreated, 0).await.unwrap(),
            vec![next]
        );
    }
}
