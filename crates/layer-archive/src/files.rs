//! Parquet data files and position delete files.
//!
//! Sizing: data files target 256 MB. Row groups are capped at 32 MB
//! uncompressed so one row group, re-encoded as JSON for an engine write,
//! stays under Luxir's request limit. Everything is zstd; vector columns are
//! written without dictionary encoding (and without statistics, which mean
//! nothing for embeddings).
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;

use crate::schema::{NamespaceSchema, PARQUET_FIELD_ID};
use crate::store::{ArchiveError, Result};

/// Iceberg's reserved field ids for position delete files.
const DELETE_FILE_PATH_ID: i32 = 2147483546;
const DELETE_POS_ID: i32 = 2147483545;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sizing {
    /// A data file is closed once it has written this many bytes.
    pub target_file_bytes: usize,
    /// A row group is closed before it would exceed this many uncompressed bytes.
    pub max_row_group_bytes: usize,
}

impl Default for Sizing {
    fn default() -> Self {
        Self {
            target_file_bytes: 256 * 1024 * 1024,
            max_row_group_bytes: 32 * 1024 * 1024,
        }
    }
}

fn parquet_error(error: impl std::fmt::Display) -> ArchiveError {
    ArchiveError::Corrupt(format!("parquet: {error}"))
}

fn writer_properties(vector_columns: &[String]) -> WriterProperties {
    let mut builder = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_created_by(format!("hev layer archive {}", env!("CARGO_PKG_VERSION")));
    for name in vector_columns {
        let path = ColumnPath::new(vec![name.clone(), "list".into(), "element".into()]);
        builder = builder
            .set_column_dictionary_enabled(path.clone(), false)
            .set_column_statistics_enabled(path, EnabledStatistics::None);
    }
    builder.build()
}

/// One data file being written in memory.
pub struct DataFileWriter {
    writer: ArrowWriter<Vec<u8>>,
    sizing: Sizing,
    rows: i64,
    group_bytes: usize,
}

impl DataFileWriter {
    pub fn new(schema: &NamespaceSchema, sizing: Sizing) -> Result<Self> {
        let arrow = Arc::new(schema.arrow_schema()?);
        let vectors: Vec<String> = schema.vectors.keys().cloned().collect();
        let writer = ArrowWriter::try_new(Vec::new(), arrow, Some(writer_properties(&vectors)))
            .map_err(parquet_error)?;
        Ok(Self {
            writer,
            sizing,
            rows: 0,
            group_bytes: 0,
        })
    }

    /// Append a batch whose uncompressed size is about `uncompressed_bytes`.
    /// The current row group is closed first when the batch would take it
    /// over the cap, so keep batches well under the cap.
    /// Returns `true` when the previous row group was flushed before writing.
    pub fn write(&mut self, batch: &RecordBatch, uncompressed_bytes: usize) -> Result<bool> {
        if batch.num_rows() == 0 {
            return Ok(false);
        }
        let flushed = if self.group_bytes > 0
            && self.group_bytes + uncompressed_bytes > self.sizing.max_row_group_bytes
        {
            self.writer.flush().map_err(parquet_error)?;
            self.group_bytes = 0;
            true
        } else {
            false
        };
        self.writer.write(batch).map_err(parquet_error)?;
        self.group_bytes += uncompressed_bytes;
        self.rows += batch.num_rows() as i64;
        Ok(flushed)
    }

    pub fn rows(&self) -> i64 {
        self.rows
    }

    /// Close the open row group, so the next rows start a new one.
    pub fn end_group(&mut self) -> Result<()> {
        self.writer.flush().map_err(parquet_error)?;
        self.group_bytes = 0;
        Ok(())
    }

    /// Bytes written so far, the open row group included.
    pub fn bytes(&self) -> usize {
        self.writer.bytes_written() + self.writer.in_progress_size()
    }

    pub fn is_full(&self) -> bool {
        // The in-progress group is estimated before compression. Roll on
        // persisted bytes so compressible scalar rows fill their files.
        self.writer.bytes_written() >= self.sizing.target_file_bytes
    }

    /// Close the file: its bytes and row count.
    pub fn finish(self) -> Result<(Vec<u8>, i64)> {
        let rows = self.rows;
        Ok((self.writer.into_inner().map_err(parquet_error)?, rows))
    }
}

/// One row group of a data file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowGroup {
    pub index: usize,
    pub rows: i64,
    /// Position of the group's first row in the file.
    pub first_row: i64,
    pub uncompressed_bytes: i64,
}

pub fn row_groups(file: &Bytes) -> Result<Vec<RowGroup>> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(file.clone()).map_err(parquet_error)?;
    let mut first_row = 0;
    Ok(builder
        .metadata()
        .row_groups()
        .iter()
        .enumerate()
        .map(|(index, group)| {
            let out = RowGroup {
                index,
                rows: group.num_rows(),
                first_row,
                uncompressed_bytes: group.total_byte_size(),
            };
            first_row += group.num_rows();
            out
        })
        .collect())
}

/// The record batches of one row group, at most `batch_rows` rows each.
pub fn read_row_group(
    file: &Bytes,
    group: usize,
    batch_rows: usize,
) -> Result<impl Iterator<Item = Result<RecordBatch>>> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone())
        .map_err(parquet_error)?
        .with_row_groups(vec![group])
        .with_batch_size(batch_rows.max(1))
        .build()
        .map_err(parquet_error)?;
    Ok(reader.map(|batch| batch.map_err(parquet_error)))
}

fn delete_schema() -> SchemaRef {
    let field = |name: &str, data_type, id: i32| {
        Field::new(name, data_type, false)
            .with_metadata([(PARQUET_FIELD_ID.to_string(), id.to_string())].into())
    };
    Arc::new(Schema::new(vec![
        field("file_path", DataType::Utf8, DELETE_FILE_PATH_ID),
        field("pos", DataType::Int64, DELETE_POS_ID),
    ]))
}

/// A position delete file: `(file_path, pos)` rows, sorted as Iceberg
/// requires. Returns the bytes and the number of deletes.
pub fn write_position_deletes(deletes: &[(String, i64)]) -> Result<(Vec<u8>, i64)> {
    let mut sorted: Vec<&(String, i64)> = deletes.iter().collect();
    sorted.sort();
    sorted.dedup();
    let schema = delete_schema();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from_iter_values(
                sorted.iter().map(|(path, _)| path.as_str()),
            )),
            Arc::new(Int64Array::from_iter_values(
                sorted.iter().map(|(_, pos)| *pos),
            )),
        ],
    )
    .map_err(parquet_error)?;
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(writer_properties(&[])))
        .map_err(parquet_error)?;
    writer.write(&batch).map_err(parquet_error)?;
    Ok((
        writer.into_inner().map_err(parquet_error)?,
        sorted.len() as i64,
    ))
}

/// Deleted positions by data file path, each list sorted.
pub fn read_position_deletes(file: &Bytes, into: &mut HashMap<String, Vec<i64>>) -> Result<()> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone())
        .map_err(parquet_error)?
        .build()
        .map_err(parquet_error)?;
    for batch in reader {
        let batch = batch.map_err(parquet_error)?;
        let paths = batch
            .column_by_name("file_path")
            .and_then(|column| column.as_string_opt::<i32>())
            .ok_or_else(|| parquet_error("position delete file has no file_path column"))?;
        let positions = batch
            .column_by_name("pos")
            .and_then(|column| column.as_primitive_opt::<Int64Type>())
            .ok_or_else(|| parquet_error("position delete file has no pos column"))?;
        for row in 0..batch.num_rows() {
            into.entry(paths.value(row).to_string())
                .or_default()
                .push(positions.value(row));
        }
    }
    for positions in into.values_mut() {
        positions.sort_unstable();
        positions.dedup();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rows::{decode_batch, RowEncoder, Stamp};
    use parquet::basic::Encoding;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use serde_json::{json, Value};

    const STAMP: Stamp<'static> = Stamp {
        seq: 0,
        ts_micros: 1_700_000_000_000_000,
        embed: Some("p-00000000"),
    };

    fn schema() -> NamespaceSchema {
        NamespaceSchema::from_wire(
            &json!({
                "title": {"type": "string", "full_text_search": true},
                "n": "int",
                "at": "datetime",
                "tags": "[]string",
                "vector": "[8]f32",
            }),
            Some("cosine_distance"),
        )
        .unwrap()
    }

    fn row(i: usize) -> Value {
        json!({
            "title": format!("title {i}"),
            "n": i,
            "at": "2026-11-18T10:00:00Z",
            "tags": [format!("t{}", i % 3)],
            "vector": (0..8).map(|d| (i * 8 + d) as f32 / 7.0).collect::<Vec<f32>>(),
        })
    }

    fn write(rows: usize, sizing: Sizing, batch_rows: usize) -> (Bytes, NamespaceSchema) {
        let schema = schema();
        let mut encoder = RowEncoder::new(&schema).unwrap();
        let mut writer = DataFileWriter::new(&schema, sizing).unwrap();
        for i in 0..rows {
            encoder
                .push(&format!("id-{i:05}"), row(i).as_object().unwrap(), STAMP)
                .unwrap();
            if encoder.len() == batch_rows {
                let bytes = encoder.buffered_bytes();
                writer.write(&encoder.finish().unwrap(), bytes).unwrap();
            }
        }
        let bytes = encoder.buffered_bytes();
        writer.write(&encoder.finish().unwrap(), bytes).unwrap();
        let (file, written) = writer.finish().unwrap();
        assert_eq!(written, rows as i64);
        (Bytes::from(file), schema)
    }

    #[test]
    fn rows_round_trip_through_parquet() {
        let (file, schema) = write(500, Sizing::default(), 100);
        let groups = row_groups(&file).unwrap();
        assert_eq!(groups.iter().map(|g| g.rows).sum::<i64>(), 500);
        let mut decoded = Vec::new();
        for group in &groups {
            for batch in read_row_group(&file, group.index, 64).unwrap() {
                let batch = batch.unwrap();
                assert!(batch.num_rows() <= 64);
                decoded.extend(decode_batch(&schema, &batch).unwrap());
            }
        }
        assert_eq!(decoded.len(), 500);
        for (i, row_out) in decoded.iter().enumerate() {
            let mut expected = row(i);
            expected["id"] = json!(format!("id-{i:05}"));
            assert_eq!(Value::Object(row_out.row.clone()), expected, "row {i}");
            assert_eq!(row_out.embed.as_deref(), Some("p-00000000"));
        }
    }

    #[test]
    fn row_groups_respect_the_uncompressed_cap() {
        let sizing = Sizing {
            target_file_bytes: usize::MAX,
            max_row_group_bytes: 8 * 1024,
        };
        let (file, _) = write(2_000, sizing, 20);
        let groups = row_groups(&file).unwrap();
        assert!(groups.len() > 5, "{} row groups", groups.len());
        let mut first_row = 0;
        for group in &groups {
            assert_eq!(group.first_row, first_row);
            first_row += group.rows;
            // Parquet's own count is the encoded size; allow for its overheads.
            assert!(
                group.uncompressed_bytes < 2 * sizing.max_row_group_bytes as i64,
                "row group of {} bytes",
                group.uncompressed_bytes
            );
        }
        assert_eq!(first_row, 2_000);
    }

    #[test]
    fn files_fill_to_the_target() {
        let schema = schema();
        let sizing = Sizing {
            target_file_bytes: 4 * 1024,
            max_row_group_bytes: 1024,
        };
        let mut writer = DataFileWriter::new(&schema, sizing).unwrap();
        let mut encoder = RowEncoder::new(&schema).unwrap();
        assert!(!writer.is_full());
        let mut i = 0;
        while !writer.is_full() {
            encoder
                .push(&format!("id-{i}"), row(i).as_object().unwrap(), STAMP)
                .unwrap();
            let bytes = encoder.buffered_bytes();
            writer.write(&encoder.finish().unwrap(), bytes).unwrap();
            i += 1;
            assert!(i < 10_000, "writer never filled");
        }
        assert!(writer.bytes() >= 4 * 1024);
    }

    #[test]
    fn files_are_zstd_carry_field_ids_and_vectors_skip_the_dictionary() {
        let (file, schema) = write(300, Sizing::default(), 300);
        let reader = SerializedFileReader::new(file).unwrap();
        let metadata = reader.metadata();
        let descriptor = metadata.file_metadata().schema_descr();
        let group = metadata.row_group(0);
        let mut seen_vector = false;
        for (index, column) in group.columns().iter().enumerate() {
            assert!(
                matches!(column.compression(), Compression::ZSTD(_)),
                "{}",
                column.column_path()
            );
            let path = column.column_path().string();
            let dictionary = column
                .encodings()
                .any(|e| matches!(e, Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY));
            if path == "vector.list.element" {
                seen_vector = true;
                assert!(!dictionary, "vector column is dictionary encoded");
                assert!(column.statistics().is_none());
            }
            // Iceberg resolves columns by field id.
            let leaf = descriptor.column(index);
            assert!(leaf.self_type().get_basic_info().has_id(), "{path}");
        }
        assert!(seen_vector);
        let root = descriptor.root_schema();
        for field in root.get_fields() {
            let name = field.name();
            assert_eq!(
                field.get_basic_info().id(),
                schema.arrow_field_ids[name],
                "{name}"
            );
        }
    }

    #[test]
    fn position_deletes_round_trip_sorted() {
        let deletes = vec![
            ("s3://b/t/data/b.parquet".to_string(), 7),
            ("s3://b/t/data/a.parquet".to_string(), 9),
            ("s3://b/t/data/a.parquet".to_string(), 2),
            ("s3://b/t/data/a.parquet".to_string(), 9),
        ];
        let (file, count) = write_position_deletes(&deletes).unwrap();
        assert_eq!(count, 3);
        let mut read = HashMap::new();
        read_position_deletes(&Bytes::from(file), &mut read).unwrap();
        assert_eq!(read["s3://b/t/data/a.parquet"], vec![2, 9]);
        assert_eq!(read["s3://b/t/data/b.parquet"], vec![7]);
    }
}
