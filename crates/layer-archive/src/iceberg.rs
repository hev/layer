//! Iceberg v2 table metadata, written by hand.
//!
//! The archive needs three commit shapes: append, replace (a full export
//! supersedes the previous one) and row delta with position deletes. The
//! `iceberg` crate (0.11.0, the newest release when this was written) commits
//! only `fast_append`, has no position-delete writer and no file-based
//! catalog, and brings its own storage layer instead of the object-store
//! client whose create-only and compare-and-swap behaviour Layer tests. So
//! the metadata is written here: `arrow`/`parquet` for files, `apache-avro`
//! for manifests, JSON for table metadata.
//!
//! The table is unpartitioned with no sort order. The commit point is one
//! create-only put of `metadata/v<N>.metadata.json`: two writers cannot both
//! commit version `N`, and the loser's files are unreferenced orphans.
//! `metadata/version-hint.text` is rewritten afterwards as a hint for
//! readers, without a trailing newline (DuckDB uses its content verbatim).
use std::collections::BTreeMap;

use apache_avro::types::Value as Avro;
use apache_avro::{Reader, Schema as AvroSchema, Writer};
use serde_json::{json, Map, Value};

use crate::schema::NamespaceSchema;
use crate::store::{ArchiveError, ArchiveStore, Result};

/// Snapshot summary key: the highest write sequence in the snapshot.
pub const SUMMARY_COMPACTED_SEQ: &str = "hevlayer.compacted-seq";
/// Snapshot summary key: the logical bytes of the snapshot's live rows.
pub const SUMMARY_LOGICAL_BYTES: &str = "hevlayer.logical-bytes";
/// Snapshot summary key: the snapshot's live row count.
pub const SUMMARY_ROWS: &str = "hevlayer.rows";
pub const PROPERTY_NAMESPACE: &str = "hevlayer.namespace";
pub const PROPERTY_MANIFEST_FORMAT: &str = "hevlayer.manifest-format";

const MANIFEST_LIST_SCHEMA: &str = r#"{
  "type": "record", "name": "manifest_file", "fields": [
    {"name": "manifest_path", "type": "string", "field-id": 500},
    {"name": "manifest_length", "type": "long", "field-id": 501},
    {"name": "partition_spec_id", "type": "int", "field-id": 502},
    {"name": "content", "type": "int", "field-id": 517},
    {"name": "sequence_number", "type": "long", "field-id": 515},
    {"name": "min_sequence_number", "type": "long", "field-id": 516},
    {"name": "added_snapshot_id", "type": "long", "field-id": 503},
    {"name": "added_files_count", "type": "int", "field-id": 504},
    {"name": "existing_files_count", "type": "int", "field-id": 505},
    {"name": "deleted_files_count", "type": "int", "field-id": 506},
    {"name": "added_rows_count", "type": "long", "field-id": 512},
    {"name": "existing_rows_count", "type": "long", "field-id": 513},
    {"name": "deleted_rows_count", "type": "long", "field-id": 514},
    {"name": "partitions", "type": ["null", {"type": "array", "element-id": 508, "items": {
      "type": "record", "name": "r508", "fields": [
        {"name": "contains_null", "type": "boolean", "field-id": 509},
        {"name": "contains_nan", "type": ["null", "boolean"], "default": null, "field-id": 518},
        {"name": "lower_bound", "type": ["null", "bytes"], "default": null, "field-id": 510},
        {"name": "upper_bound", "type": ["null", "bytes"], "default": null, "field-id": 511}
      ]}}], "default": null, "field-id": 507}
  ]
}"#;

const MANIFEST_ENTRY_SCHEMA: &str = r#"{
  "type": "record", "name": "manifest_entry", "fields": [
    {"name": "status", "type": "int", "field-id": 0},
    {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
    {"name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3},
    {"name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4},
    {"name": "data_file", "field-id": 2, "type": {
      "type": "record", "name": "r2", "fields": [
        {"name": "content", "type": "int", "field-id": 134},
        {"name": "file_path", "type": "string", "field-id": 100},
        {"name": "file_format", "type": "string", "field-id": 101},
        {"name": "partition", "field-id": 102, "type": {"type": "record", "name": "r102", "fields": []}},
        {"name": "record_count", "type": "long", "field-id": 103},
        {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
        {"name": "column_sizes", "default": null, "field-id": 108, "type": ["null", {"type": "array", "logicalType": "map", "items": {
          "type": "record", "name": "k117_v118", "fields": [
            {"name": "key", "type": "int", "field-id": 117},
            {"name": "value", "type": "long", "field-id": 118}]}}]},
        {"name": "value_counts", "default": null, "field-id": 109, "type": ["null", {"type": "array", "logicalType": "map", "items": {
          "type": "record", "name": "k119_v120", "fields": [
            {"name": "key", "type": "int", "field-id": 119},
            {"name": "value", "type": "long", "field-id": 120}]}}]},
        {"name": "null_value_counts", "default": null, "field-id": 110, "type": ["null", {"type": "array", "logicalType": "map", "items": {
          "type": "record", "name": "k121_v122", "fields": [
            {"name": "key", "type": "int", "field-id": 121},
            {"name": "value", "type": "long", "field-id": 122}]}}]},
        {"name": "nan_value_counts", "default": null, "field-id": 137, "type": ["null", {"type": "array", "logicalType": "map", "items": {
          "type": "record", "name": "k138_v139", "fields": [
            {"name": "key", "type": "int", "field-id": 138},
            {"name": "value", "type": "long", "field-id": 139}]}}]},
        {"name": "lower_bounds", "default": null, "field-id": 125, "type": ["null", {"type": "array", "logicalType": "map", "items": {
          "type": "record", "name": "k126_v127", "fields": [
            {"name": "key", "type": "int", "field-id": 126},
            {"name": "value", "type": "bytes", "field-id": 127}]}}]},
        {"name": "upper_bounds", "default": null, "field-id": 128, "type": ["null", {"type": "array", "logicalType": "map", "items": {
          "type": "record", "name": "k129_v130", "fields": [
            {"name": "key", "type": "int", "field-id": 129},
            {"name": "value", "type": "bytes", "field-id": 130}]}}]},
        {"name": "key_metadata", "type": ["null", "bytes"], "default": null, "field-id": 131},
        {"name": "split_offsets", "default": null, "field-id": 132, "type": ["null", {"type": "array", "element-id": 133, "items": "long"}]},
        {"name": "equality_ids", "default": null, "field-id": 135, "type": ["null", {"type": "array", "element-id": 136, "items": "int"}]},
        {"name": "sort_order_id", "type": ["null", "int"], "default": null, "field-id": 140}
      ]}}
  ]
}"#;

/// Where one table lives: `<namespace>/<incarnation>/table/`.
#[derive(Clone, Debug, PartialEq)]
pub struct TableRef {
    /// Key prefix under the archive root, ending in `/`.
    pub prefix: String,
    /// Absolute location, without a trailing `/`.
    pub location: String,
}

impl TableRef {
    pub fn new(store: &ArchiveStore, namespace: &str, incarnation: &str) -> Self {
        let prefix = format!("{namespace}/{incarnation}/table/");
        let location = store.uri_of(prefix.trim_end_matches('/'));
        Self { prefix, location }
    }

    pub fn key(&self, relative: &str) -> String {
        format!("{}{relative}", self.prefix)
    }

    pub fn uri(&self, relative: &str) -> String {
        format!("{}/{relative}", self.location)
    }

    /// The key of an absolute path recorded in this table's metadata.
    pub fn key_of(&self, uri: &str) -> Result<String> {
        uri.strip_prefix(self.location.as_str())
            .and_then(|rest| rest.strip_prefix('/'))
            .map(|relative| self.key(relative))
            .ok_or_else(|| {
                ArchiveError::Corrupt(format!(
                    "path {uri} is outside the table location {}",
                    self.location
                ))
            })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileContent {
    Data,
    PositionDeletes,
}

impl FileContent {
    fn code(self) -> i32 {
        match self {
            Self::Data => 0,
            Self::PositionDeletes => 1,
        }
    }
}

/// One Parquet file referenced by a snapshot.
#[derive(Clone, Debug, PartialEq)]
pub struct TableFile {
    pub content: FileContent,
    /// Absolute path, as recorded in the manifest.
    pub path: String,
    pub record_count: i64,
    pub file_size: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    /// Add data files to the current snapshot's files.
    Append,
    /// The new files are the whole table: a full export supersedes the
    /// previous snapshot. Old files stay referenced by old snapshots.
    Replace,
    /// Add data files and position delete files.
    RowDelta,
}

impl Operation {
    fn summary(self) -> &'static str {
        match self {
            Self::Append => "append",
            Self::Replace | Self::RowDelta => "overwrite",
        }
    }
}

/// One commit: the files it adds and the facts it records.
#[derive(Clone, Debug)]
pub struct Commit {
    pub operation: Operation,
    pub data_files: Vec<TableFile>,
    pub delete_files: Vec<TableFile>,
    /// Extra snapshot summary entries (`hevlayer.*`).
    pub summary: BTreeMap<String, String>,
    /// Table properties to set (merged over the existing ones).
    pub properties: BTreeMap<String, String>,
    pub timestamp_ms: i64,
}

/// A table at one committed metadata version.
#[derive(Clone, Debug)]
pub struct TableState {
    pub version: u64,
    pub metadata: Value,
}

fn corrupt(message: impl Into<String>) -> ArchiveError {
    ArchiveError::Corrupt(message.into())
}

fn avro_error(error: impl std::fmt::Display) -> ArchiveError {
    ArchiveError::Corrupt(format!("avro: {error}"))
}

impl TableState {
    pub fn current_snapshot_id(&self) -> Option<i64> {
        self.metadata
            .get("current-snapshot-id")
            .and_then(Value::as_i64)
            .filter(|id| *id >= 0)
    }

    pub fn snapshot(&self, id: i64) -> Option<&Value> {
        self.metadata["snapshots"]
            .as_array()?
            .iter()
            .find(|snapshot| snapshot["snapshot-id"].as_i64() == Some(id))
    }

    pub fn current_snapshot(&self) -> Option<&Value> {
        self.snapshot(self.current_snapshot_id()?)
    }

    /// One entry of the current snapshot's summary.
    pub fn summary(&self, key: &str) -> Option<&str> {
        self.current_snapshot()?["summary"][key].as_str()
    }

    pub fn summary_u64(&self, key: &str) -> Option<u64> {
        self.summary(key)?.parse().ok()
    }

    pub fn last_sequence_number(&self) -> i64 {
        self.metadata["last-sequence-number"].as_i64().unwrap_or(0)
    }

    pub fn location(&self) -> &str {
        self.metadata["location"].as_str().unwrap_or("")
    }

    pub fn property(&self, key: &str) -> Option<&str> {
        self.metadata["properties"][key].as_str()
    }
}

fn metadata_key(table: &TableRef, version: u64) -> String {
    table.key(&format!("metadata/v{version}.metadata.json"))
}

/// The highest committed metadata version, found by listing. The hint file
/// is never trusted.
pub async fn latest_version(store: &ArchiveStore, table: &TableRef) -> Result<Option<u64>> {
    let prefix = table.key("metadata/v");
    let mut latest = None;
    for key in store.list(&prefix).await? {
        let version = key
            .strip_prefix(&prefix)
            .and_then(|rest| rest.strip_suffix(".metadata.json"))
            .and_then(|digits| digits.parse::<u64>().ok());
        if let Some(version) = version {
            latest = latest.max(Some(version));
        }
    }
    Ok(latest)
}

pub async fn load_version(
    store: &ArchiveStore,
    table: &TableRef,
    version: u64,
) -> Result<TableState> {
    let bytes = store.require(&metadata_key(table, version)).await?;
    let metadata: Value = serde_json::from_slice(&bytes)
        .map_err(|error| corrupt(format!("v{version}.metadata.json: {error}")))?;
    if metadata["format-version"] != 2 {
        return Err(corrupt(format!(
            "v{version}.metadata.json is not an Iceberg v2 table"
        )));
    }
    Ok(TableState { version, metadata })
}

/// The table at its latest committed version; `None` before the first commit.
pub async fn load(store: &ArchiveStore, table: &TableRef) -> Result<Option<TableState>> {
    match latest_version(store, table).await? {
        Some(version) => Ok(Some(load_version(store, table, version).await?)),
        None => Ok(None),
    }
}

fn optional(value: Option<Avro>) -> Avro {
    match value {
        Some(value) => Avro::Union(1, Box::new(value)),
        None => Avro::Union(0, Box::new(Avro::Null)),
    }
}

fn record(fields: Vec<(&str, Avro)>) -> Avro {
    Avro::Record(
        fields
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect(),
    )
}

fn field<'a>(record: &'a Avro, name: &str) -> Result<&'a Avro> {
    let Avro::Record(fields) = record else {
        return Err(corrupt("avro value is not a record"));
    };
    let value = fields
        .iter()
        .find(|(field, _)| field == name)
        .map(|(_, value)| value)
        .ok_or_else(|| corrupt(format!("avro record has no field {name}")))?;
    Ok(match value {
        Avro::Union(_, inner) => inner.as_ref(),
        other => other,
    })
}

fn as_long(value: &Avro) -> Result<i64> {
    match value {
        Avro::Long(value) => Ok(*value),
        Avro::Int(value) => Ok(*value as i64),
        other => Err(corrupt(format!("expected an avro integer, got {other:?}"))),
    }
}

fn as_string(value: &Avro) -> Result<&str> {
    match value {
        Avro::String(value) => Ok(value),
        other => Err(corrupt(format!("expected an avro string, got {other:?}"))),
    }
}

/// One row of a manifest list.
#[derive(Clone, Debug, PartialEq)]
struct ManifestFile {
    path: String,
    length: i64,
    content: i32,
    sequence_number: i64,
    min_sequence_number: i64,
    added_snapshot_id: i64,
    added_files: i32,
    existing_files: i32,
    deleted_files: i32,
    added_rows: i64,
    existing_rows: i64,
    deleted_rows: i64,
}

impl ManifestFile {
    fn to_avro(&self) -> Avro {
        record(vec![
            ("manifest_path", Avro::String(self.path.clone())),
            ("manifest_length", Avro::Long(self.length)),
            ("partition_spec_id", Avro::Int(0)),
            ("content", Avro::Int(self.content)),
            ("sequence_number", Avro::Long(self.sequence_number)),
            ("min_sequence_number", Avro::Long(self.min_sequence_number)),
            ("added_snapshot_id", Avro::Long(self.added_snapshot_id)),
            ("added_files_count", Avro::Int(self.added_files)),
            ("existing_files_count", Avro::Int(self.existing_files)),
            ("deleted_files_count", Avro::Int(self.deleted_files)),
            ("added_rows_count", Avro::Long(self.added_rows)),
            ("existing_rows_count", Avro::Long(self.existing_rows)),
            ("deleted_rows_count", Avro::Long(self.deleted_rows)),
            ("partitions", optional(None)),
        ])
    }

    fn from_avro(value: &Avro) -> Result<Self> {
        Ok(Self {
            path: as_string(field(value, "manifest_path")?)?.to_string(),
            length: as_long(field(value, "manifest_length")?)?,
            content: as_long(field(value, "content")?)? as i32,
            sequence_number: as_long(field(value, "sequence_number")?)?,
            min_sequence_number: as_long(field(value, "min_sequence_number")?)?,
            added_snapshot_id: as_long(field(value, "added_snapshot_id")?)?,
            added_files: as_long(field(value, "added_files_count")?)? as i32,
            existing_files: as_long(field(value, "existing_files_count")?)? as i32,
            deleted_files: as_long(field(value, "deleted_files_count")?)? as i32,
            added_rows: as_long(field(value, "added_rows_count")?)?,
            existing_rows: as_long(field(value, "existing_rows_count")?)?,
            deleted_rows: as_long(field(value, "deleted_rows_count")?)?,
        })
    }
}

fn avro_file(
    schema_json: &str,
    metadata: &[(&str, String)],
    records: impl IntoIterator<Item = Avro>,
) -> Result<Vec<u8>> {
    let schema = AvroSchema::parse_str(schema_json).map_err(avro_error)?;
    let mut writer = Writer::new(&schema, Vec::new());
    for (key, value) in metadata {
        writer
            .add_user_metadata((*key).to_string(), value)
            .map_err(avro_error)?;
    }
    for record in records {
        writer.append(record).map_err(avro_error)?;
    }
    writer.into_inner().map_err(avro_error)
}

fn read_avro(bytes: &[u8]) -> Result<Vec<Avro>> {
    Reader::new(bytes)
        .map_err(avro_error)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(avro_error)
}

/// A manifest of `files`, all added by `snapshot_id`.
fn manifest_bytes(
    schema_json: &str,
    schema_id: i64,
    content: FileContent,
    snapshot_id: i64,
    files: &[TableFile],
) -> Result<Vec<u8>> {
    let entries = files.iter().map(|file| {
        record(vec![
            // 1 = ADDED. Sequence numbers are inherited from the manifest list.
            ("status", Avro::Int(1)),
            ("snapshot_id", optional(Some(Avro::Long(snapshot_id)))),
            ("sequence_number", optional(None)),
            ("file_sequence_number", optional(None)),
            (
                "data_file",
                record(vec![
                    ("content", Avro::Int(file.content.code())),
                    ("file_path", Avro::String(file.path.clone())),
                    ("file_format", Avro::String("PARQUET".into())),
                    ("partition", Avro::Record(Vec::new())),
                    ("record_count", Avro::Long(file.record_count)),
                    ("file_size_in_bytes", Avro::Long(file.file_size)),
                    ("column_sizes", optional(None)),
                    ("value_counts", optional(None)),
                    ("null_value_counts", optional(None)),
                    ("nan_value_counts", optional(None)),
                    ("lower_bounds", optional(None)),
                    ("upper_bounds", optional(None)),
                    ("key_metadata", optional(None)),
                    ("split_offsets", optional(None)),
                    ("equality_ids", optional(None)),
                    ("sort_order_id", optional(None)),
                ]),
            ),
        ])
    });
    avro_file(
        MANIFEST_ENTRY_SCHEMA,
        &[
            ("schema", schema_json.to_string()),
            ("schema-id", schema_id.to_string()),
            ("partition-spec", "[]".to_string()),
            ("partition-spec-id", "0".to_string()),
            ("format-version", "2".to_string()),
            (
                "content",
                match content {
                    FileContent::Data => "data",
                    FileContent::PositionDeletes => "deletes",
                }
                .to_string(),
            ),
        ],
        entries,
    )
}

async fn read_manifest_list(
    store: &ArchiveStore,
    table: &TableRef,
    state: &TableState,
) -> Result<Vec<ManifestFile>> {
    let Some(snapshot) = state.current_snapshot() else {
        return Ok(Vec::new());
    };
    let path = snapshot["manifest-list"]
        .as_str()
        .ok_or_else(|| corrupt("snapshot has no manifest-list"))?;
    let bytes = store.require(&table.key_of(path)?).await?;
    read_avro(&bytes)?
        .iter()
        .map(ManifestFile::from_avro)
        .collect()
}

/// The files of the current snapshot: data files and position delete files.
pub async fn live_files(
    store: &ArchiveStore,
    table: &TableRef,
    state: &TableState,
) -> Result<Vec<TableFile>> {
    let mut files = Vec::new();
    for manifest in read_manifest_list(store, table, state).await? {
        let bytes = store.require(&table.key_of(&manifest.path)?).await?;
        for entry in read_avro(&bytes)? {
            // 2 = DELETED: the file is no longer part of the table.
            if as_long(field(&entry, "status")?)? == 2 {
                continue;
            }
            let data_file = field(&entry, "data_file")?;
            let content = match as_long(field(data_file, "content")?)? {
                0 => FileContent::Data,
                1 => FileContent::PositionDeletes,
                other => {
                    return Err(corrupt(format!(
                        "manifest references content {other}; the archive writes only data and position deletes"
                    )))
                }
            };
            files.push(TableFile {
                content,
                path: as_string(field(data_file, "file_path")?)?.to_string(),
                record_count: as_long(field(data_file, "record_count")?)?,
                file_size: as_long(field(data_file, "file_size_in_bytes")?)?,
            });
        }
    }
    Ok(files)
}

fn random_snapshot_id() -> i64 {
    (uuid::Uuid::new_v4().as_u128() & (i64::MAX as u128)) as i64
}

fn summary_total(state: Option<&TableState>, key: &str) -> i64 {
    state
        .and_then(|state| state.summary(key))
        .and_then(|value| value.parse().ok())
        .unwrap_or(0)
}

/// Commit one snapshot on top of `base` (`None` creates the table).
///
/// Returns [`ArchiveError::Conflict`] when another writer committed the same
/// version first; the caller's files are then unreferenced and can be
/// discarded.
pub async fn commit(
    store: &ArchiveStore,
    table: &TableRef,
    base: Option<&TableState>,
    schema: &NamespaceSchema,
    commit: Commit,
) -> Result<TableState> {
    let version = base.map_or(1, |base| base.version + 1);
    let sequence_number = base.map_or(0, TableState::last_sequence_number) + 1;
    // Iceberg requires the snapshot log in timestamp order (Spark refuses a
    // table whose log is not). A writer whose clock is behind the last
    // commit takes that commit's time.
    let timestamp_ms = commit.timestamp_ms.max(
        base.and_then(|base| base.metadata["last-updated-ms"].as_i64())
            .unwrap_or(i64::MIN),
    );
    let snapshot_id = random_snapshot_id();
    let parent = base.and_then(TableState::current_snapshot_id);

    // Schema: reuse the current id when nothing changed, else add one.
    let mut schemas = base
        .and_then(|base| base.metadata["schemas"].as_array().cloned())
        .unwrap_or_default();
    let without_id = |schema: &Value| {
        let mut schema = schema.clone();
        if let Some(object) = schema.as_object_mut() {
            object.remove("schema-id");
        }
        schema
    };
    let wanted = without_id(&schema.iceberg_schema(0)?);
    let schema_id = match schemas
        .iter()
        .find(|existing| without_id(existing) == wanted)
    {
        Some(existing) => existing["schema-id"].as_i64().unwrap_or(0),
        None => {
            let id = schemas
                .iter()
                .filter_map(|existing| existing["schema-id"].as_i64())
                .max()
                .map_or(0, |max| max + 1);
            schemas.push(schema.iceberg_schema(id as i32)?);
            id
        }
    };
    let schema_json = schema.iceberg_schema(schema_id as i32)?.to_string();

    // Manifests for the files this commit adds.
    let mut manifests = match commit.operation {
        Operation::Replace => Vec::new(),
        Operation::Append | Operation::RowDelta => match base {
            Some(base) => read_manifest_list(store, table, base).await?,
            None => Vec::new(),
        },
    };
    for (content, files) in [
        (FileContent::Data, &commit.data_files),
        (FileContent::PositionDeletes, &commit.delete_files),
    ] {
        if files.is_empty() {
            continue;
        }
        if files.iter().any(|file| file.content != content) {
            return Err(ArchiveError::Invalid(
                "commit mixes data files and delete files".into(),
            ));
        }
        let bytes = manifest_bytes(&schema_json, schema_id, content, snapshot_id, files)?;
        let relative = format!("metadata/{}-m0.avro", uuid::Uuid::new_v4());
        let length = bytes.len() as i64;
        if !store.create(&table.key(&relative), bytes).await? {
            return Err(ArchiveError::Conflict(format!("{relative} already exists")));
        }
        manifests.push(ManifestFile {
            path: table.uri(&relative),
            length,
            content: content.code(),
            sequence_number,
            min_sequence_number: sequence_number,
            added_snapshot_id: snapshot_id,
            added_files: files.len() as i32,
            existing_files: 0,
            deleted_files: 0,
            added_rows: files.iter().map(|file| file.record_count).sum(),
            existing_rows: 0,
            deleted_rows: 0,
        });
    }
    let list_relative = format!(
        "metadata/snap-{snapshot_id}-1-{}.avro",
        uuid::Uuid::new_v4()
    );
    let list = avro_file(
        MANIFEST_LIST_SCHEMA,
        &[
            ("snapshot-id", snapshot_id.to_string()),
            (
                "parent-snapshot-id",
                parent.map_or("null".to_string(), |id| id.to_string()),
            ),
            ("sequence-number", sequence_number.to_string()),
            ("format-version", "2".to_string()),
        ],
        manifests.iter().map(ManifestFile::to_avro),
    )?;
    if !store.create(&table.key(&list_relative), list).await? {
        return Err(ArchiveError::Conflict(format!(
            "{list_relative} already exists"
        )));
    }

    // Snapshot summary.
    let added_records: i64 = commit.data_files.iter().map(|f| f.record_count).sum();
    let added_size: i64 = commit.data_files.iter().map(|f| f.file_size).sum();
    let added_deletes: i64 = commit.delete_files.iter().map(|f| f.record_count).sum();
    let carried = match commit.operation {
        Operation::Replace => None,
        Operation::Append | Operation::RowDelta => base,
    };
    let mut summary = BTreeMap::new();
    let mut set = |key: &str, value: i64| {
        summary.insert(key.to_string(), value.to_string());
    };
    set("added-data-files", commit.data_files.len() as i64);
    set("added-records", added_records);
    set("added-files-size", added_size);
    set(
        "total-data-files",
        summary_total(carried, "total-data-files") + commit.data_files.len() as i64,
    );
    set(
        "total-records",
        summary_total(carried, "total-records") + added_records,
    );
    set(
        "total-files-size",
        summary_total(carried, "total-files-size") + added_size,
    );
    set(
        "total-delete-files",
        summary_total(carried, "total-delete-files") + commit.delete_files.len() as i64,
    );
    set(
        "total-position-deletes",
        summary_total(carried, "total-position-deletes") + added_deletes,
    );
    set("total-equality-deletes", 0);
    if !commit.delete_files.is_empty() {
        set("added-delete-files", commit.delete_files.len() as i64);
        set(
            "added-position-delete-files",
            commit.delete_files.len() as i64,
        );
        set("added-position-deletes", added_deletes);
    }
    if commit.operation == Operation::Replace {
        set(
            "deleted-data-files",
            summary_total(base, "total-data-files"),
        );
        set("deleted-records", summary_total(base, "total-records"));
    }
    summary.insert(
        "operation".to_string(),
        commit.operation.summary().to_string(),
    );
    summary.extend(commit.summary);

    let mut snapshot = json!({
        "snapshot-id": snapshot_id,
        "sequence-number": sequence_number,
        "timestamp-ms": timestamp_ms,
        "summary": summary,
        "manifest-list": table.uri(&list_relative),
        "schema-id": schema_id,
    });
    if let Some(parent) = parent {
        snapshot["parent-snapshot-id"] = json!(parent);
    }

    let mut properties: Map<String, Value> = base
        .and_then(|base| base.metadata["properties"].as_object().cloned())
        .unwrap_or_default();
    for (key, value) in commit.properties {
        properties.insert(key, Value::String(value));
    }
    let carry = |key: &str| -> Vec<Value> {
        base.and_then(|base| base.metadata[key].as_array().cloned())
            .unwrap_or_default()
    };
    let mut snapshots = carry("snapshots");
    snapshots.push(snapshot);
    let mut snapshot_log = carry("snapshot-log");
    snapshot_log.push(json!({"timestamp-ms": timestamp_ms, "snapshot-id": snapshot_id}));
    let mut metadata_log = carry("metadata-log");
    if let Some(base) = base {
        metadata_log.push(json!({
            "timestamp-ms": base.metadata["last-updated-ms"],
            "metadata-file": table.uri(&format!("metadata/v{}.metadata.json", base.version)),
        }));
    }
    let table_uuid = base
        .and_then(|base| base.metadata["table-uuid"].as_str().map(str::to_string))
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let last_column_id = schema.last_column_id().max(
        base.and_then(|base| base.metadata["last-column-id"].as_i64())
            .unwrap_or(0) as i32,
    );
    let metadata = json!({
        "format-version": 2,
        "table-uuid": table_uuid,
        "location": table.location,
        "last-sequence-number": sequence_number,
        "last-updated-ms": timestamp_ms,
        "last-column-id": last_column_id,
        "current-schema-id": schema_id,
        "schemas": schemas,
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": properties,
        "current-snapshot-id": snapshot_id,
        "refs": {"main": {"snapshot-id": snapshot_id, "type": "branch"}},
        "snapshots": snapshots,
        "snapshot-log": snapshot_log,
        "metadata-log": metadata_log,
    });

    // The commit point.
    let bytes = serde_json::to_vec_pretty(&metadata).expect("metadata serializes");
    if !store.create(&metadata_key(table, version), bytes).await? {
        return Err(ArchiveError::Conflict(format!(
            "table metadata v{version} was committed by another writer"
        )));
    }
    // A hint only: a failure here leaves a committed table with a stale hint,
    // which the next commit rewrites.
    if let Err(error) = store
        .put(
            &table.key("metadata/version-hint.text"),
            version.to_string().into_bytes(),
        )
        .await
    {
        tracing::warn!(%error, version, "archive: version-hint.text was not updated");
    }
    Ok(TableState { version, metadata })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use vectorstore_core::s3::MockS3Client;

    fn store() -> ArchiveStore {
        ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://bucket/layer")
    }

    fn schema() -> NamespaceSchema {
        NamespaceSchema::from_wire(
            &json!({"title": "string", "vector": "[4]f32"}),
            Some("cosine_distance"),
        )
        .unwrap()
    }

    fn data_file(table: &TableRef, name: &str, rows: i64) -> TableFile {
        TableFile {
            content: FileContent::Data,
            path: table.uri(&format!("data/{name}.parquet")),
            record_count: rows,
            file_size: rows * 100,
        }
    }

    fn commit_of(operation: Operation, data_files: Vec<TableFile>) -> Commit {
        Commit {
            operation,
            data_files,
            delete_files: Vec::new(),
            summary: BTreeMap::from([(SUMMARY_COMPACTED_SEQ.to_string(), "0".to_string())]),
            properties: BTreeMap::from([(PROPERTY_NAMESPACE.to_string(), "ns".to_string())]),
            timestamp_ms: 1_700_000_000_000,
        }
    }

    #[tokio::test]
    async fn first_commit_writes_v1_with_absolute_paths_and_a_bare_hint() {
        let store = store();
        let table = TableRef::new(&store, "ns", "inc");
        assert_eq!(table.location, "s3://bucket/layer/ns/inc/table");
        assert!(load(&store, &table).await.unwrap().is_none());
        let state = commit(
            &store,
            &table,
            None,
            &schema(),
            commit_of(Operation::Append, vec![data_file(&table, "a", 10)]),
        )
        .await
        .unwrap();
        assert_eq!(state.version, 1);
        let metadata = &state.metadata;
        assert_eq!(metadata["format-version"], 2);
        assert_eq!(metadata["location"], "s3://bucket/layer/ns/inc/table");
        assert_eq!(
            metadata["partition-specs"],
            json!([{"spec-id": 0, "fields": []}])
        );
        assert_eq!(
            metadata["sort-orders"],
            json!([{"order-id": 0, "fields": []}])
        );
        assert_eq!(metadata["properties"][PROPERTY_NAMESPACE], "ns");
        assert_eq!(metadata["last-sequence-number"], 1);
        assert_eq!(state.summary("operation"), Some("append"));
        assert_eq!(state.summary_u64("total-records"), Some(10));
        assert_eq!(state.summary(SUMMARY_COMPACTED_SEQ), Some("0"));
        let list = state.current_snapshot().unwrap()["manifest-list"]
            .as_str()
            .unwrap();
        assert!(list.starts_with("s3://bucket/layer/ns/inc/table/metadata/snap-"));
        // The hint has no trailing newline.
        let hint = store
            .get("ns/inc/table/metadata/version-hint.text")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hint, b"1");
        // The reloaded table is the committed one.
        let loaded = load(&store, &table).await.unwrap().unwrap();
        assert_eq!(loaded.version, 1);
        assert_eq!(loaded.metadata, state.metadata);
        let files = live_files(&store, &table, &loaded).await.unwrap();
        assert_eq!(files, vec![data_file(&table, "a", 10)]);
    }

    #[tokio::test]
    async fn append_carries_files_and_replace_supersedes_them() {
        let store = store();
        let table = TableRef::new(&store, "ns", "inc");
        let schema = schema();
        let v1 = commit(
            &store,
            &table,
            None,
            &schema,
            commit_of(Operation::Append, vec![data_file(&table, "a", 10)]),
        )
        .await
        .unwrap();
        let v2 = commit(
            &store,
            &table,
            Some(&v1),
            &schema,
            commit_of(Operation::Append, vec![data_file(&table, "b", 5)]),
        )
        .await
        .unwrap();
        assert_eq!(v2.version, 2);
        assert_eq!(v2.summary_u64("total-records"), Some(15));
        assert_eq!(v2.summary_u64("total-data-files"), Some(2));
        assert_eq!(live_files(&store, &table, &v2).await.unwrap().len(), 2);
        assert_eq!(
            v2.current_snapshot().unwrap()["parent-snapshot-id"],
            v1.metadata["current-snapshot-id"]
        );
        assert_eq!(v2.metadata["snapshots"].as_array().unwrap().len(), 2);
        assert_eq!(v2.metadata["table-uuid"], v1.metadata["table-uuid"]);
        assert_eq!(
            v2.metadata["metadata-log"][0]["metadata-file"],
            "s3://bucket/layer/ns/inc/table/metadata/v1.metadata.json"
        );
        // The schema did not change, so it is not duplicated.
        assert_eq!(v2.metadata["schemas"].as_array().unwrap().len(), 1);

        let v3 = commit(
            &store,
            &table,
            Some(&v2),
            &schema,
            commit_of(Operation::Replace, vec![data_file(&table, "c", 7)]),
        )
        .await
        .unwrap();
        assert_eq!(v3.summary("operation"), Some("overwrite"));
        assert_eq!(v3.summary_u64("total-records"), Some(7));
        assert_eq!(v3.summary_u64("deleted-records"), Some(15));
        assert_eq!(
            live_files(&store, &table, &v3).await.unwrap(),
            vec![data_file(&table, "c", 7)]
        );
        // Earlier snapshots still describe their own files.
        assert_eq!(v3.metadata["snapshots"].as_array().unwrap().len(), 3);
        assert_eq!(latest_version(&store, &table).await.unwrap(), Some(3));
    }

    #[tokio::test]
    async fn the_snapshot_log_stays_in_time_order_when_a_clock_is_behind() {
        let store = store();
        let table = TableRef::new(&store, "ns", "inc");
        let schema = schema();
        let v1 = commit(
            &store,
            &table,
            None,
            &schema,
            commit_of(Operation::Append, vec![data_file(&table, "a", 1)]),
        )
        .await
        .unwrap();
        // The second writer's clock is an hour behind the first commit.
        let mut late = commit_of(Operation::Append, vec![data_file(&table, "b", 1)]);
        late.timestamp_ms -= 3_600_000;
        let v2 = commit(&store, &table, Some(&v1), &schema, late)
            .await
            .unwrap();
        let log: Vec<i64> = v2.metadata["snapshot-log"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["timestamp-ms"].as_i64().unwrap())
            .collect();
        assert_eq!(log, vec![1_700_000_000_000, 1_700_000_000_000]);
        assert!(log.windows(2).all(|pair| pair[0] <= pair[1]));
        assert_eq!(v2.metadata["last-updated-ms"], 1_700_000_000_000i64);
        assert_eq!(
            v2.current_snapshot().unwrap()["timestamp-ms"],
            1_700_000_000_000i64
        );
    }

    #[tokio::test]
    async fn two_writers_cannot_commit_the_same_version() {
        let store = store();
        let table = TableRef::new(&store, "ns", "inc");
        let schema = schema();
        let v1 = commit(
            &store,
            &table,
            None,
            &schema,
            commit_of(Operation::Append, vec![data_file(&table, "a", 1)]),
        )
        .await
        .unwrap();
        let winner = commit(
            &store,
            &table,
            Some(&v1),
            &schema,
            commit_of(Operation::Append, vec![data_file(&table, "b", 1)]),
        )
        .await
        .unwrap();
        let loser = commit(
            &store,
            &table,
            Some(&v1),
            &schema,
            commit_of(Operation::Append, vec![data_file(&table, "c", 1)]),
        )
        .await;
        assert!(matches!(loser, Err(ArchiveError::Conflict(_))), "{loser:?}");
        // The table is the winner's.
        let loaded = load(&store, &table).await.unwrap().unwrap();
        assert_eq!(loaded.metadata, winner.metadata);
        assert_eq!(live_files(&store, &table, &loaded).await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn row_delta_adds_position_deletes_and_schema_changes_add_a_schema() {
        let store = store();
        let table = TableRef::new(&store, "ns", "inc");
        let mut schema = schema();
        let v1 = commit(
            &store,
            &table,
            None,
            &schema,
            commit_of(Operation::Append, vec![data_file(&table, "a", 10)]),
        )
        .await
        .unwrap();
        schema
            .observe_row(json!({"added": 1}).as_object().unwrap(), None)
            .unwrap();
        let mut delta = commit_of(Operation::RowDelta, vec![data_file(&table, "b", 2)]);
        delta.delete_files = vec![TableFile {
            content: FileContent::PositionDeletes,
            path: table.uri("data/b-pos-deletes.parquet"),
            record_count: 3,
            file_size: 50,
        }];
        let v2 = commit(&store, &table, Some(&v1), &schema, delta)
            .await
            .unwrap();
        assert_eq!(v2.summary_u64("total-position-deletes"), Some(3));
        assert_eq!(v2.summary_u64("total-delete-files"), Some(1));
        assert_eq!(v2.metadata["schemas"].as_array().unwrap().len(), 2);
        assert_eq!(v2.metadata["current-schema-id"], 1);
        assert_eq!(v2.metadata["last-column-id"], schema.last_column_id());
        let files = live_files(&store, &table, &v2).await.unwrap();
        assert_eq!(
            files
                .iter()
                .filter(|f| f.content == FileContent::PositionDeletes)
                .count(),
            1
        );
        assert_eq!(files.len(), 3);
    }

    #[tokio::test]
    async fn paths_outside_the_table_are_refused() {
        let store = store();
        let table = TableRef::new(&store, "ns", "inc");
        assert_eq!(
            table
                .key_of("s3://bucket/layer/ns/inc/table/data/a.parquet")
                .unwrap(),
            "ns/inc/table/data/a.parquet"
        );
        assert!(table
            .key_of("s3://bucket/layer/other/table/data/a")
            .is_err());
        assert!(table
            .key_of("s3://bucket/layer/ns/inc/tablex/data/a")
            .is_err());
    }
}
