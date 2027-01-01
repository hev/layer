//! `_layer.json`: the per-namespace manifest, written by compare-and-swap.
//!
//! The manifest is the engine-independent home of a namespace's schema, plus
//! a cache of table facts whose authority is the Iceberg metadata. Every
//! write is a single-key CAS on the object's ETag: read, change one block,
//! write with `If-Match`; on conflict, re-read and reapply.
//!
//! Versioning: readers ignore unknown fields (and writers carry them through
//! a read-modify-write), and refuse a higher `formatVersion`. Additive
//! changes do not bump it.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::schema::NamespaceSchema;
use crate::store::{check_namespace, ArchiveError, ArchiveStore, Result};

pub const FORMAT_VERSION: u32 = 1;
pub const MANIFEST_FILE: &str = "_layer.json";
/// How many times a CAS is retried before the conflict is reported.
const CAS_ATTEMPTS: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Mode {
    /// Scheduled full exports; no change to the write path.
    Snapshot,
    /// Every write commits to the archive's log first (milestone 2).
    WriteAhead,
}

/// A cache of facts about the table; the Iceberg metadata is the authority.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableBlock {
    /// `iceberg`.
    pub format: String,
    /// Absolute table location (`s3://…/table`, `abfss://…/table`).
    pub location: String,
    /// `N` of the current `metadata/v<N>.metadata.json`.
    pub metadata_version: u64,
    pub snapshot_id: i64,
    /// Highest write sequence folded into the snapshot; 0 for a backfill.
    pub compacted_seq: i64,
    pub row_count: u64,
    pub logical_bytes: u64,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalBlock {
    /// Lowest write sequence still held as a WAL file; `None` in snapshot mode.
    #[serde(default)]
    pub first_retained_seq: Option<i64>,
    /// Last committed segment. Unreachable uploads are ignored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail: Option<crate::wal::SegmentRef>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// One engine this namespace has been loaded into.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineEntry {
    /// VectorStore name.
    pub store: String,
    /// Store kind: `luxir`, `turbopuffer`, ….
    pub kind: String,
    /// The engine's pinned version, from configuration.
    pub engine_version: String,
    /// A lower bound, never an exact claim: replay from it is idempotent.
    pub applied_seq: i64,
    pub loaded_at: String,
    pub loaded_from_snapshot: i64,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlobsBlock {
    /// Where page images and thumbnails live (`blobs/{ns}/{sha256}`); the
    /// archive is not self-contained without this prefix.
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub format_version: u32,
    pub namespace: String,
    /// Minted when the namespace is first archived; a recreated namespace
    /// gets a new one, so old and new history never mix.
    pub incarnation: String,
    pub created_at: String,
    pub mode: Mode,
    /// Bumped by every schema change.
    pub schema_version: u64,
    pub schema: NamespaceSchema,
    /// Every embedding profile set ever stamped on a row, by set id. Each
    /// value is the gateway's profile list, verbatim.
    #[serde(default)]
    pub embedding_profiles: BTreeMap<String, Value>,
    /// The set id in force when the manifest was last written, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_embedding_profiles: Option<String>,
    #[serde(default)]
    pub table: Option<TableBlock>,
    #[serde(default)]
    pub wal: WalBlock,
    #[serde(default)]
    pub engines: Vec<EngineEntry>,
    #[serde(default)]
    pub blobs: BlobsBlock,
    #[serde(default)]
    pub deleted_at: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// A fresh incarnation id: time-ordered and unique.
pub fn new_incarnation() -> String {
    uuid::Uuid::now_v7().simple().to_string()
}

/// The id of an embedding profile set: a short hash over its canonical JSON.
pub fn profile_set_id(profiles: &Value) -> String {
    let digest = Sha256::digest(crate::rows::canonical_json(profiles).as_bytes());
    let hex: String = digest.iter().take(4).map(|b| format!("{b:02x}")).collect();
    format!("p-{hex}")
}

impl Manifest {
    pub fn new(namespace: &str, schema: NamespaceSchema, created_at: String) -> Self {
        Self {
            format_version: FORMAT_VERSION,
            namespace: namespace.to_string(),
            incarnation: new_incarnation(),
            created_at,
            mode: Mode::Snapshot,
            schema_version: 1,
            schema,
            embedding_profiles: BTreeMap::new(),
            active_embedding_profiles: None,
            table: None,
            wal: WalBlock::default(),
            engines: Vec::new(),
            blobs: BlobsBlock::default(),
            deleted_at: None,
            extra: Map::new(),
        }
    }

    /// Record `profiles` as the active set and return its id; `None` clears it.
    pub fn set_embedding_profiles(&mut self, profiles: Option<&Value>) -> Option<String> {
        let id = profiles
            .filter(|p| !p.is_null() && p.as_array().is_none_or(|a| !a.is_empty()))
            .map(|profiles| {
                let id = profile_set_id(profiles);
                self.embedding_profiles
                    .entry(id.clone())
                    .or_insert_with(|| profiles.clone());
                id
            });
        self.active_embedding_profiles = id.clone();
        id
    }

    /// Insert or replace the entry for `entry.store`.
    pub fn upsert_engine(&mut self, entry: EngineEntry) {
        match self.engines.iter_mut().find(|e| e.store == entry.store) {
            Some(existing) => *existing = entry,
            None => self.engines.push(entry),
        }
    }

    pub fn parse(bytes: &[u8]) -> Result<Self> {
        // Check the version before the shape: a newer format may not parse.
        let raw: Value = serde_json::from_slice(bytes)
            .map_err(|error| ArchiveError::Corrupt(format!("{MANIFEST_FILE}: {error}")))?;
        let found = raw
            .get("formatVersion")
            .and_then(Value::as_u64)
            .ok_or_else(|| ArchiveError::Corrupt(format!("{MANIFEST_FILE} has no formatVersion")))?
            as u32;
        if found > FORMAT_VERSION {
            return Err(ArchiveError::UnsupportedFormat {
                found,
                supported: FORMAT_VERSION,
            });
        }
        serde_json::from_value(raw)
            .map_err(|error| ArchiveError::Corrupt(format!("{MANIFEST_FILE}: {error}")))
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec_pretty(self).expect("manifest serializes")
    }
}

/// The key prefix of one namespace: `<namespace>/`.
pub fn namespace_prefix(namespace: &str) -> String {
    format!("{namespace}/")
}

pub fn manifest_key(namespace: &str) -> String {
    format!("{namespace}/{MANIFEST_FILE}")
}

/// The manifest and the ETag it was read at.
#[derive(Clone, Debug)]
pub struct Versioned {
    pub manifest: Manifest,
    pub etag: String,
}

/// Read a namespace's manifest. `None` when the namespace is not archived.
pub async fn read(store: &ArchiveStore, namespace: &str) -> Result<Option<Versioned>> {
    check_namespace(namespace)?;
    let Some(object) = store
        .objects()
        .witness_get(&manifest_key(namespace))
        .await?
    else {
        return Ok(None);
    };
    Ok(Some(Versioned {
        manifest: Manifest::parse(&object.bytes)?,
        etag: object.etag,
    }))
}

/// Create the manifest. `Ok(false)` when one already exists.
pub async fn create(store: &ArchiveStore, manifest: &Manifest) -> Result<bool> {
    check_namespace(&manifest.namespace)?;
    Ok(store
        .objects()
        .witness_cas(
            &manifest_key(&manifest.namespace),
            None,
            manifest.to_bytes(),
        )
        .await?)
}

/// Replace the manifest exactly at `etag`. `Ok(false)` on a lost race.
pub async fn replace(store: &ArchiveStore, manifest: &Manifest, etag: &str) -> Result<bool> {
    Ok(store
        .objects()
        .witness_cas(
            &manifest_key(&manifest.namespace),
            Some(etag),
            manifest.to_bytes(),
        )
        .await?)
}

/// Read-modify-write under CAS. `change` is reapplied to the fresh manifest
/// after every lost race, so it must be a function of the manifest it is
/// given. Returns the manifest as written (or as read, when `change` left it
/// untouched).
pub async fn update<F>(store: &ArchiveStore, namespace: &str, mut change: F) -> Result<Manifest>
where
    F: FnMut(&mut Manifest) -> Result<()>,
{
    for _ in 0..CAS_ATTEMPTS {
        let Some(current) = read(store, namespace).await? else {
            return Err(ArchiveError::NotFound(format!(
                "namespace {namespace:?} has no archive manifest"
            )));
        };
        let mut next = current.manifest.clone();
        change(&mut next)?;
        if next == current.manifest {
            return Ok(next);
        }
        if replace(store, &next, &current.etag).await? {
            return Ok(next);
        }
    }
    Err(ArchiveError::Conflict(format!(
        "manifest of {namespace:?} kept changing; gave up after {CAS_ATTEMPTS} attempts"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::IdType;
    use serde_json::json;

    fn manifest() -> Manifest {
        let schema = NamespaceSchema::from_wire(
            &json!({"title": {"type": "string", "full_text_search": true}, "vector": "[4]f32"}),
            Some("cosine_distance"),
        )
        .unwrap();
        Manifest::new("contracts", schema, "2026-12-02T10:00:00Z".into())
    }

    #[test]
    fn serializes_the_documented_shape() {
        let mut manifest = manifest();
        manifest.table = Some(TableBlock {
            format: "iceberg".into(),
            location: "s3://b/layer/contracts/x/table".into(),
            metadata_version: 1,
            snapshot_id: 8123,
            compacted_seq: 0,
            row_count: 10,
            logical_bytes: 640,
            extra: Map::new(),
        });
        let set = manifest
            .set_embedding_profiles(Some(
                &json!([{"source": "text", "target": "vector", "model": "m"}]),
            ))
            .unwrap();
        manifest.upsert_engine(EngineEntry {
            store: "luxir-main".into(),
            kind: "luxir".into(),
            engine_version: "0.1.0".into(),
            applied_seq: 0,
            loaded_at: "2026-12-02T11:00:00Z".into(),
            loaded_from_snapshot: 8123,
            extra: Map::new(),
        });
        let value: Value = serde_json::from_slice(&manifest.to_bytes()).unwrap();
        assert_eq!(value["formatVersion"], 1);
        assert_eq!(value["namespace"], "contracts");
        assert_eq!(value["mode"], "snapshot");
        assert_eq!(value["schemaVersion"], 1);
        assert_eq!(value["schema"]["idType"], "string");
        assert_eq!(value["schema"]["vectors"]["vector"]["dimensions"], 4);
        assert_eq!(value["schema"]["arrowFieldIds"]["id"], 1);
        assert_eq!(value["table"]["metadataVersion"], 1);
        assert_eq!(value["table"]["compactedSeq"], 0);
        assert_eq!(value["table"]["logicalBytes"], 640);
        assert_eq!(value["wal"]["firstRetainedSeq"], Value::Null);
        assert_eq!(value["engines"][0]["appliedSeq"], 0);
        assert_eq!(value["engines"][0]["loadedFromSnapshot"], 8123);
        assert_eq!(value["engines"][0]["engineVersion"], "0.1.0");
        assert_eq!(value["deletedAt"], Value::Null);
        assert!(set.starts_with("p-") && set.len() == 10);
        assert_eq!(value["activeEmbeddingProfiles"], set.as_str());
        assert_eq!(value["embeddingProfiles"][&set][0]["model"], "m");
        assert_eq!(Manifest::parse(&manifest.to_bytes()).unwrap(), manifest);
    }

    #[test]
    fn unknown_fields_survive_a_rewrite_and_a_higher_version_is_refused() {
        let mut value: Value = serde_json::from_slice(&manifest().to_bytes()).unwrap();
        value["futureBlock"] = json!({"a": 1});
        value["schema"]["futureSchemaField"] = json!(true);
        value["wal"]["futureWalField"] = json!(7);
        let parsed = Manifest::parse(value.to_string().as_bytes()).unwrap();
        let rewritten: Value = serde_json::from_slice(&parsed.to_bytes()).unwrap();
        assert_eq!(rewritten["futureBlock"], json!({"a": 1}));
        assert_eq!(rewritten["schema"]["futureSchemaField"], true);
        assert_eq!(rewritten["wal"]["futureWalField"], 7);

        value["formatVersion"] = json!(2);
        // A newer format is refused even if it would not parse.
        value["schema"] = json!("moved elsewhere");
        match Manifest::parse(value.to_string().as_bytes()) {
            Err(ArchiveError::UnsupportedFormat {
                found: 2,
                supported: 1,
            }) => {}
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            Manifest::parse(b"{}"),
            Err(ArchiveError::Corrupt(_))
        ));
    }

    #[test]
    fn profile_set_ids_are_stable_and_sets_accumulate() {
        let a = json!([{"model": "m", "dims": 4}]);
        let reordered = json!([{"dims": 4, "model": "m"}]);
        assert_eq!(profile_set_id(&a), profile_set_id(&reordered));
        let mut manifest = manifest();
        let first = manifest.set_embedding_profiles(Some(&a)).unwrap();
        let second = manifest
            .set_embedding_profiles(Some(&json!([{"model": "n", "dims": 4}])))
            .unwrap();
        assert_ne!(first, second);
        // Every set ever stamped is kept.
        assert_eq!(manifest.embedding_profiles.len(), 2);
        assert_eq!(manifest.active_embedding_profiles, Some(second));
        assert_eq!(manifest.set_embedding_profiles(Some(&json!([]))), None);
        assert_eq!(manifest.set_embedding_profiles(None), None);
        assert_eq!(manifest.embedding_profiles.len(), 2);
    }

    #[test]
    fn engines_are_keyed_by_store() {
        let mut manifest = manifest();
        let entry = |seq| EngineEntry {
            store: "luxir-main".into(),
            kind: "luxir".into(),
            engine_version: "0.1.0".into(),
            applied_seq: seq,
            loaded_at: "t".into(),
            loaded_from_snapshot: 1,
            extra: Map::new(),
        };
        manifest.upsert_engine(entry(0));
        manifest.upsert_engine(entry(5));
        assert_eq!(manifest.engines.len(), 1);
        assert_eq!(manifest.engines[0].applied_seq, 5);
        assert_eq!(manifest.schema.id_type, IdType::String);
    }
}
