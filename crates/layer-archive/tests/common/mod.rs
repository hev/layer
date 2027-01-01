//! An in-memory engine that serves the slice of the wire the archive uses:
//! schema read, wire writes, a strong id-ordered scan, count and fetch-by-id
//! queries, and store-held embedding profiles.
#![allow(dead_code)]
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use async_trait::async_trait;
use serde_json::{json, Map, Value};
use vectorstore_core::models::{DocumentPage, DocumentResponse, IncludeAttributes};
use vectorstore_core::turbopuffer::{
    NamespaceMeta, PatchColumns, PatchDoc, TurbopufferClient, TurbopufferError,
    TurbopufferPassthroughResponse, TurbopufferQueryOutcome, TurbopufferWriteOutcome, UpsertDoc,
    EMBEDDING_PROFILES_KEY,
};

type Result<T> = std::result::Result<T, TurbopufferError>;

#[derive(Default)]
pub struct Namespace {
    pub schema: Map<String, Value>,
    pub rows: BTreeMap<String, Map<String, Value>>,
    pub profiles: Option<Value>,
}

#[derive(Default)]
pub struct FakeEngine {
    pub namespaces: Mutex<HashMap<String, Namespace>>,
    /// Scan pages served before the next one fails once; `None` never fails.
    pub scan_pages_before_failure: Mutex<Option<u64>>,
    /// How many of the next writes fail with a 503.
    pub failing_writes: Mutex<u64>,
    pub writes: AtomicU64,
    /// Corrupt the vector of this row id as it is written.
    pub corrupt_id: Mutex<Option<String>>,
    /// Report ids as numbers (a u64-id namespace).
    pub numeric_ids: bool,
    /// Calls to `prepare_strong_scan`.
    pub prepares: AtomicU64,
    /// The projection each scan page asked for.
    pub projections: Mutex<Vec<Option<Vec<String>>>>,
    /// Behave like a scan that drops the `vector` column whatever is asked.
    pub withhold_vectors: bool,
    /// Refuse a scan page that was not prepared first.
    pub require_prepare: bool,
}

fn ok(value: Value) -> Result<TurbopufferPassthroughResponse> {
    Ok(TurbopufferPassthroughResponse {
        status: 200,
        content_type: Some("application/json".into()),
        body: value.to_string().into_bytes(),
    })
}

fn status(status: u16, message: &str) -> Result<TurbopufferPassthroughResponse> {
    Ok(TurbopufferPassthroughResponse {
        status,
        content_type: Some("application/json".into()),
        body: json!({"status": "error", "error": message})
            .to_string()
            .into_bytes(),
    })
}

fn unused<T>() -> Result<T> {
    Err(TurbopufferError::Other("not used by the archive".into()))
}

impl FakeEngine {
    pub fn new() -> Self {
        Self::default()
    }

    /// Seed a namespace with a wire schema and rows (each with an `id`).
    pub fn seed(&self, namespace: &str, schema: Value, rows: Vec<Value>) {
        let mut namespaces = self.namespaces.lock().unwrap();
        let entry = namespaces.entry(namespace.to_string()).or_default();
        entry.schema = schema.as_object().unwrap().clone();
        for row in rows {
            let mut row = row.as_object().unwrap().clone();
            let id = match row.remove("id").unwrap() {
                Value::String(id) => id,
                other => other.to_string(),
            };
            entry.rows.insert(id, row);
        }
    }

    pub fn rows(&self, namespace: &str) -> BTreeMap<String, Map<String, Value>> {
        self.namespaces
            .lock()
            .unwrap()
            .get(namespace)
            .map(|ns| ns.rows.clone())
            .unwrap_or_default()
    }

    pub fn schema(&self, namespace: &str) -> Option<Value> {
        self.namespaces
            .lock()
            .unwrap()
            .get(namespace)
            .map(|ns| Value::Object(ns.schema.clone()))
    }

    fn wire_id(&self, id: &str) -> Value {
        if self.numeric_ids {
            json!(id.parse::<u64>().unwrap())
        } else {
            json!(id)
        }
    }

    fn write(&self, namespace: &str, body: &Value) -> Result<TurbopufferPassthroughResponse> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        {
            let mut failing = self.failing_writes.lock().unwrap();
            if *failing > 0 {
                *failing -= 1;
                return status(503, "engine is busy");
            }
        }
        let mut namespaces = self.namespaces.lock().unwrap();
        let entry = namespaces.entry(namespace.to_string()).or_default();
        if let Some(schema) = body.get("schema").and_then(Value::as_object) {
            for (name, definition) in schema {
                if let Some(existing) = entry.schema.get(name) {
                    if existing["type"] != definition["type"] {
                        return status(400, "attribute already exists with a different type");
                    }
                }
                entry.schema.insert(name.clone(), definition.clone());
            }
        }
        if let Some(profiles) = body.get(EMBEDDING_PROFILES_KEY) {
            entry.profiles = Some(profiles.clone());
        }
        let corrupt = self.corrupt_id.lock().unwrap().clone();
        for row in body["upsert_rows"].as_array().into_iter().flatten() {
            let mut row = row.as_object().unwrap().clone();
            let id = match row.remove("id").unwrap() {
                Value::String(id) => id,
                other => other.to_string(),
            };
            for name in row.keys() {
                if !entry.schema.contains_key(name) {
                    return status(400, &format!("attribute '{name}' has no schema"));
                }
            }
            if corrupt.as_deref() == Some(id.as_str()) {
                if let Some(first) = row
                    .get_mut("vector")
                    .and_then(Value::as_array_mut)
                    .and_then(|vector| vector.first_mut())
                {
                    *first = json!(first.as_f64().unwrap() + 0.25);
                }
            }
            entry.rows.insert(id, row);
        }
        ok(json!({"status": "OK"}))
    }

    fn query(&self, namespace: &str, body: &Value) -> Result<TurbopufferPassthroughResponse> {
        let namespaces = self.namespaces.lock().unwrap();
        let Some(entry) = namespaces.get(namespace) else {
            return status(404, "namespace was not found");
        };
        if body.get("aggregate_by").is_some() {
            return ok(json!({"aggregations": {"count": entry.rows.len()}}));
        }
        let wanted: Vec<String> = body["filters"][2]
            .as_array()
            .into_iter()
            .flatten()
            .map(|id| match id {
                Value::String(id) => id.clone(),
                other => other.to_string(),
            })
            .collect();
        let mut rows = Vec::new();
        for (id, row) in &entry.rows {
            if wanted.contains(id) {
                let mut row = row.clone();
                row.insert("id".into(), self.wire_id(id));
                rows.push(Value::Object(row));
            }
        }
        ok(json!({"rows": rows}))
    }
}

#[async_trait]
impl TurbopufferClient for FakeEngine {
    fn requires_native_wire(&self, _namespace: &str) -> bool {
        true
    }

    async fn passthrough(
        &self,
        method: &str,
        path: &str,
        _query: Option<&str>,
        body: Option<Value>,
    ) -> Result<TurbopufferPassthroughResponse> {
        let tail = path
            .strip_prefix("/v2/namespaces/")
            .or_else(|| path.strip_prefix("/v1/namespaces/"))
            .unwrap_or("");
        let (namespace, action) = tail.split_once('/').unwrap_or((tail, ""));
        let body = body.unwrap_or(Value::Null);
        match (method, action) {
            ("GET", "schema") => match self.schema(namespace) {
                Some(schema) => ok(schema),
                None => status(404, "namespace was not found"),
            },
            ("POST", "") => self.write(namespace, &body),
            ("POST", "query") => self.query(namespace, &body),
            _ => status(422, "unsupported"),
        }
    }

    async fn prepare_strong_scan(&self, _namespace: &str) -> Result<()> {
        self.prepares.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn scan_page_strong(
        &self,
        namespace: &str,
        cursor: Option<&str>,
        page_size: u32,
        _filters: Option<&Value>,
        include_attributes: Option<&[String]>,
    ) -> Result<DocumentPage> {
        self.projections
            .lock()
            .unwrap()
            .push(include_attributes.map(<[String]>::to_vec));
        if self.require_prepare && self.prepares.load(Ordering::SeqCst) == 0 {
            return Err(TurbopufferError::Other(
                "vector scan source schema must be independently prepared".into(),
            ));
        }
        {
            let mut left = self.scan_pages_before_failure.lock().unwrap();
            match *left {
                Some(0) => {
                    *left = None;
                    return Err(TurbopufferError::Other("scan interrupted".into()));
                }
                Some(pages) => *left = Some(pages - 1),
                None => {}
            }
        }
        let namespaces = self.namespaces.lock().unwrap();
        let Some(entry) = namespaces.get(namespace) else {
            return Err(TurbopufferError::NotFound(namespace.into()));
        };
        let mut documents: Vec<DocumentResponse> = entry
            .rows
            .iter()
            .filter(|(id, _)| cursor.is_none_or(|cursor| id.as_str() > cursor))
            .take(page_size as usize + 1)
            .map(|(id, row)| DocumentResponse {
                id: id.clone(),
                // Only what was asked for, as a real engine projects.
                attributes: row
                    .clone()
                    .into_iter()
                    .filter(|(name, _)| {
                        include_attributes.is_none_or(|names| names.contains(name))
                            && !(self.withhold_vectors && name == "vector")
                    })
                    .collect(),
            })
            .collect();
        let next_cursor = if documents.len() > page_size as usize {
            documents.truncate(page_size as usize);
            documents.last().map(|document| document.id.clone())
        } else {
            None
        };
        Ok(DocumentPage {
            documents,
            next_cursor,
        })
    }

    async fn embedding_profiles(&self, namespace: &str) -> Result<Option<Value>> {
        Ok(self
            .namespaces
            .lock()
            .unwrap()
            .get(namespace)
            .and_then(|ns| ns.profiles.clone()))
    }

    async fn hint_cache_warm(&self, _namespace: &str) -> Result<()> {
        unused()
    }
    async fn upsert(&self, _: &str, _: &[UpsertDoc]) -> Result<TurbopufferWriteOutcome> {
        unused()
    }
    async fn patch(&self, _: &str, _: &[PatchDoc]) -> Result<TurbopufferWriteOutcome> {
        unused()
    }
    async fn patch_columns(&self, _: &str, _: &PatchColumns) -> Result<TurbopufferWriteOutcome> {
        unused()
    }
    async fn delete(&self, _: &str, _: &[String]) -> Result<TurbopufferWriteOutcome> {
        unused()
    }
    async fn query(
        &self,
        _: &str,
        _: &[f64],
        _: u32,
        _: Option<&Value>,
        _: Option<&IncludeAttributes>,
    ) -> Result<TurbopufferQueryOutcome> {
        unused()
    }
    async fn ranked_query(
        &self,
        _: &str,
        _: &Value,
        _: u32,
        _: Option<&Value>,
        _: Option<&IncludeAttributes>,
    ) -> Result<TurbopufferQueryOutcome> {
        unused()
    }
    async fn multi_ranked_query(&self, _: &str, _: &[Value], _: Option<&Value>) -> Result<Value> {
        unused()
    }
    async fn fetch(&self, _: &str, _: &str) -> Result<Option<DocumentResponse>> {
        unused()
    }
    async fn fetch_many(&self, _: &str, _: &[String]) -> Result<HashMap<String, DocumentResponse>> {
        unused()
    }
    async fn fetch_vector(&self, _: &str, _: &str) -> Result<Option<Vec<f64>>> {
        unused()
    }
    async fn scan_page(
        &self,
        _: &str,
        _: Option<&str>,
        _: u32,
        _: Option<&Value>,
        _: Option<&[String]>,
    ) -> Result<DocumentPage> {
        unused()
    }
    async fn head_namespace(&self, _: &str) -> Result<NamespaceMeta> {
        unused()
    }
}
