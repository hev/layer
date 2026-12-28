pub const SEARCH_CAPABILITIES: crate::capabilities::Capabilities =
    crate::capabilities::Capabilities {
        kind: "search",
        coverage: search_coverage,
        // RFC 0117 declarations table: gateway-resolved embed on one attribute.
        limits: crate::capabilities::SchemaLimits {
            embed: crate::capabilities::Coverage::approximate(
                "Gateway-resolved only; one embedded attribute per namespace",
            ),
            max_gateway_embed_attributes: Some(1),
            max_full_text_search_fields: None,
            max_vector_fields: None,
        },
        blobs: crate::capabilities::BlobStorage::NONE,
    };

fn search_coverage(feature: crate::capabilities::WireFeature) -> crate::capabilities::Coverage {
    use crate::capabilities::{Coverage, WireFeature::*};
    match feature {
                DeleteIds | Fetch | Dense | Fts | Hybrid | Projection
                | ScalarFilters | ArrayFilters | MultiVector | OrderedScan | Facet
                | DeleteByFilter | ImportArrow | Warm | NearestToId | Temporal | LegBreakdown
                | Collapse | Auto | Threads | MultiQuery => Coverage::supported(),
                UpsertRows | UpsertColumns => Coverage::approximate(
                    "Rows without vectors use a one-dimensional placeholder; reserved attributes are omitted.",
                ),
                Aggregate => Coverage::approximate(
                    "Count and Count(id), optionally grouped by scalar attributes; no other aggregates or array grouping.",
                ),
                NamespaceCrud => Coverage::approximate("Namespace listing, metadata reads, and delete; schema changes are unavailable."),
                AdvancedFilters => Coverage::approximate(
                    "Scalar Glob and NotGlob with * and ? wildcards; other advanced filters are unavailable.",
                ),
                Fuzzy => Coverage::approximate("Auto fuzziness is clamped to exact-only; explicit numeric fuzziness is forwarded."),
                DistanceMetric => Coverage::approximate(
                    "Cosine or squared Euclidean fixed at namespace creation; multivector requires cosine.",
                ),
                PatchRows => {
                    Coverage::approximate("Read/merge/upsert; not an atomic upstream patch.")
                }
                PatchColumns => {
                    Coverage::approximate("Read/merge/upsert; not an atomic upstream patch.")
                }
                Consistency => Coverage::approximate(
                    "Row-count settling heuristic; no vendor indexing backlog.",
                ),
                Snapshots => {
                    Coverage::approximate("Facet-based snapshots use heuristic stability.")
                }
                Udf => Coverage::approximate("Completion markers remain cache-only."),
                Embed => Coverage::approximate(
                    "Gateway-resolved embedding only; native schema passthrough is unavailable.",
                ),
                Branch => Coverage::unsupported_because(crate::capabilities::NO_NATIVE_BRANCH),
                Search => Coverage::approximate(
                    "One full-text attribute (the engine's text column). Fuzzy matching is whole-query, so at most one fuzzy leg runs and none at edit distance 0; auto fuzziness is clamped to exact-only.",
                ),
                _ => Coverage::unsupported(),
            }
}

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use futures::{stream, StreamExt, TryStreamExt};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::capabilities::{unsupported_by_store, StoreRejection, WireFeature};
use crate::models::{
    DocumentPage, DocumentResponse, FieldValueResult, IncludeAttributes, QueryResult,
};
use crate::turbopuffer::{
    IndexStatus, MockTurbopufferClient, NamespaceMeta, PatchColumns, PatchDoc, TurbopufferClient,
    TurbopufferError, TurbopufferPassthroughResponse, TurbopufferQueryOutcome,
    TurbopufferWriteOutcome, UpsertDoc,
};

#[derive(Clone)]
pub struct HttpSearchClient {
    client: reqwest::Client,
    base_url: String,
    fts: Arc<FtsIndexTracker>,
    fts_build_timeout: Duration,
}

const SEARCH_SCAN_PAGE_SIZE_MAX: u32 = 500;
const NAMESPACE_METADATA_CONCURRENCY: usize = 16;
const FTS_INDEX_BUILD_TIMEOUT: Duration = Duration::from_secs(120);
const FTS_POLL_INITIAL_DELAY: Duration = Duration::from_millis(25);
const FTS_POLL_MAX_DELAY: Duration = Duration::from_millis(500);

#[derive(Default)]
struct FtsIndexState {
    write_gen: u64,
    indexed_gen: Option<u64>,
}

#[derive(Default)]
struct NamespaceFtsEntry {
    build_lock: tokio::sync::Mutex<()>,
    state: StdMutex<FtsIndexState>,
}

impl NamespaceFtsEntry {
    fn is_clean(&self) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.indexed_gen == Some(state.write_gen)
    }

    fn write_gen(&self) -> u64 {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.write_gen
    }

    fn mark_dirty(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.write_gen = state.write_gen.saturating_add(1);
    }

    fn mark_indexed(&self, generation: u64) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.indexed_gen = Some(generation);
    }
}

#[derive(Default)]
struct FtsIndexTracker {
    namespaces: StdMutex<HashMap<String, Arc<NamespaceFtsEntry>>>,
}

impl FtsIndexTracker {
    fn entry(&self, namespace: &str) -> Arc<NamespaceFtsEntry> {
        let mut guard = self.namespaces.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            guard
                .entry(namespace.to_owned())
                .or_insert_with(|| Arc::new(NamespaceFtsEntry::default())),
        )
    }

    fn is_clean(&self, namespace: &str) -> bool {
        let guard = self.namespaces.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(namespace).is_some_and(|entry| entry.is_clean())
    }

    fn mark_dirty(&self, namespace: &str) {
        self.entry(namespace).mark_dirty();
    }

    fn remove(&self, namespace: &str) {
        let mut guard = self.namespaces.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(namespace);
    }
}

/// Encode a single path segment for `hev/search` routes (`/ns/{namespace}/...`).
/// Valid Turbopuffer / `hev/search` namespaces (`1..=128` ASCII `[A-Za-z0-9._-]`,
/// excluding `.` and `..`) pass through unchanged; dot-traversal segments and
/// reserved/control characters are percent-encoded so they cannot alter URL
/// path resolution before reaching `hev/search` validation.
fn encoded_namespace_segment(namespace: &str) -> String {
    if matches!(namespace, "." | "..") {
        return percent_encoding::utf8_percent_encode(
            namespace,
            percent_encoding::NON_ALPHANUMERIC,
        )
        .to_string();
    }
    const SEGMENT_SET: &percent_encoding::AsciiSet = &percent_encoding::CONTROLS
        .add(b' ')
        .add(b'"')
        .add(b'#')
        .add(b'%')
        .add(b'/')
        .add(b'<')
        .add(b'>')
        .add(b'?')
        .add(b'`')
        .add(b'{')
        .add(b'}');
    percent_encoding::utf8_percent_encode(namespace, SEGMENT_SET).to_string()
}

/// Largest `limit` the Search `scalar-query` endpoint accepts.
const SCALAR_QUERY_LIMIT_MAX: u32 = 10_000;

/// Carries a validated wire ID through the string-keyed portable write plan.
/// Search consumes this field before sending attributes to the engine.
pub const WIRE_ID_ATTR: &str = "_hevlayer_search_wire_id";

/// The exclusive Search listing cursor for a namespace visible to the caller.
pub fn namespace_list_cursor(namespace: &str) -> String {
    URL_SAFE_NO_PAD.encode(namespace)
}

pub struct MockSearchClient {
    inner: MockTurbopufferClient,
    delete_filters: tokio::sync::RwLock<Vec<Value>>,
}

impl Default for MockSearchClient {
    fn default() -> Self {
        Self::new()
    }
}

impl MockSearchClient {
    pub fn new() -> Self {
        Self {
            inner: MockTurbopufferClient::new(),
            delete_filters: tokio::sync::RwLock::new(Vec::new()),
        }
    }

    pub async fn delete_filters(&self) -> Vec<Value> {
        self.delete_filters.read().await.clone()
    }
}

#[async_trait]
impl TurbopufferClient for MockSearchClient {
    fn capabilities(&self) -> crate::capabilities::Capabilities {
        SEARCH_CAPABILITIES
    }

    async fn passthrough(
        &self,
        method: &str,
        path: &str,
        _query: Option<&str>,
        body: Option<Value>,
    ) -> Result<TurbopufferPassthroughResponse, TurbopufferError> {
        Ok(reject_wire_operation(method, path, body.as_ref()))
    }

    async fn delete_namespace(
        &self,
        namespace: &str,
    ) -> Result<TurbopufferPassthroughResponse, TurbopufferError> {
        self.inner.delete_namespace(namespace).await
    }

    async fn hint_cache_warm(&self, namespace: &str) -> Result<(), TurbopufferError> {
        self.inner.hint_cache_warm(namespace).await
    }

    async fn upsert(
        &self,
        namespace: &str,
        docs: &[UpsertDoc],
    ) -> Result<TurbopufferWriteOutcome, TurbopufferError> {
        self.inner.upsert(namespace, docs).await
    }

    async fn patch(
        &self,
        namespace: &str,
        docs: &[PatchDoc],
    ) -> Result<TurbopufferWriteOutcome, TurbopufferError> {
        self.inner.patch(namespace, docs).await
    }

    async fn patch_columns(
        &self,
        namespace: &str,
        columns: &PatchColumns,
    ) -> Result<TurbopufferWriteOutcome, TurbopufferError> {
        self.inner.patch_columns(namespace, columns).await
    }

    async fn delete(
        &self,
        namespace: &str,
        ids: &[String],
    ) -> Result<TurbopufferWriteOutcome, TurbopufferError> {
        self.inner.delete(namespace, ids).await
    }

    async fn delete_by_filter(
        &self,
        _namespace: &str,
        filters: &Value,
    ) -> Result<TurbopufferWriteOutcome, TurbopufferError> {
        self.delete_filters.write().await.push(filters.clone());
        Ok(TurbopufferWriteOutcome {
            billing: Some(json!({})),
        })
    }

    async fn query(
        &self,
        namespace: &str,
        vector: &[f64],
        top_k: u32,
        filters: Option<&Value>,
        include_attributes: Option<&IncludeAttributes>,
    ) -> Result<TurbopufferQueryOutcome, TurbopufferError> {
        self.inner
            .query(namespace, vector, top_k, filters, include_attributes)
            .await
    }

    async fn ranked_query(
        &self,
        namespace: &str,
        rank_by: &Value,
        top_k: u32,
        filters: Option<&Value>,
        include_attributes: Option<&IncludeAttributes>,
    ) -> Result<TurbopufferQueryOutcome, TurbopufferError> {
        self.inner
            .ranked_query(namespace, rank_by, top_k, filters, include_attributes)
            .await
    }

    async fn multi_ranked_query(
        &self,
        namespace: &str,
        legs: &[Value],
        rerank_by: Option<&Value>,
    ) -> Result<Value, TurbopufferError> {
        self.inner
            .multi_ranked_query(namespace, legs, rerank_by)
            .await
    }

    async fn fetch(
        &self,
        namespace: &str,
        id: &str,
    ) -> Result<Option<DocumentResponse>, TurbopufferError> {
        self.inner.fetch(namespace, id).await
    }

    async fn fetch_many(
        &self,
        namespace: &str,
        ids: &[String],
    ) -> Result<HashMap<String, DocumentResponse>, TurbopufferError> {
        self.inner.fetch_many(namespace, ids).await
    }

    async fn fetch_vector(
        &self,
        namespace: &str,
        id: &str,
    ) -> Result<Option<Vec<f64>>, TurbopufferError> {
        self.inner.fetch_vector(namespace, id).await
    }

    async fn scan_page(
        &self,
        namespace: &str,
        cursor: Option<&str>,
        page_size: u32,
        filters: Option<&Value>,
        include_attributes: Option<&[String]>,
    ) -> Result<DocumentPage, TurbopufferError> {
        self.inner
            .scan_page(namespace, cursor, page_size, filters, include_attributes)
            .await
    }

    async fn facet(
        &self,
        namespace: &str,
        filters: Option<&Value>,
        field: &str,
        top: usize,
    ) -> Result<Vec<FieldValueResult>, TurbopufferError> {
        self.inner.facet(namespace, filters, field, top).await
    }

    async fn head_namespace(&self, namespace: &str) -> Result<NamespaceMeta, TurbopufferError> {
        self.inner.head_namespace(namespace).await
    }
}

impl HttpSearchClient {
    pub fn new(api_key: Option<&str>, base_url: &str) -> Self {
        let mut headers = reqwest::header::HeaderMap::new();
        if let Some(api_key) = api_key.map(str::trim).filter(|key| !key.is_empty()) {
            headers.insert(
                reqwest::header::AUTHORIZATION,
                reqwest::header::HeaderValue::from_str(&format!("Bearer {api_key}"))
                    .expect("invalid search API key"),
            );
        }
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .build()
            .expect("failed to build reqwest client");
        Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            fts: Arc::new(FtsIndexTracker::default()),
            fts_build_timeout: FTS_INDEX_BUILD_TIMEOUT,
        }
    }

    #[cfg(test)]
    fn with_fts_build_timeout(mut self, timeout: Duration) -> Self {
        self.fts_build_timeout = timeout;
        self
    }

    fn unsupported(method: &str) -> TurbopufferError {
        TurbopufferError::Other(format!(
            "UnsupportedByStore: search backend does not support {method}"
        ))
    }

    async fn post_json(&self, path: &str, body: &Value) -> Result<Value, TurbopufferError> {
        let resp = self
            .client
            .post(format!("{}{}", self.base_url, path))
            .json(body)
            .send()
            .await
            .map_err(|e| TurbopufferError::Other(e.to_string()))?;
        json_response(resp).await
    }

    async fn get_json(&self, path: &str) -> Result<Value, TurbopufferError> {
        let resp = self
            .client
            .get(format!("{}{}", self.base_url, path))
            .send()
            .await
            .map_err(|e| TurbopufferError::Other(e.to_string()))?;
        json_response(resp).await
    }

    async fn namespace_info(&self, namespace: &str) -> Result<Value, TurbopufferError> {
        let name = encoded_namespace_segment(namespace);
        self.get_json(&format!("/ns/{name}")).await
    }

    /// Ensure the native `hev/search` FTS index (`POST /ns/{ns}/fts-index`) is
    /// built and ready for `namespace` before executing a BM25 or HybridText
    /// query. Concurrent callers on the same namespace coalesce behind a
    /// per-namespace lock, and clean namespaces return without any HTTP call.
    async fn ensure_fts_index(&self, namespace: &str) -> Result<(), TurbopufferError> {
        if self.fts.is_clean(namespace) {
            return Ok(());
        }
        let entry = self.fts.entry(namespace);
        let _guard = entry.build_lock.lock().await;
        if entry.is_clean() {
            return Ok(());
        }
        let target_gen = entry.write_gen();
        if target_gen == 0 {
            match self.namespace_info(namespace).await {
                Ok(info) => match info.get("has_fts_index") {
                    Some(Value::Bool(true)) | None => {
                        entry.mark_indexed(target_gen);
                        return Ok(());
                    }
                    Some(Value::Bool(false))
                        if info.get("row_count").and_then(Value::as_u64) == Some(0) =>
                    {
                        return Ok(());
                    }
                    _ => {}
                },
                Err(TurbopufferError::Response(response)) if response.status == 404 => {
                    return Ok(());
                }
                Err(error) => return Err(error),
            }
        }

        let name = encoded_namespace_segment(namespace);
        let accepted = match self
            .post_json(&format!("/ns/{name}/fts-index"), &json!({}))
            .await
        {
            Ok(body) => body,
            Err(TurbopufferError::Response(response)) if response.status == 404 => {
                return Ok(());
            }
            Err(TurbopufferError::Response(response))
                if response.status == 400
                    && String::from_utf8_lossy(&response.body)
                        .contains("no data has been upserted yet") =>
            {
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        if let Some(operation_id) = accepted.get("operation_id").and_then(Value::as_str) {
            self.wait_for_operation(namespace, operation_id).await?;
        }
        entry.mark_indexed(target_gen);
        Ok(())
    }

    async fn wait_for_operation(
        &self,
        namespace: &str,
        operation_id: &str,
    ) -> Result<(), TurbopufferError> {
        let deadline = Instant::now() + self.fts_build_timeout;
        let op_seg = encoded_namespace_segment(operation_id);
        let mut delay = FTS_POLL_INITIAL_DELAY;
        loop {
            match self.get_json(&format!("/operations/{op_seg}")).await {
                Ok(status) => match status.get("status").and_then(Value::as_str) {
                    Some("succeeded") => return Ok(()),
                    Some("running") => {
                        let now = Instant::now();
                        if now >= deadline {
                            return Err(TurbopufferError::Other(format!(
                                "Search FTS index build timed out after {:?} for namespace {namespace}",
                                self.fts_build_timeout
                            )));
                        }
                        let remaining = deadline.saturating_duration_since(now);
                        tokio::time::sleep(delay.min(remaining)).await;
                        delay = (delay * 2).min(FTS_POLL_MAX_DELAY);
                    }
                    other => {
                        let detail = status
                            .get("error")
                            .and_then(Value::as_str)
                            .unwrap_or("unknown error");
                        return Err(TurbopufferError::Other(format!(
                            "Search FTS index build failed for namespace {namespace} (status={other:?}): {detail}"
                        )));
                    }
                },
                Err(TurbopufferError::Response(response)) if response.status == 404 => {
                    if let Ok(info) = self.namespace_info(namespace).await {
                        if info.get("has_fts_index") == Some(&Value::Bool(true)) {
                            return Ok(());
                        }
                    }
                    return Err(TurbopufferError::Response(response));
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn namespace_page(&self, query: Option<&str>) -> Result<Value, TurbopufferError> {
        let mut url = reqwest::Url::parse(&self.base_url)
            .map_err(|e| TurbopufferError::Other(e.to_string()))?;
        url.set_query(query);
        let params: HashMap<_, _> = url.query_pairs().into_owned().collect();
        let prefix = params.get("prefix").map(String::as_str).unwrap_or("");
        let cursor = params
            .get("cursor")
            .filter(|cursor| !cursor.is_empty())
            .map(|cursor| {
                URL_SAFE_NO_PAD
                    .decode(cursor)
                    .ok()
                    .and_then(|bytes| String::from_utf8(bytes).ok())
                    .ok_or_else(|| {
                        TurbopufferError::from_status(
                            reqwest::StatusCode::BAD_REQUEST,
                            r#"{"error":"invalid Search namespace cursor"}"#,
                        )
                    })
            })
            .transpose()?;
        let page_size = match params.get("page_size") {
            Some(size) => match size.parse::<usize>() {
                Ok(size @ 1..=1000) => size,
                _ => {
                    return Err(TurbopufferError::from_status(
                        reqwest::StatusCode::BAD_REQUEST,
                        r#"{"error":"page_size must be between 1 and 1000"}"#,
                    ))
                }
            },
            None => 100,
        };

        #[derive(Deserialize)]
        struct NativeNamespaceList {
            namespaces: Vec<String>,
        }
        let NativeNamespaceList { mut namespaces } =
            serde_json::from_value(self.get_json("/ns").await?)
                .map_err(|e| TurbopufferError::Other(e.to_string()))?;
        namespaces.sort_unstable();
        namespaces.dedup();
        // A Search storage prefix can remain after its table has been deleted.
        // Check candidates in order and fetch only enough for this page plus
        // one live namespace to determine whether a continuation exists.
        let candidates = namespaces.into_iter().filter(|name| {
            name.starts_with(prefix)
                && cursor
                    .as_deref()
                    .is_none_or(|cursor| name.as_str() > cursor)
        });
        let mut checks = stream::iter(candidates)
            .map(|name| async move {
                match self.namespace_info(&name).await {
                    Ok(_) => Ok(Some(name)),
                    Err(TurbopufferError::Response(response)) if response.status == 404 => Ok(None),
                    Err(error) => Err(error),
                }
            })
            .buffered(NAMESPACE_METADATA_CONCURRENCY);

        let mut names = Vec::new();
        while let Some(name) = checks.try_next().await? {
            names.extend(name);
            if names.len() > page_size {
                break;
            }
        }
        let next_cursor = if names.len() > page_size {
            names.pop();
            names.last().map(|name| namespace_list_cursor(name))
        } else {
            None
        };
        Ok(json!({
            "namespaces": names.into_iter().map(|id| json!({"id": id})).collect::<Vec<_>>(),
            "next_cursor": next_cursor,
        }))
    }

    async fn fetch_full_row(
        &self,
        namespace: &str,
        id: &str,
    ) -> Result<Option<SearchListRow>, TurbopufferError> {
        let filter = id_eq_filter(id);
        let page = self.list_page(namespace, None, 1, Some(&filter)).await?;
        Ok(page.rows.into_iter().find(|row| row.id.as_string() == id))
    }

    async fn list_page(
        &self,
        namespace: &str,
        cursor: Option<&str>,
        limit: usize,
        filter: Option<&str>,
    ) -> Result<SearchListPage, TurbopufferError> {
        let name = encoded_namespace_segment(namespace);
        let mut url = reqwest::Url::parse(&format!("{}/ns/{name}/list", self.base_url))
            .map_err(|e| TurbopufferError::Other(e.to_string()))?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("limit", &limit.to_string());
            query.append_pair("order", "asc");
            if let Some(cursor) = cursor {
                query.append_pair("cursor", cursor);
            }
            if let Some(filter) = filter {
                query.append_pair("filter", filter);
            }
        }
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| TurbopufferError::Other(e.to_string()))?;
        let body = json_response(resp).await?;
        let mut page: SearchListPage =
            serde_json::from_value(body).map_err(|e| TurbopufferError::Other(e.to_string()))?;
        for row in &mut page.rows {
            row.attributes = std::mem::take(&mut row.attributes)
                .into_iter()
                .map(|(name, value)| (decode_attr_name(&name).into_owned(), value))
                .collect();
        }
        Ok(page)
    }
}

#[async_trait]
impl TurbopufferClient for HttpSearchClient {
    fn capabilities(&self) -> crate::capabilities::Capabilities {
        SEARCH_CAPABILITIES
    }

    async fn passthrough(
        &self,
        method: &str,
        path: &str,
        query: Option<&str>,
        body: Option<Value>,
    ) -> Result<TurbopufferPassthroughResponse, TurbopufferError> {
        // Translate the request body. SDK hints in the query string stay at the gateway.
        if let (Some(namespace), Some(body)) =
            (wire_namespace(method, path, "/query"), body.as_ref())
        {
            let namespace = percent_encoding::percent_decode_str(namespace).decode_utf8_lossy();
            return match self.wire_query(&namespace, body).await {
                Ok(body) => Ok(json_wire_response(200, body)),
                Err(TurbopufferError::Other(message))
                    if message.starts_with("UnsupportedByStore:") =>
                {
                    let rejection = StoreRejection::parse(&message);
                    Ok(wire_rejection(
                        path,
                        rejection.as_ref().map_or("filters", |error| error.feature),
                        &message,
                    ))
                }
                Err(TurbopufferError::Response(response)) => Ok(response),
                Err(error) => Err(error),
            };
        }
        if method == "GET" {
            let response = match path {
                "/v1/namespaces" => Some(self.namespace_page(query).await),
                path => {
                    let name = path
                        .strip_prefix("/v1/namespaces/")
                        .and_then(|tail| tail.strip_suffix("/metadata"))
                        .filter(|name| !name.is_empty() && !name.contains('/'));
                    if let Some(name) = name {
                        let name = percent_encoding::percent_decode_str(name).decode_utf8_lossy();
                        Some(
                            self.namespace_info(&name)
                                .await
                                .map(|info| wire_metadata(&name, &info)),
                        )
                    } else {
                        None
                    }
                }
            };
            if let Some(response) = response {
                return match response {
                    Ok(body) => Ok(TurbopufferPassthroughResponse {
                        status: 200,
                        content_type: Some("application/json".to_owned()),
                        body: serde_json::to_vec(&body).expect("JSON value serializes"),
                    }),
                    Err(TurbopufferError::Response(response)) => Ok(response),
                    Err(error) => Err(error),
                };
            }
        }
        Ok(reject_wire_operation(method, path, body.as_ref()))
    }

    async fn delete_namespace(
        &self,
        namespace: &str,
    ) -> Result<TurbopufferPassthroughResponse, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::NamespaceCrud)?;
        let name = encoded_namespace_segment(namespace);
        let resp = self
            .client
            .delete(format!("{}/ns/{name}", self.base_url))
            .send()
            .await
            .map_err(|e| TurbopufferError::Other(e.to_string()))?;
        let response = raw_response(resp).await?;
        self.fts.remove(namespace);
        Ok(response)
    }

    async fn hint_cache_warm(&self, namespace: &str) -> Result<(), TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::Warm)?;
        let name = encoded_namespace_segment(namespace);
        self.post_json(&format!("/ns/{name}/warmup"), &json!({ "queries": [] }))
            .await?;
        Ok(())
    }

    async fn upsert(
        &self,
        namespace: &str,
        docs: &[UpsertDoc],
    ) -> Result<TurbopufferWriteOutcome, TurbopufferError> {
        self.upsert_with_distance_metric(namespace, docs, None)
            .await
    }

    async fn upsert_with_distance_metric(
        &self,
        namespace: &str,
        docs: &[UpsertDoc],
        distance_metric: Option<&Value>,
    ) -> Result<TurbopufferWriteOutcome, TurbopufferError> {
        let distance_metric = distance_metric.map(engine_distance_metric).transpose()?;
        self.capabilities()
            .require(crate::capabilities::WireFeature::UpsertRows)?;
        let rows = docs
            .iter()
            .map(|doc| {
                let text = doc
                    .attributes
                    .get("text")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned);
                let vector = doc.vector.clone().or_else(|| match &doc.vectors {
                    Some(vectors) if text.is_none() => vectors.first().cloned(),
                    _ => Some(vec![0.0]),
                });
                let mut row = serde_json::Map::new();
                let id = match doc.attributes.get(WIRE_ID_ATTR) {
                    Some(id) if id.is_u64() => id.clone(),
                    Some(_) => {
                        return Err(TurbopufferError::from_status(
                            reqwest::StatusCode::BAD_REQUEST,
                            r#"{"error":"Search numeric IDs must be unsigned 64-bit integers"}"#,
                        ))
                    }
                    None => Value::String(doc.id.clone()),
                };
                row.insert("id".to_string(), id);
                if let Some(vector) = vector {
                    row.insert(
                        "vector".to_string(),
                        serde_json::to_value(vector).unwrap_or(Value::Null),
                    );
                }
                if let Some(vectors) = &doc.vectors {
                    row.insert(
                        "vectors".to_string(),
                        serde_json::to_value(vectors).unwrap_or(Value::Null),
                    );
                }
                if let Some(text) = text {
                    row.insert("text".to_string(), Value::String(text));
                }
                row.insert(
                    "attributes".to_string(),
                    Value::Object(
                        doc.attributes
                            .iter()
                            .filter(|(key, _)| {
                                let key = key.as_str();
                                key != "text" && !key.starts_with("_hevlayer_")
                            })
                            .map(|(key, value)| (encode_attr_name(key).into_owned(), value.clone()))
                            .collect(),
                    ),
                );
                Ok(Value::Object(row))
            })
            .collect::<Result<Vec<_>, TurbopufferError>>()?;
        let has_text = docs
            .iter()
            .any(|doc| doc.attributes.get("text").and_then(Value::as_str).is_some());
        let mut request = json!({ "rows": rows });
        if let Some(metric) = distance_metric {
            request["distance_metric"] = json!(metric);
        }
        let name = encoded_namespace_segment(namespace);
        let body = self
            .post_json(&format!("/ns/{name}/upsert"), &request)
            .await?;
        if has_text {
            self.fts.mark_dirty(namespace);
        }
        Ok(TurbopufferWriteOutcome {
            billing: billing_from_body(&body),
        })
    }

    async fn import_arrow(
        &self,
        namespace: &str,
        content_type: &str,
        body: Vec<u8>,
    ) -> Result<TurbopufferPassthroughResponse, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::ImportArrow)?;
        let name = encoded_namespace_segment(namespace);
        let resp = self
            .client
            .post(format!("{}/ns/{name}/import", self.base_url))
            .header(reqwest::header::CONTENT_TYPE, content_type)
            .body(body)
            .send()
            .await
            .map_err(|e| TurbopufferError::Other(e.to_string()))?;
        let response = raw_response(resp).await?;
        self.fts.mark_dirty(namespace);
        Ok(response)
    }

    async fn patch(
        &self,
        namespace: &str,
        docs: &[PatchDoc],
    ) -> Result<TurbopufferWriteOutcome, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::PatchRows)?;
        let mut upserts = Vec::with_capacity(docs.len());
        for doc in docs {
            // Turbopuffer ignores a patch whose row does not exist.
            let Some(mut row) = self.fetch_full_row(namespace, &doc.id).await? else {
                continue;
            };
            for (key, value) in &doc.attributes {
                row.attributes.insert(key.clone(), value.clone());
            }
            upserts.push(row.into_upsert_doc());
        }
        if upserts.is_empty() {
            return Ok(TurbopufferWriteOutcome { billing: None });
        }
        self.upsert(namespace, &upserts).await
    }

    async fn patch_columns(
        &self,
        namespace: &str,
        columns: &PatchColumns,
    ) -> Result<TurbopufferWriteOutcome, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::PatchColumns)?;
        let docs = (0..columns.ids.len())
            .map(|idx| {
                let attributes = columns
                    .columns
                    .iter()
                    .filter_map(|(name, values)| {
                        values.get(idx).map(|value| (name.clone(), value.clone()))
                    })
                    .collect();
                PatchDoc {
                    id: columns.ids[idx].clone(),
                    attributes,
                }
            })
            .collect::<Vec<_>>();
        self.patch(namespace, &docs).await
    }

    async fn delete(
        &self,
        namespace: &str,
        ids: &[String],
    ) -> Result<TurbopufferWriteOutcome, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::DeleteIds)?;
        let numeric = ids.iter().any(|id| id.parse::<u64>().is_ok())
            && self.namespace_info(namespace).await?["id_type"] == "u64";
        let request = if numeric {
            // Search's native ID delete renders numbers as untyped SQL
            // literals. Cast explicitly to cover the full UInt64 range.
            let ids = ids
                .iter()
                .map(|id| {
                    id.parse::<u64>()
                        .map(|id| format!("arrow_cast('{id}', 'UInt64')"))
                        .map_err(|_| {
                            TurbopufferError::from_status(
                                reqwest::StatusCode::BAD_REQUEST,
                                r#"{"error":"Search numeric IDs must be unsigned 64-bit integers"}"#,
                            )
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;
            json!({"filter": format!("id IN ({})", ids.join(", "))})
        } else {
            json!({"ids": ids})
        };
        let name = encoded_namespace_segment(namespace);
        let body = self
            .post_json(&format!("/ns/{name}/delete"), &request)
            .await?;
        Ok(TurbopufferWriteOutcome {
            billing: billing_from_body(&body),
        })
    }

    async fn delete_by_filter(
        &self,
        namespace: &str,
        filters: &Value,
    ) -> Result<TurbopufferWriteOutcome, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::DeleteByFilter)?;
        let filter = turbolisp_to_sql(filters)?;
        let name = encoded_namespace_segment(namespace);
        let body = self
            .post_json(&format!("/ns/{name}/delete"), &json!({ "filter": filter }))
            .await?;
        Ok(TurbopufferWriteOutcome {
            billing: billing_from_body(&body),
        })
    }

    async fn query(
        &self,
        namespace: &str,
        vector: &[f64],
        top_k: u32,
        filters: Option<&Value>,
        include_attributes: Option<&IncludeAttributes>,
    ) -> Result<TurbopufferQueryOutcome, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::Dense)?;
        let filter = filters.map(turbolisp_to_sql).transpose()?;
        let body = json!({
            "vector": vector.iter().map(|v| *v as f32).collect::<Vec<_>>(),
            "k": top_k as usize,
            "filter": filter,
            "include_vector": false,
        });
        let name = encoded_namespace_segment(namespace);
        let body = self.post_json(&format!("/ns/{name}/query"), &body).await?;
        Ok(TurbopufferQueryOutcome {
            rows: search_results_to_query_results(&body, include_attributes),
            billing: billing_from_body(&body),
        })
    }

    async fn ranked_query(
        &self,
        namespace: &str,
        rank_by: &Value,
        top_k: u32,
        filters: Option<&Value>,
        include_attributes: Option<&IncludeAttributes>,
    ) -> Result<TurbopufferQueryOutcome, TurbopufferError> {
        if let Some(feature) = crate::capabilities::WireFeature::for_rank(rank_by) {
            self.capabilities().require(feature)?;
        }
        if let Some((field, descending)) = metadata_order(rank_by) {
            return Ok(TurbopufferQueryOutcome {
                rows: self
                    .order_rows(
                        namespace,
                        field,
                        descending,
                        top_k,
                        filters,
                        include_attributes,
                    )
                    .await?,
                billing: Some(json!({})),
            });
        }
        let (filter, fuzzy) = filters
            .map(search_filter_and_fuzzy)
            .transpose()?
            .unwrap_or((None, None));
        let mut body = serde_json::Map::new();
        body.insert("k".to_string(), json!(top_k as usize));
        body.insert("include_vector".to_string(), Value::Bool(false));
        if let Some(filter) = filter {
            body.insert("filter".to_string(), Value::String(filter));
        }
        let rank = rank_by
            .as_array()
            .ok_or_else(|| TurbopufferError::Other("rank_by must be an array".to_string()))?;
        match (rank.get(1).and_then(Value::as_str), rank.get(2)) {
            (Some(op), Some(Value::Array(vector_or_vectors)))
                if op.eq_ignore_ascii_case("ANN") || op.eq_ignore_ascii_case("kNN") =>
            {
                if op.eq_ignore_ascii_case("kNN") {
                    body.insert("exact".to_owned(), Value::Bool(true));
                }
                if vector_or_vectors
                    .first()
                    .is_some_and(|value| value.is_array())
                {
                    if vector_or_vectors.is_empty() {
                        return Err(Self::unsupported(
                            "ranked_query ANN vectors must be non-empty",
                        ));
                    }
                    let vectors = vector_or_vectors
                        .iter()
                        .map(|vector| {
                            let vector = vector.as_array()?;
                            if vector.is_empty() {
                                return None;
                            }
                            vector
                                .iter()
                                .map(|v| v.as_f64().map(|v| v as f32))
                                .collect::<Option<Vec<_>>>()
                        })
                        .collect::<Option<Vec<_>>>()
                        .ok_or_else(|| {
                            Self::unsupported(
                                "ranked_query ANN vectors must be non-empty numeric vectors",
                            )
                        })?;
                    body.insert("vectors".to_string(), json!(vectors));
                } else {
                    if vector_or_vectors.is_empty() {
                        return Err(Self::unsupported(
                            "ranked_query ANN vector must be non-empty",
                        ));
                    }
                    let vector = vector_or_vectors
                        .iter()
                        .map(|v| v.as_f64().map(|v| v as f32))
                        .collect::<Option<Vec<_>>>()
                        .ok_or_else(|| {
                            Self::unsupported("ranked_query ANN vector must be numeric")
                        })?;
                    body.insert("vector".to_string(), json!(vector));
                }
            }
            (Some(op), Some(Value::String(text)))
                if op.eq_ignore_ascii_case("BM25") || op.eq_ignore_ascii_case("HybridText") =>
            {
                self.ensure_fts_index(namespace).await?;
                body.insert("text".to_string(), Value::String(text.clone()));
                if let Some(fuzzy) = fuzzy {
                    body.insert("fuzzy".to_string(), json!({ "max_edit_distance": fuzzy }));
                }
            }
            (Some("SparseKNN"), _) => {
                return Err(search_query_unsupported(WireFeature::Sparse.id(), None))
            }
            _ => {
                return Err(search_query_unsupported(
                    "rank_by",
                    Some("unsupported rank expression"),
                ))
            }
        }
        let name = encoded_namespace_segment(namespace);
        let body = self
            .post_json(&format!("/ns/{name}/query"), &Value::Object(body))
            .await?;
        Ok(TurbopufferQueryOutcome {
            rows: search_results_to_query_results(&body, include_attributes),
            billing: billing_from_body(&body),
        })
    }

    async fn multi_ranked_query(
        &self,
        namespace: &str,
        legs: &[Value],
        rerank_by: Option<&Value>,
    ) -> Result<Value, TurbopufferError> {
        self.execute_multi_query(namespace, legs, rerank_by, None)
            .await
    }

    async fn fetch(
        &self,
        namespace: &str,
        id: &str,
    ) -> Result<Option<DocumentResponse>, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::Fetch)?;
        Ok(self
            .fetch_full_row(namespace, id)
            .await?
            .map(|row| DocumentResponse {
                id: row.id.as_string(),
                attributes: row.attributes_with_text(),
            }))
    }

    async fn fetch_many(
        &self,
        namespace: &str,
        ids: &[String],
    ) -> Result<HashMap<String, DocumentResponse>, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::Fetch)?;
        let mut out = HashMap::new();
        for chunk in ids.chunks(500) {
            let wanted = chunk.iter().cloned().collect::<HashSet<_>>();
            let filter = id_in_filter(chunk);
            let page = self
                .list_page(namespace, None, chunk.len(), Some(&filter))
                .await?;
            for row in page.rows {
                let id = row.id.as_string();
                if wanted.contains(&id) {
                    out.insert(
                        id.clone(),
                        DocumentResponse {
                            id,
                            attributes: row.attributes_with_text(),
                        },
                    );
                }
            }
        }
        Ok(out)
    }

    async fn fetch_vector(
        &self,
        namespace: &str,
        id: &str,
    ) -> Result<Option<Vec<f64>>, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::NearestToId)?;
        Ok(self
            .fetch_full_row(namespace, id)
            .await?
            .map(|row| row.vector.into_iter().map(f64::from).collect()))
    }

    async fn scan_page(
        &self,
        namespace: &str,
        cursor: Option<&str>,
        page_size: u32,
        filters: Option<&Value>,
        include_attributes: Option<&[String]>,
    ) -> Result<DocumentPage, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::OrderedScan)?;
        let page_size = page_size.min(SEARCH_SCAN_PAGE_SIZE_MAX);
        let filter = filters.map(turbolisp_to_sql).transpose()?;
        let page = self
            .list_page(namespace, cursor, page_size as usize, filter.as_deref())
            .await?;
        let documents = page
            .rows
            .into_iter()
            .map(|row| DocumentResponse {
                id: row.id.as_string(),
                attributes: filter_attributes(row.attributes_with_text(), include_attributes),
            })
            .collect::<Vec<_>>();
        Ok(DocumentPage {
            documents,
            next_cursor: page.next_cursor,
        })
    }

    async fn facet(
        &self,
        namespace: &str,
        filters: Option<&Value>,
        field: &str,
        top: usize,
    ) -> Result<Vec<FieldValueResult>, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::Facet)?;
        let filter = filters.map(turbolisp_to_sql).transpose()?;
        let wire_field = encode_attr_name(field);
        let body = json!({
            "filter": filter,
            "fields": [wire_field],
            "top": top,
        });
        let name = encoded_namespace_segment(namespace);
        let body = self.post_json(&format!("/ns/{name}/facet"), &body).await?;
        Ok(body
            .get("facets")
            .and_then(Value::as_array)
            .and_then(|facets| {
                facets.iter().find(|facet| {
                    facet.get("field").and_then(Value::as_str) == Some(wire_field.as_ref())
                })
            })
            .and_then(|facet| facet.get("buckets").and_then(Value::as_array))
            .map(|buckets| {
                buckets
                    .iter()
                    .filter_map(|bucket| {
                        Some(FieldValueResult {
                            value: facet_value_key(bucket.get("value")?),
                            doc_count: bucket.get("count")?.as_u64()?,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn head_namespace(&self, namespace: &str) -> Result<NamespaceMeta, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::NamespaceCrud)?;
        let body = self.namespace_info(namespace).await?;
        let row_count = body.get("row_count").and_then(Value::as_u64).unwrap_or(0);
        Ok(NamespaceMeta {
            index_status: IndexStatus::Stable,
            approx_row_count: row_count,
            approx_logical_bytes: None,
            count_settle: Some(row_count),
            raw: body,
            unindexed_bytes: None,
        })
    }
}

fn wire_metadata(namespace: &str, info: &Value) -> Value {
    let mut schema = serde_json::Map::new();
    for field in info["schema"].as_array().into_iter().flatten() {
        let (Some(name), Some(data_type)) = (field["name"].as_str(), field["data_type"].as_str())
        else {
            continue;
        };
        let kind = match data_type {
            "Utf8" | "LargeUtf8" => "string",
            "UInt64" | "UInt32" => "uint",
            "Int64" | "Int32" => "int",
            "Float32" | "Float64" => "float",
            "Boolean" => "bool",
            _ => continue,
        };
        schema.insert(decode_attr_name(name).into_owned(), json!({"type": kind}));
    }
    if let Some(dim) = info["vector_dim"].as_u64() {
        let ann = match info["distance_metric"].as_str() {
            Some("cosine") => json!({"distance_metric": "cosine_distance"}),
            Some("l2") => json!({"distance_metric": "euclidean_squared"}),
            _ => json!(true),
        };
        schema.insert(
            "vector".to_owned(),
            json!({"type": format!("[{dim}]f32"), "ann": ann}),
        );
    }
    if info["has_fts_index"].as_bool() == Some(true) {
        schema.insert(
            "text".to_owned(),
            json!({"type": "string", "full_text_search": true}),
        );
    }
    let mut body = json!({
        "id": namespace,
        "schema": schema,
        "approx_row_count": info["row_count"].as_u64().unwrap_or_default(),
        "approx_num_rows": info["row_count"].as_u64().unwrap_or_default(),
        "approx_logical_bytes": info["approx_logical_bytes"].as_u64().unwrap_or_default(),
        "approx_size_bytes": info["approx_logical_bytes"].as_u64().unwrap_or_default(),
        "index": {"status": "up-to-date"},
    });
    if let Some(updated_at) = info["last_write_ms"]
        .as_i64()
        .and_then(chrono::DateTime::from_timestamp_millis)
    {
        body["updated_at"] = json!(updated_at.to_rfc3339());
        body["last_write_at"] = body["updated_at"].clone();
    }
    body
}

async fn json_response(resp: reqwest::Response) -> Result<Value, TurbopufferError> {
    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        return Err(TurbopufferError::from_status(status, &text));
    }
    resp.json()
        .await
        .map_err(|e| TurbopufferError::Other(e.to_string()))
}

async fn raw_response(
    resp: reqwest::Response,
) -> Result<TurbopufferPassthroughResponse, TurbopufferError> {
    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        return Err(TurbopufferError::from_status(status, &text));
    }
    let status = resp.status().as_u16();
    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(ToOwned::to_owned);
    let body = resp
        .bytes()
        .await
        .map_err(|e| TurbopufferError::Other(e.to_string()))?
        .to_vec();
    Ok(TurbopufferPassthroughResponse {
        status,
        content_type,
        body,
    })
}

fn wire_namespace<'a>(method: &str, path: &'a str, suffix: &str) -> Option<&'a str> {
    path.strip_prefix("/v2/namespaces/")
        .and_then(|tail| tail.strip_suffix(suffix))
        .filter(|name| method == "POST" && !name.is_empty() && !name.contains('/'))
}

fn json_wire_response(status: u16, body: Value) -> TurbopufferPassthroughResponse {
    TurbopufferPassthroughResponse {
        status,
        content_type: Some("application/json".to_owned()),
        body: serde_json::to_vec(&body).expect("JSON value serializes"),
    }
}

fn wire_rejection(path: &str, feature: &str, message: &str) -> TurbopufferPassthroughResponse {
    json_wire_response(
        422,
        json!({
            "error": "UnsupportedByStore",
            "store": SEARCH_CAPABILITIES.kind,
            "route": path,
            "feature": feature,
            "message": message,
        }),
    )
}

fn reject_wire_operation(
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> TurbopufferPassthroughResponse {
    let feature = if wire_namespace(method, path, "").is_some() {
        body.and_then(|body| {
            [
                "upsert_condition",
                "patch_condition",
                "delete_condition",
                "patch_by_filter",
            ]
            .into_iter()
            .find(|key| body.get(*key).is_some())
        })
        .map_or("passthrough", |key| {
            WireFeature::for_wire_key(key).map_or(key, WireFeature::id)
        })
    } else {
        "passthrough"
    };
    let message = unsupported_by_store(SEARCH_CAPABILITIES.kind, feature, None).to_string();
    wire_rejection(path, feature, StoreRejection::canonical_message(&message))
}

fn search_query_unsupported(feature: &str, detail: Option<&str>) -> TurbopufferError {
    unsupported_by_store(SEARCH_CAPABILITIES.kind, feature, detail)
}

fn engine_distance_metric(value: &Value) -> Result<&'static str, TurbopufferError> {
    match value.as_str() {
        Some("cosine_distance") => Ok("cosine"),
        Some("euclidean_squared") => Ok("l2"),
        _ => Err(search_query_unsupported(
            WireFeature::DistanceMetric.id(),
            None,
        )),
    }
}

fn invalid_query(message: &str) -> TurbopufferError {
    TurbopufferError::from_status(
        reqwest::StatusCode::BAD_REQUEST,
        &json!({"error": message}).to_string(),
    )
}

fn query_limit(body: &Value, default: u32) -> Result<u32, TurbopufferError> {
    body.get("top_k")
        .or_else(|| body.get("limit"))
        .map_or(Ok(default), |value| {
            if value.is_object() {
                return Err(search_query_unsupported(
                    "limit",
                    Some("per-attribute limits are unavailable"),
                ));
            }
            value
                .as_u64()
                .and_then(|value| u32::try_from(value).ok())
                .filter(|value| *value > 0)
                .ok_or_else(|| invalid_query("top_k/limit must be a positive u32"))
        })
}

fn query_projection(body: &Value) -> Result<Option<IncludeAttributes>, TurbopufferError> {
    body.get("include_attributes")
        .map(|value| {
            serde_json::from_value(value.clone())
                .map_err(|_| invalid_query("invalid include_attributes"))
        })
        .transpose()
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RrfOptions {
    rank_constant: Option<u32>,
    weights: Option<Vec<f64>>,
}

fn parse_rrf(rerank_by: &Value, legs: usize) -> Result<(f64, Vec<f64>), TurbopufferError> {
    let invalid = || invalid_query("rerank_by must be RRF with valid options");
    let rank = rerank_by.as_array().ok_or_else(invalid)?;
    let options: RrfOptions = match rank.as_slice() {
        [op] if op == "RRF" => RrfOptions::default(),
        [op, options] if op == "RRF" && options.is_object() => {
            serde_json::from_value(options.clone()).map_err(|_| invalid())?
        }
        _ => return Err(invalid()),
    };
    let weights = options.weights.unwrap_or_else(|| vec![1.0; legs]);
    if weights.len() != legs
        || weights.iter().any(|weight| *weight < 0.0)
        || weights.iter().all(|weight| *weight == 0.0)
    {
        return Err(invalid_query(
            "RRF requires one non-negative weight per leg and at least one positive weight",
        ));
    }
    Ok((f64::from(options.rank_constant.unwrap_or(60)), weights))
}

impl HttpSearchClient {
    async fn wire_query(&self, namespace: &str, body: &Value) -> Result<Value, TurbopufferError> {
        if body.get("aggregate_by").is_some() {
            return self.aggregate(namespace, body).await;
        }
        if let Some(legs) = body.get("queries") {
            let legs = legs
                .as_array()
                .ok_or_else(|| invalid_query("queries must be an array"))?;
            return self
                .execute_multi_query(namespace, legs, body.get("rerank_by"), Some(body))
                .await;
        }
        validate_query_keys(
            body,
            &[
                "rank_by",
                "top_k",
                "limit",
                "filters",
                "include_attributes",
                "exclude_attributes",
                "consistency",
                "distance_metric",
            ],
        )?;
        let rank = body
            .get("rank_by")
            .ok_or_else(|| invalid_query("rank_by is required"))?;
        let limit = query_limit(body, 100)?;
        let projection = query_projection(body)?;
        let exclude: Vec<String> = body
            .get("exclude_attributes")
            .map(|value| {
                serde_json::from_value(value.clone())
                    .map_err(|_| invalid_query("invalid exclude_attributes"))
            })
            .transpose()?
            .unwrap_or_default();
        if let Some(metric) = body.get("distance_metric") {
            let metric = engine_distance_metric(metric)?;
            if self.namespace_info(namespace).await?["distance_metric"] != metric {
                return Err(search_query_unsupported(
                    WireFeature::DistanceMetric.id(),
                    Some("the query metric must match the namespace metric"),
                ));
            }
        }
        let outcome = self
            .ranked_query(
                namespace,
                rank,
                limit,
                wire_filters(body),
                projection.as_ref(),
            )
            .await?;
        let rows: Vec<_> = outcome
            .rows
            .into_iter()
            .map(|mut row| {
                for field in &exclude {
                    row.attributes.remove(field);
                }
                wire_row(row)
            })
            .collect();
        let mut response = json!({"rows": rows});
        if let Some(billing) = outcome.billing {
            response["billing"] = billing;
        }
        Ok(response)
    }

    /// Search lists by ingestion time. Read every filtered page to find the
    /// best rows, retaining at most one page plus the requested top-k.
    async fn order_rows(
        &self,
        namespace: &str,
        field: &str,
        descending: bool,
        top_k: u32,
        filters: Option<&Value>,
        include_attributes: Option<&IncludeAttributes>,
    ) -> Result<Vec<QueryResult>, TurbopufferError> {
        if matches!(field, "vector" | "vectors") {
            return Err(invalid_query("cannot order by a vector attribute"));
        }
        if let Some(rows) = self
            .native_order_rows(
                namespace,
                field,
                descending,
                top_k,
                filters,
                include_attributes,
            )
            .await?
        {
            return Ok(rows);
        }
        let projection = include_attribute_fields(include_attributes);
        let mut best = Vec::new();
        self.visit_query_pages(namespace, filters, |rows| {
            for row in rows {
                let key = row.scalar_key(field)?;
                let id = row.id.as_string();
                let numeric_id = matches!(row.id, SearchId::U64(_));
                best.push((
                    key,
                    QueryResult {
                        id,
                        numeric_id,
                        dist: None,
                        attributes: filter_attributes(
                            row.attributes_with_text(),
                            projection.as_deref(),
                        ),
                    },
                ));
            }
            best.sort_unstable_by(|(left, a), (right, b)| {
                let order = compare_scalar(left, right);
                let order = if descending { order.reverse() } else { order };
                order.then_with(|| compare_scalar(&a.wire_id(), &b.wire_id()))
            });
            best.truncate(top_k as usize);
            Ok(())
        })
        .await?;
        Ok(best.into_iter().map(|(_, row)| row).collect())
    }

    /// `POST /ns/{ns}/scalar-query`. `None` means the engine cannot run this
    /// request (older engine, unsupported column type, unknown field, output
    /// over its budget), so the caller keeps the paginated `/list` scan.
    async fn scalar_query(
        &self,
        namespace: &str,
        body: &Value,
    ) -> Result<Option<Vec<Value>>, TurbopufferError> {
        let name = encoded_namespace_segment(namespace);
        match self
            .post_json(&format!("/ns/{name}/scalar-query"), body)
            .await
        {
            Ok(response) => response["rows"]
                .as_array()
                .cloned()
                .map(Some)
                .ok_or_else(|| TurbopufferError::Other("Search scalar-query omitted rows".into())),
            Err(TurbopufferError::Response(response))
                if matches!(response.status, 400 | 404 | 405 | 422) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Projected top-k through the native engine, with the list scan's null
    /// placement: nulls first when ascending, last when descending (the
    /// engine always sorts nulls last), ties by ascending id.
    async fn native_order_rows(
        &self,
        namespace: &str,
        field: &str,
        descending: bool,
        top_k: u32,
        filters: Option<&Value>,
        include_attributes: Option<&IncludeAttributes>,
    ) -> Result<Option<Vec<QueryResult>>, TurbopufferError> {
        if top_k > SCALAR_QUERY_LIMIT_MAX || matches!(field, "text" | "vectors") {
            return Ok(None);
        }
        let filter = filters.map(turbolisp_to_sql).transpose()?;
        let attributes: Vec<String> = match include_attribute_fields(include_attributes) {
            Some(fields) => fields,
            None => {
                let info = self.namespace_info(namespace).await?;
                info["schema"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|column| column["name"].as_str())
                    .map(|name| decode_attr_name(name).into_owned())
                    .collect()
            }
        };
        if attributes.iter().any(|name| name == "text") {
            return Ok(None);
        }
        let mut seen = HashSet::new();
        let attributes: Vec<String> = attributes
            .iter()
            .filter(|name| {
                !matches!(name.as_str(), "id" | "vector" | "vectors" | WIRE_ID_ATTR)
                    && seen.insert(name.as_str())
            })
            .map(|name| encode_attr_name(name).into_owned())
            .collect();
        let sort = encode_attr_name(field).into_owned();
        let request = |direction: &str, limit: u32, filter: Option<&str>| {
            let mut body = json!({
                "operation": "order_by",
                "field": sort,
                "direction": direction,
                "limit": limit,
                "attributes": attributes,
            });
            if let Some(filter) = filter {
                body["filter"] = json!(filter);
            }
            body
        };
        let mut raw: Vec<Value>;
        if descending || field == "id" {
            let direction = if descending { "desc" } else { "asc" };
            match self
                .scalar_query(namespace, &request(direction, top_k, filter.as_deref()))
                .await?
            {
                Some(rows) => raw = rows,
                None => return Ok(None),
            }
        } else {
            let column = format!("\"{}\"", sort.replace('"', "\"\""));
            let combine = |predicate: String| match &filter {
                Some(filter) => format!("({filter}) AND {predicate}"),
                None => predicate,
            };
            let Some(nulls) = self
                .scalar_query(
                    namespace,
                    &request("asc", top_k, Some(&combine(format!("{column} IS NULL")))),
                )
                .await?
            else {
                return Ok(None);
            };
            let remaining = top_k.saturating_sub(nulls.len() as u32);
            raw = nulls;
            if remaining > 0 {
                let Some(rest) = self
                    .scalar_query(
                        namespace,
                        &request(
                            "asc",
                            remaining,
                            Some(&combine(format!("{column} IS NOT NULL"))),
                        ),
                    )
                    .await?
                else {
                    return Ok(None);
                };
                raw.extend(rest);
            }
        }
        Ok(Some(
            raw.iter()
                .filter_map(|row| {
                    let object = row.as_object()?;
                    let id = SearchId::from_value(object.get("id")?)?;
                    // Like `/list`, the engine reports unset values in an existing
                    // column as null; keep them so both paths answer identically.
                    let attributes = object
                        .iter()
                        .filter(|(name, _)| name.as_str() != "id")
                        .map(|(name, value)| (decode_attr_name(name).into_owned(), value.clone()))
                        .collect();
                    Some(QueryResult {
                        id: id.as_string(),
                        numeric_id: matches!(id, SearchId::U64(_)),
                        dist: None,
                        attributes,
                    })
                })
                .collect(),
        ))
    }

    /// Exact grouped counts through the native engine. Returns every key
    /// tuple (nulls included); the caller orders and truncates.
    async fn native_group_counts(
        &self,
        namespace: &str,
        fields: &[&str],
        filters: Option<&Value>,
    ) -> Result<Option<Vec<(Vec<Value>, u64)>>, TurbopufferError> {
        if fields
            .iter()
            .any(|field| matches!(*field, "text" | "vectors"))
        {
            return Ok(None);
        }
        let encoded: Vec<_> = fields
            .iter()
            .map(|field| encode_attr_name(field).into_owned())
            .collect();
        let mut body = json!({"operation": "grouped_count", "group_by": encoded});
        if let Some(filter) = filters.map(turbolisp_to_sql).transpose()? {
            body["filter"] = json!(filter);
        }
        let Some(rows) = self.scalar_query(namespace, &body).await? else {
            return Ok(None);
        };
        rows.iter()
            .map(|row| {
                let count = row["count"].as_u64().ok_or_else(|| {
                    TurbopufferError::Other("Search scalar-query group omitted count".into())
                })?;
                let keys = encoded
                    .iter()
                    .map(|name| match &row["keys"][name.as_str()] {
                        value if value.is_array() || value.is_object() => {
                            Err(Self::unsupported("non-scalar query attribute"))
                        }
                        value => Ok(value.clone()),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok((keys, count))
            })
            .collect::<Result<Vec<_>, TurbopufferError>>()
            .map(Some)
    }

    async fn visit_query_pages(
        &self,
        namespace: &str,
        filters: Option<&Value>,
        mut visit: impl FnMut(Vec<SearchListRow>) -> Result<(), TurbopufferError> + Send,
    ) -> Result<(), TurbopufferError> {
        let filter = filters.map(turbolisp_to_sql).transpose()?;
        let mut cursor = None;
        loop {
            let page = self
                .list_page(
                    namespace,
                    cursor.as_deref(),
                    SEARCH_SCAN_PAGE_SIZE_MAX as usize,
                    filter.as_deref(),
                )
                .await?;
            visit(page.rows)?;
            match page.next_cursor {
                None => return Ok(()),
                Some(next) if cursor.as_ref() == Some(&next) => {
                    return Err(TurbopufferError::Other(
                        "Search list cursor did not advance".into(),
                    ));
                }
                Some(next) => cursor = Some(next),
            }
        }
    }

    async fn aggregate(&self, namespace: &str, body: &Value) -> Result<Value, TurbopufferError> {
        self.capabilities()
            .require(crate::capabilities::WireFeature::Aggregate)?;
        validate_query_keys(
            body,
            &[
                "aggregate_by",
                "group_by",
                "filters",
                "top_k",
                "limit",
                "consistency",
            ],
        )?;
        let aggregates = body["aggregate_by"]
            .as_object()
            .filter(|aggregates| !aggregates.is_empty())
            .ok_or_else(|| invalid_query("aggregate_by must be a nonempty object"))?;
        for expression in aggregates.values() {
            if *expression != json!(["Count"]) && *expression != json!(["Count", "id"]) {
                return Err(Self::unsupported("aggregate_by expression"));
            }
        }
        let counts = |count| -> serde_json::Map<String, Value> {
            aggregates
                .keys()
                .map(|name| (name.clone(), json!(count)))
                .collect()
        };
        let filters = wire_filters(body);
        let top_k = query_limit(body, 100)? as usize;
        let Some(group_by) = body.get("group_by").filter(|value| !value.is_null()) else {
            let count = if filters.is_none() {
                self.namespace_info(namespace).await?["row_count"]
                    .as_u64()
                    .ok_or_else(|| {
                        TurbopufferError::Other("Search metadata omitted row_count".into())
                    })?
            } else {
                let mut count = 0;
                self.visit_query_pages(namespace, filters, |rows| {
                    count += rows.len() as u64;
                    Ok(())
                })
                .await?;
                count
            };
            return Ok(json!({"aggregations": counts(count), "billing": {}}));
        };
        let group_by = group_by
            .as_array()
            .filter(|fields| !fields.is_empty())
            .ok_or_else(|| invalid_query("group_by must contain attribute names"))?;
        let fields = group_by
            .iter()
            .map(|field| {
                field
                    .as_str()
                    .ok_or_else(|| Self::unsupported("aggregate_by group_by expression"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut seen = HashSet::new();
        if fields
            .iter()
            .any(|field| !seen.insert(field) || aggregates.contains_key(*field))
        {
            return Err(invalid_query(
                "group_by and aggregate_by names must be distinct",
            ));
        }
        if fields
            .iter()
            .any(|field| matches!(*field, "vector" | "vectors"))
        {
            return Err(Self::unsupported("aggregate_by group_by vector"));
        }
        // A native facet is ordered by frequency and can truncate keys, so
        // use the exact native grouped count, or else scan every page. Both
        // keep all key tuples, including missing (null) values.
        let mut groups: Vec<(Vec<Value>, u64)> = match self
            .native_group_counts(namespace, &fields, filters)
            .await?
        {
            Some(groups) => groups,
            None => {
                let mut groups = HashMap::<String, (Vec<Value>, u64)>::new();
                self.visit_query_pages(namespace, filters, |rows| {
                    for row in rows {
                        let keys = fields
                            .iter()
                            .map(|field| row.scalar_key(field))
                            .collect::<Result<Vec<_>, _>>()?;
                        let key = serde_json::to_string(&keys).expect("JSON values serialize");
                        groups.entry(key).or_insert((keys, 0)).1 += 1;
                    }
                    Ok(())
                })
                .await?;
                groups.into_values().collect()
            }
        };
        groups.sort_unstable_by(|(a, _), (b, _)| {
            a.iter()
                .zip(b)
                .map(|(x, y)| compare_scalar(x, y))
                .find(|order| order.is_ne())
                .unwrap_or(Ordering::Equal)
        });
        let groups: Vec<_> = groups
            .into_iter()
            .take(top_k)
            .map(|(keys, count)| {
                let mut values = counts(count);
                values.extend(fields.iter().map(|name| (*name).to_owned()).zip(keys));
                values
            })
            .collect();
        Ok(json!({"aggregation_groups": groups, "billing": {}}))
    }

    async fn execute_multi_query(
        &self,
        namespace: &str,
        legs: &[Value],
        rerank_by: Option<&Value>,
        body: Option<&Value>,
    ) -> Result<Value, TurbopufferError> {
        if !(2..=16).contains(&legs.len()) {
            return Err(invalid_query("multi-query requires 2..16 legs"));
        }
        let rrf = rerank_by
            .map(|rank| parse_rrf(rank, legs.len()))
            .transpose()?;
        let projection = body.map(query_projection).transpose()?.flatten();
        let legs = legs
            .iter()
            .map(|leg| {
                let rank = leg
                    .get("rank_by")
                    .ok_or_else(|| invalid_query("every query leg needs rank_by"))?;
                let limit = query_limit(leg, 10)?;
                let include = if rrf.is_some() {
                    projection.clone()
                } else {
                    query_projection(leg)?
                };
                Ok((rank, limit, leg.get("filters"), include))
            })
            .collect::<Result<Vec<_>, TurbopufferError>>()?;
        let default_limit = legs.iter().map(|leg| leg.1).max().unwrap_or(10);
        let result_limit =
            body.map_or(Ok(default_limit), |body| query_limit(body, default_limit))?;

        let outcomes =
            futures::future::try_join_all(legs.iter().map(|(rank, limit, filters, include)| {
                self.ranked_query(namespace, rank, *limit, *filters, include.as_ref())
            }))
            .await?;

        let mut billing = serde_json::Map::new();
        for outcome in &outcomes {
            if let Some(fields) = outcome.billing.as_ref().and_then(Value::as_object) {
                for (key, value) in fields {
                    if let Some(count) = value.as_u64() {
                        let total = billing.get(key).and_then(Value::as_u64).unwrap_or(0);
                        billing.insert(key.clone(), json!(total.saturating_add(count)));
                    }
                }
            }
        }
        let results: Vec<Value> = outcomes
            .into_iter()
            .map(|outcome| {
                let rows: Vec<Value> = outcome.rows.into_iter().map(wire_row).collect();
                json!({"rows": rows})
            })
            .collect();
        if let Some((rank_constant, weights)) = rrf {
            let mut rows = crate::turbopuffer::rrf_fuse(&results, rank_constant, &weights);
            rows.truncate(result_limit as usize);
            Ok(json!({"rows": rows, "billing": billing}))
        } else {
            Ok(json!({"results": results, "billing": billing}))
        }
    }
}

fn metadata_order(rank: &Value) -> Option<(&str, bool)> {
    match rank.as_array()?.as_slice() {
        [field, direction] => match direction.as_str()? {
            "asc" => Some((field.as_str()?, false)),
            "desc" => Some((field.as_str()?, true)),
            _ => None,
        },
        _ => None,
    }
}

fn validate_query_keys(body: &Value, allowed: &[&str]) -> Result<(), TurbopufferError> {
    for key in body
        .as_object()
        .into_iter()
        .flat_map(|fields| fields.keys())
    {
        if !allowed.contains(&key.as_str()) {
            let feature = WireFeature::for_wire_key(key)
                .map(WireFeature::id)
                .unwrap_or(key.as_str());
            return Err(search_query_unsupported(feature, Some(key)));
        }
    }
    Ok(())
}

fn wire_filters(body: &Value) -> Option<&Value> {
    body.get("filters").filter(|filters| !filters.is_null())
}

fn wire_row(result: QueryResult) -> Value {
    let id = result.wire_id();
    let mut row: serde_json::Map<String, Value> = result.attributes.into_iter().collect();
    if let Some(dist) = result.dist {
        row.insert("$dist".to_owned(), json!(dist));
    }
    row.insert("id".to_owned(), id);
    Value::Object(row)
}

pub(crate) fn compare_scalar(a: &Value, b: &Value) -> Ordering {
    let integer = |n: &serde_json::Number| {
        n.as_u64()
            .map(i128::from)
            .or_else(|| n.as_i64().map(i128::from))
    };
    let kind = |value: &Value| match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Number(_) => 2,
        _ => 3,
    };
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => match (integer(a), integer(b)) {
            (Some(a), Some(b)) => a.cmp(&b),
            _ => a
                .as_f64()
                .partial_cmp(&b.as_f64())
                .unwrap_or(Ordering::Equal),
        },
        (Value::String(a), Value::String(b)) => a.cmp(b),
        (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
        _ => kind(a).cmp(&kind(b)),
    }
}

fn billing_from_body(body: &Value) -> Option<Value> {
    body.get("billing")
        .filter(|billing| !billing.is_null())
        .cloned()
}

fn facet_value_key(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => "null".to_string(),
        other => serde_json::to_string(other).unwrap_or_else(|_| other.to_string()),
    }
}

fn search_results_to_query_results(
    body: &Value,
    include_attributes: Option<&IncludeAttributes>,
) -> Vec<QueryResult> {
    body.get("results")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let id = SearchId::from_value(row.get("id")?)?;
            let dist = row.get("score").and_then(Value::as_f64);
            let attributes: HashMap<String, Value> = row
                .get("attributes")
                .and_then(Value::as_object)
                .map(|attrs| {
                    attrs
                        .iter()
                        .map(|(k, v)| (decode_attr_name(k).into_owned(), v.clone()))
                        .collect()
                })
                .unwrap_or_default();
            let mut attributes = attributes;
            if let Some(text) = row.get("text").and_then(Value::as_str) {
                attributes.insert("text".to_string(), Value::String(text.to_string()));
            }
            let attributes = filter_attributes(
                attributes,
                include_attribute_fields(include_attributes).as_deref(),
            );
            Some(QueryResult {
                id: id.as_string(),
                numeric_id: matches!(id, SearchId::U64(_)),
                dist,
                attributes,
            })
        })
        .collect()
}

fn include_attribute_fields(include: Option<&IncludeAttributes>) -> Option<Vec<String>> {
    match include {
        Some(IncludeAttributes::All(false)) => Some(Vec::new()),
        Some(IncludeAttributes::Fields(fields)) => Some(fields.clone()),
        _ => None,
    }
}

fn filter_attributes(
    attributes: HashMap<String, Value>,
    include: Option<&[String]>,
) -> HashMap<String, Value> {
    match include {
        Some(fields) => {
            let fields = fields.iter().collect::<HashSet<_>>();
            attributes
                .into_iter()
                .filter(|(key, _)| fields.contains(key))
                .collect()
        }
        None => attributes,
    }
}

#[derive(Debug, Deserialize)]
struct SearchListPage {
    rows: Vec<SearchListRow>,
    next_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SearchListRow {
    id: SearchId,
    vector: Vec<f32>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    attributes: HashMap<String, Value>,
}

impl SearchListRow {
    fn scalar_key(&self, field: &str) -> Result<Value, TurbopufferError> {
        let value = match field {
            "id" => match &self.id {
                SearchId::U64(id) => json!(id),
                SearchId::String(id) => json!(id),
            },
            "text" if self.text.is_some() => json!(self.text),
            _ => self.attributes.get(field).cloned().unwrap_or(Value::Null),
        };
        if value.is_array() || value.is_object() {
            return Err(HttpSearchClient::unsupported("non-scalar query attribute"));
        }
        Ok(value)
    }

    fn attributes_with_text(&self) -> HashMap<String, Value> {
        let mut attributes = self.attributes.clone();
        if let Some(text) = &self.text {
            attributes.insert("text".to_string(), Value::String(text.clone()));
        }
        attributes
    }

    fn into_upsert_doc(self) -> UpsertDoc {
        let mut attributes = self.attributes;
        if let Some(text) = self.text {
            attributes.insert("text".to_string(), Value::String(text));
        }
        if let SearchId::U64(id) = self.id {
            attributes.insert(WIRE_ID_ATTR.to_owned(), json!(id));
        }
        UpsertDoc {
            id: self.id.as_string(),
            vector: Some(self.vector.into_iter().map(f64::from).collect()),
            vectors: None,
            attributes,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum SearchId {
    U64(u64),
    String(String),
}

impl SearchId {
    fn from_value(value: &Value) -> Option<Self> {
        match value {
            Value::Number(n) => n.as_u64().map(Self::U64),
            Value::String(s) => Some(Self::String(s.clone())),
            _ => None,
        }
    }

    fn as_string(&self) -> String {
        match self {
            Self::U64(id) => id.to_string(),
            Self::String(id) => id.clone(),
        }
    }
}

pub(crate) fn turbolisp_to_sql(filter: &Value) -> Result<String, TurbopufferError> {
    let arr = filter.as_array().ok_or_else(|| {
        TurbopufferError::Other(
            "UnsupportedByStore: filter must be a Turbopuffer array".to_string(),
        )
    })?;
    if arr.len() != 2 && arr.len() != 3 {
        return Err(TurbopufferError::Other(
            "UnsupportedByStore: filter arrays must have 2 or 3 elements".to_string(),
        ));
    }
    let op = arr.first().and_then(Value::as_str).unwrap_or_default();
    if matches!(op, "And" | "and" | "Or" | "or") {
        let children = arr.get(1).and_then(Value::as_array).ok_or_else(|| {
            TurbopufferError::Other(format!(
                "UnsupportedByStore: {op} filter expects children array"
            ))
        })?;
        let join = if op.eq_ignore_ascii_case("And") {
            " AND "
        } else {
            " OR "
        };
        let parts = children
            .iter()
            .map(turbolisp_to_sql)
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(format!("({})", parts.join(join)));
    }

    let field = arr.first().and_then(Value::as_str).ok_or_else(|| {
        TurbopufferError::Other("UnsupportedByStore: filter field must be a string".to_string())
    })?;
    let op = arr.get(1).and_then(Value::as_str).ok_or_else(|| {
        TurbopufferError::Other("UnsupportedByStore: filter op must be a string".to_string())
    })?;
    let rhs = arr.get(2).ok_or_else(|| {
        TurbopufferError::Other("UnsupportedByStore: comparison filter needs a value".to_string())
    })?;
    let field = quote_ident(field)?;
    match op {
        "Eq" | "eq" if rhs.is_null() => Ok(format!("{field} IS NULL")),
        "Eq" | "eq" => Ok(format!("{field} = {}", sql_literal(rhs)?)),
        "NotEq" | "notEq" | "Ne" | "ne" if rhs.is_null() => Ok(format!("{field} IS NOT NULL")),
        "NotEq" | "notEq" | "Ne" | "ne" => Ok(format!("{field} != {}", sql_literal(rhs)?)),
        "Gt" | "gt" => Ok(format!("{field} > {}", sql_literal(rhs)?)),
        "Gte" | "gte" => Ok(format!("{field} >= {}", sql_literal(rhs)?)),
        "Lt" | "lt" => Ok(format!("{field} < {}", sql_literal(rhs)?)),
        "Lte" | "lte" => Ok(format!("{field} <= {}", sql_literal(rhs)?)),
        "In" | "in" => {
            let values = rhs.as_array().ok_or_else(|| {
                TurbopufferError::Other("UnsupportedByStore: In expects an array".to_string())
            })?;
            let values = values
                .iter()
                .map(sql_literal)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(format!("{field} IN ({})", values.join(", ")))
        }
        "Contains" | "contains" => Ok(format!("array_has({field}, {})", sql_literal(rhs)?)),
        "ContainsAny" | "containsAny" => {
            let values = rhs.as_array().ok_or_else(|| {
                TurbopufferError::Other(
                    "UnsupportedByStore: ContainsAny expects an array".to_string(),
                )
            })?;
            let parts = values
                .iter()
                .map(|value| Ok(format!("array_has({field}, {})", sql_literal(value)?)))
                .collect::<Result<Vec<_>, TurbopufferError>>()?;
            Ok(format!("({})", parts.join(" OR ")))
        }
        "Glob" | "NotGlob" => glob_filter(&field, op, rhs),
        other => {
            let feature = match other {
                "NotIn" | "notIn" | "Not" | "not" => WireFeature::NotFilters,
                "Regex" | "regex" => WireFeature::RegexFilters,
                _ => WireFeature::AdvancedFilters,
            };
            Err(search_query_unsupported(feature.id(), Some(other)))
        }
    }
}

// The engine accepts a SQL regex predicate. Translate the scalar wildcard
// subset and reject glob features whose semantics we cannot preserve.
fn glob_filter(field: &str, op: &str, rhs: &Value) -> Result<String, TurbopufferError> {
    let unsupported = || search_query_unsupported(WireFeature::AdvancedFilters.id(), Some(op));
    let glob = rhs.as_str().ok_or_else(unsupported)?;
    let mut pattern = String::from("(?s)^");
    let mut chars = glob.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '*' => {
                while chars.next_if_eq(&'*').is_some() {}
                pattern.push_str(".*");
            }
            '?' => pattern.push('.'),
            '[' | ']' | '{' | '}' | '\\' => return Err(unsupported()),
            '.' | '(' | ')' | '^' | '$' | '+' | '|' => {
                pattern.push('\\');
                pattern.push(ch);
            }
            _ => pattern.push(ch),
        }
    }
    pattern.push('$');
    let pattern = sql_literal(&Value::String(pattern))?;
    let predicate = format!("regexp_like({field}, {pattern})");
    if op == "NotGlob" {
        Ok(format!("NOT coalesce({predicate}, false)"))
    } else {
        Ok(predicate)
    }
}

pub(crate) fn search_filter_and_fuzzy(
    filter: &Value,
) -> Result<(Option<String>, Option<Value>), TurbopufferError> {
    if let Some(fuzzy) = fuzzy_from_filter(filter)? {
        return Ok((None, Some(fuzzy)));
    }

    let Some(arr) = filter.as_array() else {
        return Ok((Some(turbolisp_to_sql(filter)?), None));
    };
    let Some(op) = arr.first().and_then(Value::as_str) else {
        return Ok((Some(turbolisp_to_sql(filter)?), None));
    };
    if !op.eq_ignore_ascii_case("And") {
        return Ok((Some(turbolisp_to_sql(filter)?), None));
    }

    let children = arr.get(1).and_then(Value::as_array).ok_or_else(|| {
        TurbopufferError::Other("UnsupportedByStore: And filter expects children array".to_string())
    })?;
    let mut sql_parts = Vec::new();
    let mut fuzzy = None;
    for child in children {
        if let Some(child_fuzzy) = fuzzy_from_filter(child)? {
            fuzzy = Some(child_fuzzy);
        } else {
            sql_parts.push(turbolisp_to_sql(child)?);
        }
    }
    let sql = match sql_parts.len() {
        0 => None,
        1 => Some(sql_parts.remove(0)),
        _ => Some(format!("({})", sql_parts.join(" AND "))),
    };
    Ok((sql, fuzzy))
}

fn fuzzy_from_filter(filter: &Value) -> Result<Option<Value>, TurbopufferError> {
    let Some(arr) = filter.as_array() else {
        return Ok(None);
    };
    if arr.len() < 3 {
        return Ok(None);
    }
    let Some(op) = arr.get(1).and_then(Value::as_str) else {
        return Ok(None);
    };
    if !op.eq_ignore_ascii_case("Fuzzy") {
        return Ok(None);
    }
    let opts = arr.get(3).unwrap_or(&Value::Null);
    Ok(Some(search_fuzzy_value(opts)?))
}

fn search_fuzzy_value(opts: &Value) -> Result<Value, TurbopufferError> {
    let Some(max) = opts.get("max_edit_distance") else {
        return Ok(Value::String("auto".to_string()));
    };
    if max.as_str() == Some("auto") || max.as_u64().is_some_and(|n| n <= 2) {
        return Ok(max.clone());
    }
    if let Some(rules) = max.as_array() {
        let distance = rules
            .iter()
            .filter_map(|rule| rule.get("distance").and_then(Value::as_u64))
            .max()
            .unwrap_or(0)
            .min(2);
        return Ok(Value::from(distance));
    }
    Err(TurbopufferError::Other(
        "UnsupportedByStore: Fuzzy max_edit_distance must be auto, 0, 1, 2, or a rule array"
            .to_string(),
    ))
}

fn quote_ident(ident: &str) -> Result<String, TurbopufferError> {
    Ok(encode_attr_name(ident).into_owned())
}

/// Prefix of every encoded attribute name. A name that already starts with it
/// is itself encoded, so a literal encoded-looking name never collides.
const ATTR_PREFIX: &str = "hlenc_";

/// The engine accepts only `[A-Za-z0-9_]` attribute names. Names that fit are
/// sent unchanged. Any other name (and any name that starts with
/// [`ATTR_PREFIX`]) is sent as `hlenc_` followed by its UTF-8 bytes, where
/// `[a-z0-9]` is literal and every other byte is `_` plus two lowercase hex
/// digits. The mapping is injective: encoded names always carry the prefix and
/// unencoded names never do.
pub(crate) fn encode_attr_name(name: &str) -> std::borrow::Cow<'_, str> {
    let plain = name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if name.is_empty() || (plain && !name.starts_with(ATTR_PREFIX)) {
        return std::borrow::Cow::Borrowed(name);
    }
    let mut out = String::from(ATTR_PREFIX);
    for byte in name.bytes() {
        if byte.is_ascii_lowercase() || byte.is_ascii_digit() {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("_{byte:02x}"));
        }
    }
    std::borrow::Cow::Owned(out)
}

/// Inverse of [`encode_attr_name`]. Names the encoder could not have produced
/// are returned unchanged.
pub(crate) fn decode_attr_name(wire: &str) -> std::borrow::Cow<'_, str> {
    let Some(rest) = wire.strip_prefix(ATTR_PREFIX) else {
        return std::borrow::Cow::Borrowed(wire);
    };
    let bytes = rest.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        if bytes[idx] == b'_' {
            let Some(hex) = rest.get(idx + 1..idx + 3) else {
                return std::borrow::Cow::Borrowed(wire);
            };
            let Ok(byte) = u8::from_str_radix(hex, 16) else {
                return std::borrow::Cow::Borrowed(wire);
            };
            decoded.push(byte);
            idx += 3;
        } else {
            decoded.push(bytes[idx]);
            idx += 1;
        }
    }
    match String::from_utf8(decoded) {
        Ok(name) if encode_attr_name(&name) == wire => std::borrow::Cow::Owned(name),
        _ => std::borrow::Cow::Borrowed(wire),
    }
}

fn sql_literal(value: &Value) -> Result<String, TurbopufferError> {
    match value {
        Value::String(s) => Ok(format!("'{}'", s.replace('\'', "''"))),
        Value::Number(n) => Ok(n.to_string()),
        Value::Bool(b) => Ok(b.to_string()),
        Value::Null => Ok("NULL".to_string()),
        _ => Err(TurbopufferError::Other(
            "UnsupportedByStore: filter value must be scalar".to_string(),
        )),
    }
}

fn id_eq_filter(id: &str) -> String {
    let column = id_filter_column(std::slice::from_ref(&id));
    format!("{column} = '{}'", id.replace('\'', "''"))
}

fn id_in_filter(ids: &[String]) -> String {
    let column = id_filter_column(ids);
    let ids = ids
        .iter()
        .map(|id| format!("'{}'", id.replace('\'', "''")))
        .collect::<Vec<_>>();
    format!("{column} IN ({})", ids.join(", "))
}

// Portable fetch keys use a string representation, including for numeric
// namespaces. The gateway probes the namespace marker even in numeric
// namespaces, where comparing it directly to UInt64 would fail planning.
fn id_filter_column(ids: &[impl AsRef<str>]) -> &'static str {
    if ids.iter().any(|id| {
        let id = id.as_ref();
        id == crate::latest_relation::NAMESPACE_META_ID || id.parse::<u64>().is_ok()
    }) {
        "arrow_cast(id, 'Utf8')"
    } else {
        "id"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    use axum::extract::{Query, State};
    use axum::http::HeaderMap;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use serde::Deserialize;
    use tokio::net::TcpListener;

    #[test]
    fn translates_basic_filters_to_sql() {
        assert_eq!(
            turbolisp_to_sql(&json!(["section", "Eq", "warnings"])).unwrap(),
            "section = 'warnings'"
        );
        assert_eq!(
            turbolisp_to_sql(&json!(["events", "Eq", null])).unwrap(),
            "events IS NULL"
        );
        assert_eq!(
            turbolisp_to_sql(&json!(["events", "NotEq", null])).unwrap(),
            "events IS NOT NULL"
        );
        assert_eq!(
            turbolisp_to_sql(&json!([
                "And",
                [["section", "Eq", "warnings"], ["score", "Gte", 2]]
            ]))
            .unwrap(),
            "(section = 'warnings' AND score >= 2)"
        );
        assert_eq!(
            turbolisp_to_sql(&json!(["openfda", "Contains", "rx"])).unwrap(),
            "array_has(openfda, 'rx')"
        );
        assert_eq!(
            turbolisp_to_sql(&json!(["route", "ContainsAny", ["ORAL", "INTRAVENOUS"]])).unwrap(),
            "(array_has(route, 'ORAL') OR array_has(route, 'INTRAVENOUS'))"
        );
    }

    #[test]
    fn translates_scalar_globs_inside_boolean_filters() {
        let sql = turbolisp_to_sql(&json!([
            "And",
            [
                ["filename", "NotGlob", "/vendor/**"],
                [
                    "Or",
                    [
                        ["filename", "Glob", "**.tsx"],
                        ["filename", "Glob", "bob's_?.js"]
                    ]
                ]
            ]
        ]))
        .unwrap();
        assert_eq!(
            sql,
            r"(NOT coalesce(regexp_like(filename, '(?s)^/vendor/.*$'), false) AND (regexp_like(filename, '(?s)^.*\.tsx$') OR regexp_like(filename, '(?s)^bob''s_.\.js$')))"
        );
        let error = turbolisp_to_sql(&json!(["filename", "Glob", "[ab].txt"])).unwrap_err();
        assert!(error.to_string().contains("advanced_filters"));
    }

    #[test]
    fn rejects_unportable_filters_by_name() {
        let err = turbolisp_to_sql(&json!(["text", "Fuzzy", "typo"])).unwrap_err();
        assert!(format!("{err}").contains("UnsupportedByStore"));
    }

    #[tokio::test]
    async fn attribute_only_upserts_keep_typed_ids_and_attributes() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(None, &base_url);
        for (namespace, id) in [("numbers", json!(u64::MAX)), ("strings", json!("007"))] {
            let mut attributes = HashMap::from([("score".to_owned(), json!(14))]);
            if id.is_u64() {
                attributes.insert(WIRE_ID_ATTR.to_owned(), id.clone());
            }
            client
                .upsert(
                    namespace,
                    &[UpsertDoc {
                        id: SearchId::from_value(&id).unwrap().as_string(),
                        vector: None,
                        vectors: None,
                        attributes,
                    }],
                )
                .await
                .unwrap();
            assert_eq!(
                captured.lock().unwrap().last().unwrap()["rows"],
                json!([{"id": id, "vector": [0.0], "attributes": {"score": 14}}])
            );
        }
    }

    #[tokio::test]
    async fn order_and_group_count_consume_every_filtered_page() {
        use axum::extract::Query;
        use axum::routing::get;
        use axum::{Json, Router};

        let app = Router::new().route(
            "/ns/test/list",
            get(|Query(query): Query<HashMap<String, String>>| async move {
                assert_eq!(query["filter"], "active = true");
                match query.get("cursor").map(String::as_str) {
                    None => Json(json!({
                        "rows": [{"id": u64::MAX, "vector": [0.0], "attributes": {"group": "x", "score": 2}}],
                        "next_cursor": "next",
                    })),
                    Some("next") => Json(json!({
                        "rows": [
                            {"id": u64::MAX - 1, "vector": [0.0], "attributes": {"group": "x", "score": 3}},
                            {"id": 3, "vector": [0.0], "attributes": {"score": 7}},
                        ],
                        "next_cursor": null,
                    })),
                    other => panic!("unexpected cursor: {other:?}"),
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = HttpSearchClient::new(None, &format!("http://{address}"));
        let filter = json!(["active", "Eq", true]);
        let ordered = client
            .ranked_query(
                "test",
                &json!(["id", "desc"]),
                2,
                Some(&filter),
                Some(&IncludeAttributes::Fields(vec!["score".into()])),
            )
            .await
            .unwrap();
        assert_eq!(
            ordered.rows.into_iter().map(wire_row).collect::<Vec<_>>(),
            json!([{"id":u64::MAX,"score":2},{"id":u64::MAX-1,"score":3}])
                .as_array()
                .unwrap()
                .clone(),
        );
        let grouped = client
            .aggregate(
                "test",
                &json!({
                    "aggregate_by": {"n": ["Count", "id"]}, "group_by": ["group"],
                    "filters": filter, "top_k": 2,
                }),
            )
            .await
            .unwrap();
        assert_eq!(
            grouped,
            json!({"aggregation_groups":[{"group":null,"n":1},{"group":"x","n":2}],"billing":{}})
        );
    }

    /// Mock engine with `/scalar-query`; records every request body. Replies
    /// come from `reply` (status, body) per request.
    async fn spawn_scalar_server(
        seen: Arc<Mutex<Vec<(String, Value)>>>,
        reply: impl Fn(&Value) -> (u16, Value) + Send + Sync + 'static,
    ) -> HttpSearchClient {
        use axum::extract::Path as AxumPath;
        use axum::http::StatusCode;
        let reply = Arc::new(reply);
        let seen_info = Arc::clone(&seen);
        let app = Router::new()
            .route(
                "/ns/{ns}/scalar-query",
                post(
                    move |AxumPath(ns): AxumPath<String>, Json(body): Json<Value>| {
                        let (status, response) = reply(&body);
                        seen.lock().unwrap().push((ns, body));
                        async move { (StatusCode::from_u16(status).unwrap(), Json(response)) }
                    },
                ),
            )
            .route(
                "/ns/{ns}",
                get(move |AxumPath(ns): AxumPath<String>| {
                    seen_info.lock().unwrap().push((ns, json!("info")));
                    async {
                        Json(json!({"schema": [
                            {"name": "id", "data_type": "Utf8"},
                            {"name": "score", "data_type": "Int64"},
                            {"name": "hlenc_my_2dbool", "data_type": "Boolean"},
                        ]}))
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        HttpSearchClient::new(None, &format!("http://{address}"))
    }

    fn scalar_requests(seen: &Mutex<Vec<(String, Value)>>) -> Vec<Value> {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body.is_object())
            .map(|(_, body)| body.clone())
            .collect()
    }

    #[tokio::test]
    async fn order_by_descending_uses_scalar_query_with_projection_and_filter() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client = spawn_scalar_server(Arc::clone(&seen), |_| {
            (
                200,
                json!({"rows": [
                    {"id": 7, "hlenc_my_2dbool": true, "score": 9},
                    {"id": 2, "hlenc_my_2dbool": null, "score": 9},
                ]}),
            )
        })
        .await;
        let filter = json!(["my-bool", "Eq", true]);
        let rows = client
            .ranked_query(
                "orders",
                &json!(["score", "desc"]),
                2,
                Some(&filter),
                Some(&IncludeAttributes::Fields(vec![
                    "score".into(),
                    "my-bool".into(),
                    "score".into(),
                    "id".into(),
                ])),
            )
            .await
            .unwrap()
            .rows;
        assert_eq!(
            rows.into_iter().map(wire_row).collect::<Vec<_>>(),
            vec![
                json!({"id": 7, "score": 9, "my-bool": true}),
                // Unset values in an existing column stay null, as in `/list`.
                json!({"id": 2, "score": 9, "my-bool": null}),
            ]
        );
        assert_eq!(
            scalar_requests(&seen),
            vec![json!({
                "operation": "order_by",
                "field": "score",
                "direction": "desc",
                "limit": 2,
                "attributes": ["score", "hlenc_my_2dbool"],
                "filter": "hlenc_my_2dbool = true",
            })]
        );
        assert_eq!(seen.lock().unwrap()[0].0, "orders");
    }

    #[tokio::test]
    async fn order_by_ascending_puts_nulls_first_then_ties_by_id() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client = spawn_scalar_server(Arc::clone(&seen), |request| {
            let filter = request["filter"].as_str().unwrap_or_default();
            if filter.ends_with("IS NULL") {
                (200, json!({"rows": [{"id": "a"}, {"id": "b"}]}))
            } else {
                (200, json!({"rows": [{"id": "z", "score": 1}]}))
            }
        })
        .await;
        let filter = json!(["active", "Eq", true]);
        let rows = client
            .ranked_query(
                "ns",
                &json!(["score", "asc"]),
                3,
                Some(&filter),
                Some(&IncludeAttributes::Fields(vec!["score".into()])),
            )
            .await
            .unwrap()
            .rows;
        assert_eq!(
            rows.into_iter().map(wire_row).collect::<Vec<_>>(),
            vec![
                json!({"id": "a"}),
                json!({"id": "b"}),
                json!({"id": "z", "score": 1})
            ]
        );
        let requests = scalar_requests(&seen);
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0]["filter"],
            "(active = true) AND \"score\" IS NULL"
        );
        assert_eq!(requests[0]["limit"], 3);
        assert_eq!(
            requests[1]["filter"],
            "(active = true) AND \"score\" IS NOT NULL"
        );
        // Only the remainder is requested after the null rows.
        assert_eq!(requests[1]["limit"], 1);
        assert_eq!(requests[1]["direction"], "asc");
    }

    #[tokio::test]
    async fn order_by_ascending_skips_the_remainder_when_nulls_fill_top_k() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client = spawn_scalar_server(Arc::clone(&seen), |_| {
            (200, json!({"rows": [{"id": 1}, {"id": 2}]}))
        })
        .await;
        let rows = client
            .ranked_query(
                "ns",
                &json!(["score", "asc"]),
                2,
                None,
                Some(&IncludeAttributes::All(false)),
            )
            .await
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 2);
        let requests = scalar_requests(&seen);
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["filter"], "\"score\" IS NULL");
        assert_eq!(requests[0]["attributes"], json!([]));
    }

    #[tokio::test]
    async fn order_by_default_projection_uses_namespace_schema() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client = spawn_scalar_server(Arc::clone(&seen), |_| {
            (200, json!({"rows": [{"id": 5, "score": 3}]}))
        })
        .await;
        let rows = client
            .ranked_query("ns", &json!(["id", "asc"]), 5, None, None)
            .await
            .unwrap()
            .rows;
        assert_eq!(
            rows.into_iter().map(wire_row).collect::<Vec<_>>(),
            vec![json!({"id": 5, "score": 3})]
        );
        // id ordering has no nulls, so a single ascending request is enough.
        assert_eq!(
            scalar_requests(&seen),
            vec![json!({
                "operation": "order_by", "field": "id", "direction": "asc", "limit": 5,
                "attributes": ["score", "hlenc_my_2dbool"],
            })]
        );
    }

    #[tokio::test]
    async fn order_by_empty_namespace_returns_no_rows() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client = spawn_scalar_server(seen, |_| (200, json!({"rows": []}))).await;
        for direction in ["asc", "desc"] {
            let rows = client
                .ranked_query(
                    "empty",
                    &json!(["score", direction]),
                    10,
                    None,
                    Some(&IncludeAttributes::All(false)),
                )
                .await
                .unwrap()
                .rows;
            assert!(rows.is_empty());
        }
    }

    #[tokio::test]
    async fn order_by_falls_back_to_list_scan_when_scalar_query_is_unavailable() {
        for status in [400, 404, 405] {
            let seen = Arc::new(Mutex::new(Vec::new()));
            let app_seen = Arc::clone(&seen);
            let client =
                spawn_scalar_server(app_seen, move |_| (status, json!({"error": "unsupported"})))
                    .await;
            // The mock has no /list route, so the fallback scan 404s: that
            // proves the scan ran, and the original error is not masked.
            let error = client
                .ranked_query("ns", &json!(["score", "desc"]), 3, None, None)
                .await
                .unwrap_err();
            assert!(
                matches!(&error, TurbopufferError::Response(r) if r.status == 404),
                "{error:?}"
            );
            assert!(!scalar_requests(&seen).is_empty());
        }
        // Server errors are surfaced rather than silently rescanned.
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client = spawn_scalar_server(seen, |_| (500, json!({"error": "boom"}))).await;
        let error = client
            .ranked_query("ns", &json!(["score", "desc"]), 3, None, None)
            .await
            .unwrap_err();
        assert!(matches!(&error, TurbopufferError::Response(r) if r.status == 500));
    }

    #[tokio::test]
    async fn order_by_beyond_scalar_query_limit_or_on_text_scans_instead() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client = spawn_scalar_server(Arc::clone(&seen), |_| (200, json!({"rows": []}))).await;
        for (field, top_k) in [("score", 10_001), ("text", 5)] {
            let _ = client
                .ranked_query(
                    "ns",
                    &json!([field, "asc"]),
                    top_k,
                    None,
                    Some(&IncludeAttributes::All(false)),
                )
                .await;
        }
        assert!(scalar_requests(&seen).is_empty());
    }

    #[tokio::test]
    async fn grouped_count_single_key_uses_scalar_query_and_keeps_null_first_order() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client = spawn_scalar_server(Arc::clone(&seen), |_| {
            (
                200,
                json!({"rows": [
                    {"keys": {"hlenc_my_2dbool": false}, "count": 3},
                    {"keys": {"hlenc_my_2dbool": true}, "count": 4},
                    {"keys": {"hlenc_my_2dbool": null}, "count": 1},
                ]}),
            )
        })
        .await;
        let filter = json!(["score", "Gte", 10]);
        let response = client
            .aggregate(
                "ns",
                &json!({
                    "aggregate_by": {"n": ["Count"]}, "group_by": ["my-bool"],
                    "filters": filter, "top_k": 2,
                }),
            )
            .await
            .unwrap();
        // Nulls sort first and top_k truncates after ordering, as in the scan.
        assert_eq!(
            response,
            json!({"aggregation_groups": [
                {"my-bool": null, "n": 1}, {"my-bool": false, "n": 3}
            ], "billing": {}})
        );
        assert_eq!(
            scalar_requests(&seen),
            vec![json!({
                "operation": "grouped_count",
                "group_by": ["hlenc_my_2dbool"],
                "filter": "score >= 10",
            })]
        );
    }

    #[tokio::test]
    async fn grouped_count_multi_key_maps_every_key_and_aggregate_name() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client = spawn_scalar_server(Arc::clone(&seen), |_| {
            (
                200,
                json!({"rows": [
                    {"keys": {"b": 2, "a": "y"}, "count": 5},
                    {"keys": {"b": 1, "a": "y"}, "count": 2},
                    {"keys": {"b": null, "a": "x"}, "count": 7},
                    {"keys": {"b": 1, "a": "x"}, "count": 1},
                ]}),
            )
        })
        .await;
        let response = client
            .aggregate(
                "ns",
                &json!({"aggregate_by": {"n": ["Count", "id"], "m": ["Count"]}, "group_by": ["a", "b"]}),
            )
            .await
            .unwrap();
        assert_eq!(
            response["aggregation_groups"],
            json!([
                {"a": "x", "b": null, "n": 7, "m": 7},
                {"a": "x", "b": 1, "n": 1, "m": 1},
                {"a": "y", "b": 1, "n": 2, "m": 2},
                {"a": "y", "b": 2, "n": 5, "m": 5},
            ])
        );
        assert_eq!(
            scalar_requests(&seen),
            vec![json!({"operation": "grouped_count", "group_by": ["a", "b"]})]
        );
    }

    #[tokio::test]
    async fn grouped_count_empty_result_and_fallback() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client = spawn_scalar_server(Arc::clone(&seen), |_| (200, json!({"rows": []}))).await;
        let response = client
            .aggregate(
                "ns",
                &json!({"aggregate_by": {"n": ["Count"]}, "group_by": ["a", "b"]}),
            )
            .await
            .unwrap();
        assert_eq!(response, json!({"aggregation_groups": [], "billing": {}}));

        // A 400 (unknown column, over budget) falls back to the list scan.
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client =
            spawn_scalar_server(Arc::clone(&seen), |_| (400, json!({"error": "bad"}))).await;
        let error = client
            .aggregate(
                "ns",
                &json!({"aggregate_by": {"n": ["Count"]}, "group_by": ["a"]}),
            )
            .await
            .unwrap_err();
        assert!(matches!(&error, TurbopufferError::Response(r) if r.status == 404));
        assert_eq!(scalar_requests(&seen).len(), 1);
    }

    #[tokio::test]
    async fn scalar_query_encodes_expanded_namespace_paths() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client = spawn_scalar_server(Arc::clone(&seen), |_| (200, json!({"rows": []}))).await;
        let prefix = "tpufbench_Cohere.1M-v3_";
        let long = format!("{prefix}{}", "A".repeat(128 - prefix.len()));
        for namespace in [long.as_str(), "a.b-C_d"] {
            client
                .aggregate(
                    namespace,
                    &json!({"aggregate_by": {"n": ["Count"]}, "group_by": ["a"]}),
                )
                .await
                .unwrap();
            assert_eq!(seen.lock().unwrap().last().unwrap().0, namespace);
        }
    }

    #[tokio::test]
    async fn upsert_maps_text_only_label_rows_to_search_wire() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        client
            .upsert(
                "drug-labels",
                &[UpsertDoc {
                    id: "set-a#bw#0".to_string(),
                    vector: None,
                    vectors: None,
                    attributes: HashMap::from([
                        (
                            "text".to_string(),
                            Value::String("boxed warning hepatotoxicity".to_string()),
                        ),
                        (
                            "section".to_string(),
                            Value::String("boxed_warning".to_string()),
                        ),
                        ("route".to_string(), json!(["ORAL", "INTRAVENOUS"])),
                    ]),
                }],
            )
            .await
            .unwrap();

        let bodies = captured.lock().unwrap();
        assert_eq!(bodies.len(), 1);
        let row = &bodies[0]["rows"][0];
        assert_eq!(row["id"], "set-a#bw#0");
        assert_eq!(row["vector"], json!([0.0]));
        assert_eq!(row["text"], "boxed warning hepatotoxicity");
        assert_eq!(row["attributes"]["section"], "boxed_warning");
        assert_eq!(row["attributes"]["route"], json!(["ORAL", "INTRAVENOUS"]));
        assert!(row["attributes"].get("text").is_none());
    }

    #[tokio::test]
    async fn numeric_write_id_is_native_and_not_an_attribute() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(None, &base_url);
        client
            .upsert(
                "numbers",
                &[UpsertDoc {
                    id: u64::MAX.to_string(),
                    vector: Some(vec![1.0]),
                    vectors: None,
                    attributes: HashMap::from([(WIRE_ID_ATTR.to_owned(), json!(u64::MAX))]),
                }],
            )
            .await
            .unwrap();
        let bodies = captured.lock().unwrap();
        assert_eq!(bodies[0]["rows"][0]["id"], json!(u64::MAX));
        assert_eq!(bodies[0]["rows"][0]["attributes"], json!({}));
    }

    #[test]
    fn native_query_ids_keep_their_json_type() {
        let body = json!({"results": [{"id": u64::MAX}, {"id": u64::MAX.to_string()}]});
        let rows = search_results_to_query_results(&body, None);
        assert_eq!(rows[0].id, rows[1].id);
        assert!(rows[0].numeric_id);
        assert!(!rows[1].numeric_id);
    }

    #[test]
    fn namespace_marker_filter_works_for_numeric_search_ids() {
        let filter = id_eq_filter(crate::latest_relation::NAMESPACE_META_ID);
        assert_eq!(
            filter,
            "arrow_cast(id, 'Utf8') = '_hevlayer:namespace_meta'"
        );
    }

    #[test]
    fn search_metadata_projects_native_row_count_schema_and_timestamp() {
        let body = wire_metadata(
            "example",
            &json!({
                "row_count": 7,
                "approx_logical_bytes": 10,
                "last_write_ms": 1000,
                "vector_dim": 4,
                "has_fts_index": true,
                "schema": [{"name":"category","data_type":"Utf8"}],
            }),
        );
        assert_eq!(
            body,
            json!({
                "id": "example",
                "schema": {
                    "category": {"type": "string"},
                    "vector": {"type": "[4]f32", "ann": true},
                    "text": {"type": "string", "full_text_search": true},
                },
                "approx_row_count": 7,
                "approx_num_rows": 7,
                "approx_logical_bytes": 10,
                "approx_size_bytes": 10,
                "index": {"status": "up-to-date"},
                "updated_at": "1970-01-01T00:00:01+00:00",
                "last_write_at": "1970-01-01T00:00:01+00:00",
            })
        );
    }

    #[tokio::test]
    async fn keyless_client_omits_authorization_header() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(None, &base_url);

        client.hint_cache_warm("drug-labels").await.unwrap();

        let bodies = captured.lock().unwrap();
        assert_eq!(bodies.len(), 1);
        assert_eq!(bodies[0]["authorization"], Value::Null);
    }

    #[tokio::test]
    async fn upsert_maps_multivector_rows_to_search_wire() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        client
            .upsert(
                "late-interaction",
                &[UpsertDoc {
                    id: "shot-1".to_string(),
                    vector: None,
                    vectors: Some(vec![vec![0.1, 0.2], vec![0.3, 0.4]]),
                    attributes: HashMap::from([(
                        "kind".to_string(),
                        Value::String("shot".to_string()),
                    )]),
                }],
            )
            .await
            .unwrap();

        let bodies = captured.lock().unwrap();
        let row = &bodies[0]["rows"][0];
        assert_eq!(row["id"], "shot-1");
        assert_eq!(row["vector"], json!([0.1, 0.2]));
        assert_eq!(row["vectors"], json!([[0.1, 0.2], [0.3, 0.4]]));
        assert_eq!(row["attributes"]["kind"], "shot");
        assert!(row["attributes"].get("vectors").is_none());
    }

    #[tokio::test]
    async fn multi_ranked_query_runs_projected_legs_and_fuses_typed_ids() {
        let app = Router::new().route(
            "/ns/demo/query",
            post(|Json(body): Json<Value>| async move {
                let rows = if body.get("vector").is_some() {
                    assert_eq!(body["k"], 2);
                    assert_eq!(body["filter"], "section = 'warnings'");
                    vec![json!("1"), json!(1)]
                } else {
                    assert_eq!(body["k"], 1);
                    assert_eq!(body["text"], "example");
                    vec![json!(1)]
                };
                let results: Vec<_> = rows.into_iter().map(|id| {
                    json!({"id": id, "score": 1.0, "attributes": {"section": "warnings", "extra": true}})
                }).collect();
                Json(json!({"results": results, "billing": {"queried_bytes": 5}}))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = HttpSearchClient::new(None, &format!("http://{address}"));
        let legs = [
            json!({"rank_by": ["vector", "ANN", [1.0]], "top_k": 2,
                "filters": ["section", "Eq", "warnings"], "include_attributes": ["section"]}),
            json!({"rank_by": ["text", "BM25", "example"], "limit": 1, "include_attributes": false}),
        ];
        let result = client
            .multi_ranked_query("demo", &legs, None)
            .await
            .unwrap();
        assert_eq!(
            result,
            json!({
                "results": [
                    {"rows": [
                        {"id": "1", "$dist": 1.0, "section": "warnings"},
                        {"id": 1, "$dist": 1.0, "section": "warnings"},
                    ]},
                    {"rows": [{"id": 1, "$dist": 1.0}]},
                ],
                "billing": {"queried_bytes": 10},
            })
        );

        let result = client
            .multi_ranked_query("demo", &legs, Some(&json!(["RRF"])))
            .await
            .unwrap();
        assert_eq!(result["rows"][0]["id"], 1);
        assert_eq!(result["rows"][1]["id"], "1");
        assert_eq!(result["rows"][0]["$score"], json!(1.0 / 62.0 + 1.0 / 61.0));
        assert!(result["rows"][0].get("$dist").is_none());

        let body = json!({
            "queries": legs,
            "rerank_by": ["RRF", {"rank_constant": 10, "weights": [10, 0.01]}],
            "top_k": 1,
            "include_attributes": ["section"],
        });
        let response = client
            .passthrough("POST", "/v2/namespaces/demo/query", None, Some(body))
            .await
            .unwrap();
        assert_eq!(response.status, 200);
        let mut result: Value = serde_json::from_slice(&response.body).unwrap();
        let score = result["rows"][0]
            .as_object_mut()
            .unwrap()
            .remove("$score")
            .unwrap()
            .as_f64()
            .unwrap();
        assert!((score - 10.0 / 11.0).abs() < 1e-12);
        assert_eq!(
            result,
            json!({
                "rows": [{"id": "1", "section": "warnings"}],
                "billing": {"queried_bytes": 10},
            })
        );
    }

    #[test]
    fn rrf_rejects_weights_that_do_not_match_the_legs() {
        for weights in [json!([1]), json!([1, -1]), json!([0, 0])] {
            assert!(parse_rrf(&json!(["RRF", {"weights": weights}]), 2).is_err());
        }
    }

    #[tokio::test]
    async fn ranked_query_maps_hybrid_text_to_search_text_query() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        let out = client
            .ranked_query(
                "drug-labels",
                &json!(["text", "HybridText", "liver injury"]),
                5,
                Some(&json!([
                    "And",
                    [
                        ["section", "Eq", "boxed_warning"],
                        [
                            "text",
                            "Fuzzy",
                            "injury",
                            {"max_edit_distance": [
                                {"min_query_chars": 3, "distance": 0},
                                {"min_query_chars": 6, "distance": 1}
                            ]}
                        ]
                    ]
                ])),
                Some(&IncludeAttributes::Fields(vec![
                    "text".into(),
                    "section".into(),
                ])),
            )
            .await
            .unwrap();

        let bodies = captured.lock().unwrap();
        assert_eq!(bodies[0]["text"], "liver injury");
        assert_eq!(bodies[0]["k"], 5);
        assert_eq!(bodies[0]["filter"], "section = 'boxed_warning'");
        assert_eq!(bodies[0]["fuzzy"], json!({"max_edit_distance": 1}));
        assert_eq!(out.rows[0].id, "set-a#bw#0");
        assert_eq!(
            out.rows[0].attributes["text"],
            "boxed warning hepatotoxicity"
        );
        assert_eq!(out.rows[0].attributes["section"], "boxed_warning");
        assert!(!out.rows[0].attributes.contains_key("route"));
    }

    #[tokio::test]
    async fn ranked_query_maps_multivector_ann_to_search_vectors() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        let out = client
            .ranked_query(
                "late-interaction",
                &json!(["vectors", "ANN", [[0.1, 0.2], [0.3, 0.4]]]),
                7,
                Some(&json!(["kind", "Eq", "shot"])),
                None,
            )
            .await
            .unwrap();

        assert_eq!(out.rows[0].id, "set-a#bw#0");
        let bodies = captured.lock().unwrap();
        let body = bodies.last().unwrap();
        assert_eq!(body["k"], 7);
        let vectors = body["vectors"].as_array().unwrap();
        assert_eq!(vectors.len(), 2);
        assert_eq!(vectors[0].as_array().unwrap().len(), 2);
        assert!((vectors[0][0].as_f64().unwrap() - 0.1).abs() < 0.000001);
        assert!((vectors[1][1].as_f64().unwrap() - 0.4).abs() < 0.000001);
        assert!(body.get("vector").is_none());
        assert_eq!(body["filter"], "kind = 'shot'");
    }

    #[tokio::test]
    async fn ranked_query_rejects_malformed_ann_vectors_for_search() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        for rank_by in [
            json!(["vector", "ANN", []]),
            json!(["vectors", "ANN", [[]]]),
            json!(["vectors", "ANN", [[0.1], []]]),
            json!(["vectors", "ANN", [[0.1], ["bad"]]]),
        ] {
            let err = client
                .ranked_query("late-interaction", &rank_by, 7, None, None)
                .await
                .unwrap_err();

            assert!(
                format!("{err}").contains("UnsupportedByStore"),
                "unexpected error for {rank_by}: {err}"
            );
        }

        assert!(captured.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn facet_posts_label_contains_any_filter_to_search() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        let buckets = client
            .facet(
                "drug-labels",
                Some(&json!([
                    "And",
                    [
                        ["section", "Eq", "boxed_warning"],
                        ["route", "ContainsAny", ["ORAL", "INTRAVENOUS"]]
                    ]
                ])),
                "route",
                10,
            )
            .await
            .unwrap();

        let bodies = captured.lock().unwrap();
        assert_eq!(bodies[0]["fields"], json!(["route"]));
        assert_eq!(
            bodies[0]["filter"],
            "(section = 'boxed_warning' AND (array_has(route, 'ORAL') OR array_has(route, 'INTRAVENOUS')))"
        );
        assert_eq!(buckets[0].value, "ORAL");
        assert_eq!(buckets[0].doc_count, 2);
    }

    #[tokio::test]
    async fn delete_posts_string_ids_to_search_delete_endpoint() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        client
            .delete(
                "drug-labels",
                &[
                    "set-a#warnings#0".to_string(),
                    "set-b'special#dosage#1".to_string(),
                ],
            )
            .await
            .unwrap();

        let bodies = captured.lock().unwrap();
        assert_eq!(
            bodies[0]["ids"],
            json!(["set-a#warnings#0", "set-b'special#dosage#1"])
        );
    }

    #[tokio::test]
    async fn delete_numeric_ids_preserves_unsigned_range() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(None, &base_url);

        client
            .delete("numbers", &[u64::MAX.to_string()])
            .await
            .unwrap();

        let bodies = captured.lock().unwrap();
        assert_eq!(
            bodies[0],
            json!({
                "filter": "id IN (arrow_cast('18446744073709551615', 'UInt64'))"
            })
        );
    }

    #[tokio::test]
    async fn delete_by_filter_posts_translated_sql_to_search_delete_endpoint() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        client
            .delete_by_filter("drug-labels", &json!(["section", "Eq", "boxed_warning"]))
            .await
            .unwrap();

        let bodies = captured.lock().unwrap();
        assert_eq!(bodies[0]["filter"], "section = 'boxed_warning'");
    }

    #[tokio::test]
    async fn scan_page_translates_filter_to_search_list_filter() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        let page = client
            .scan_page(
                "drug-labels",
                None,
                25,
                Some(&json!(["section", "Eq", "boxed_warning"])),
                Some(&["text".into(), "section".into()]),
            )
            .await
            .unwrap();

        let bodies = captured.lock().unwrap();
        assert_eq!(bodies[0]["list_limit"], "25");
        assert_eq!(bodies[0]["list_order"], "asc");
        assert_eq!(bodies[0]["list_filter"], "section = 'boxed_warning'");
        assert!(bodies[0]["list_cursor"].is_null());
        assert_eq!(page.documents[0].id, "set-a#bw#0");
        assert_eq!(
            page.documents[0].attributes["text"],
            "boxed warning hepatotoxicity"
        );
        assert_eq!(page.documents[0].attributes["section"], "boxed_warning");
        assert!(!page.documents[0].attributes.contains_key("route"));
    }

    #[tokio::test]
    async fn scan_page_clamps_to_search_backend_limit() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        client
            .scan_page("drug-labels", None, 1000, None, Some(&["section".into()]))
            .await
            .unwrap();

        let bodies = captured.lock().unwrap();
        assert_eq!(bodies[0]["list_limit"], "500");
    }

    #[tokio::test]
    async fn fetch_many_uses_filtered_search_list_by_id() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        let rows = client
            .fetch_many(
                "drug-labels",
                &[
                    "set-a#bw#0".to_string(),
                    "set-b'special#warnings#1".to_string(),
                ],
            )
            .await
            .unwrap();

        let bodies = captured.lock().unwrap();
        assert_eq!(bodies[0]["list_limit"], "2");
        assert_eq!(
            bodies[0]["list_filter"],
            "id IN ('set-a#bw#0', 'set-b''special#warnings#1')"
        );
        assert!(bodies[0]["list_cursor"].is_null());
        assert_eq!(rows["set-a#bw#0"].attributes["section"], "boxed_warning");
        assert_eq!(
            rows["set-b'special#warnings#1"].attributes["section"],
            "warnings"
        );
    }

    #[tokio::test]
    async fn fetch_vector_uses_filtered_search_list_by_id() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        let vector = client
            .fetch_vector("drug-labels", "set-b'special#warnings#1")
            .await
            .unwrap()
            .unwrap();

        let bodies = captured.lock().unwrap();
        assert_eq!(bodies[0]["list_limit"], "1");
        assert_eq!(bodies[0]["list_filter"], "id = 'set-b''special#warnings#1'");
        assert_eq!(vector, vec![1.0]);
    }

    #[tokio::test]
    async fn head_namespace_marks_search_stable_with_count_settle_key() {
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let base_url = spawn_capture_server(Arc::clone(&captured)).await;
        let client = HttpSearchClient::new(Some("data-key"), &base_url);

        let meta = client.head_namespace("drug-labels").await.unwrap();

        assert_eq!(meta.index_status, IndexStatus::Stable);
        assert_eq!(meta.approx_row_count, 7);
        assert_eq!(meta.count_settle, Some(7));
        assert_eq!(meta.raw["namespace"], "drug-labels");
    }

    #[test]
    fn attribute_names_round_trip_without_collisions() {
        // Engine-valid names are untouched.
        for name in ["score", "my_bool", "A1", "text", "x"] {
            assert_eq!(encode_attr_name(name), name);
            assert_eq!(decode_attr_name(name), name);
        }
        assert_eq!(encode_attr_name("my-bool"), "hlenc_my_2dbool");
        assert_eq!(
            encode_attr_name("My-Str"),
            "hlenc__4d".to_owned() + "y_2d_53tr"
        );
        let names = [
            "my-bool",
            "my-str",
            "my_bool",
            "my.bool",
            "-",
            "a b",
            "naïve-ü",
            "日本-語",
            "$dist",
            "hlenc_my_2dbool",
            "hlenc_",
            "hlenc_hlenc_5f",
            "hlenc_my-bool",
            "HLENC_x",
            "_x-",
        ];
        let mut wire = HashSet::new();
        for name in names {
            let encoded = encode_attr_name(name).into_owned();
            assert!(
                encoded
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_'),
                "{encoded}"
            );
            assert_eq!(decode_attr_name(&encoded), name, "{name}");
            assert!(wire.insert(encoded), "collision for {name}");
        }
        // Wire names the encoder cannot have produced are left alone.
        for foreign in [
            "hlenc_zz_",
            "hlenc_A",
            "hlenc__2D",
            "hlenc__ff",
            "hlenc_x_2",
        ] {
            assert_eq!(decode_attr_name(foreign), foreign);
        }
    }

    #[test]
    fn filters_encode_hyphenated_fields() {
        assert_eq!(
            turbolisp_to_sql(&json!([
                "And",
                [["my-bool", "Eq", true], ["my_str", "In", ["a"]]]
            ]))
            .unwrap(),
            "(hlenc_my_2dbool = true AND my_str IN ('a'))"
        );
    }

    #[tokio::test]
    async fn hyphenated_attributes_round_trip_the_whole_lifecycle() {
        use axum::extract::Query;
        use axum::routing::{get, post};
        use axum::{Json, Router};

        #[derive(Default)]
        struct Wire {
            rows: Vec<Value>,
            filters: Vec<String>,
        }
        type Shared = Arc<Mutex<Wire>>;
        async fn upsert(State(wire): State<Shared>, Json(body): Json<Value>) -> Json<Value> {
            let mut wire = wire.lock().unwrap();
            for row in body["rows"].as_array().unwrap() {
                let id = row["id"].clone();
                wire.rows.retain(|stored| stored["id"] != id);
                wire.rows.push(row.clone());
            }
            Json(json!({"upserted": 1}))
        }
        async fn list(
            State(wire): State<Shared>,
            Query(query): Query<HashMap<String, String>>,
        ) -> Json<Value> {
            let mut wire = wire.lock().unwrap();
            if let Some(filter) = query.get("filter") {
                wire.filters.push(filter.clone());
            }
            let rows = wire.rows.clone();
            let rows = match query.get("filter").and_then(|f| f.strip_prefix("id = '")) {
                Some(id) => rows
                    .into_iter()
                    .filter(|row| format!("{}'", row["id"].as_str().unwrap()) == id)
                    .collect(),
                None => rows,
            };
            Json(json!({"rows": rows, "next_cursor": null}))
        }
        async fn info() -> Json<Value> {
            Json(json!({
                "id_type": "string",
                "row_count": 2,
                "schema": [
                    {"name": "hlenc_my_2dbool", "data_type": "Boolean"},
                    {"name": "my_str", "data_type": "Utf8"}
                ]
            }))
        }
        let wire = Shared::default();
        let app = Router::new()
            .route("/ns/{ns}", get(info))
            .route("/ns/{ns}/upsert", post(upsert))
            .route("/ns/{ns}/list", get(list))
            .with_state(Arc::clone(&wire));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = HttpSearchClient::new(None, &base_url);

        let doc = |id: &str, flag: bool, name: &str| UpsertDoc {
            id: id.to_owned(),
            vector: Some(vec![0.0]),
            vectors: None,
            attributes: HashMap::from([
                ("my-bool".to_owned(), json!(flag)),
                ("my-str".to_owned(), json!(name)),
                ("hlenc_my_2dbool".to_owned(), json!("literal")),
                ("plain".to_owned(), json!(1)),
            ]),
        };
        client
            .upsert("ns", &[doc("a", true, "x"), doc("b", false, "y")])
            .await
            .unwrap();
        // Request: encoded on the wire, valid names unchanged, no collisions.
        let stored = wire.lock().unwrap().rows[0]["attributes"].clone();
        let keys: HashSet<_> = stored.as_object().unwrap().keys().cloned().collect();
        assert_eq!(
            keys,
            HashSet::from(
                [
                    "hlenc_my_2dbool",
                    "hlenc_my_2dstr",
                    "hlenc_hlenc_5fmy_5f2dbool",
                    "plain"
                ]
                .map(str::to_owned)
            )
        );
        // Response: decoded back to the caller's names.
        let fetched = client.fetch("ns", "a").await.unwrap().unwrap();
        assert_eq!(fetched.attributes["my-bool"], json!(true));
        assert_eq!(fetched.attributes["hlenc_my_2dbool"], json!("literal"));
        assert_eq!(fetched.attributes["my-str"], json!("x"));

        // A patch of a missing row is ignored, as on Turbopuffer.
        client
            .patch(
                "ns",
                &[PatchDoc {
                    id: "missing".to_owned(),
                    attributes: HashMap::from([("my-bool".to_owned(), json!(true))]),
                }],
            )
            .await
            .unwrap();
        assert_eq!(wire.lock().unwrap().rows.len(), 2);

        // Patch merges decoded names and re-encodes them.
        client
            .patch(
                "ns",
                &[PatchDoc {
                    id: "a".to_owned(),
                    attributes: HashMap::from([("my-str".to_owned(), json!("patched"))]),
                }],
            )
            .await
            .unwrap();
        let fetched = client.fetch("ns", "a").await.unwrap().unwrap();
        assert_eq!(fetched.attributes["my-str"], json!("patched"));
        assert_eq!(fetched.attributes["my-bool"], json!(true));
        client
            .patch_columns(
                "ns",
                &PatchColumns {
                    ids: vec!["b".to_owned()],
                    columns: HashMap::from([("my-bool".to_owned(), vec![json!(true)])]),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            client.fetch("ns", "b").await.unwrap().unwrap().attributes["my-bool"],
            json!(true)
        );

        // Filters, projection, order_by and group_by through the wire route.
        client
            .scan_page("ns", None, 10, Some(&json!(["my-bool", "Eq", true])), None)
            .await
            .unwrap();
        assert_eq!(
            wire.lock().unwrap().filters.last().unwrap(),
            "hlenc_my_2dbool = true"
        );
        let query = |body: Value| {
            let client = &client;
            async move {
                let response = client
                    .passthrough("POST", "/v2/namespaces/ns/query", None, Some(body))
                    .await
                    .unwrap();
                assert_eq!(
                    response.status,
                    200,
                    "{}",
                    String::from_utf8_lossy(&response.body)
                );
                serde_json::from_slice::<Value>(&response.body).unwrap()
            }
        };
        let ordered = query(json!({
            "rank_by": ["my-str", "desc"],
            "limit": 10,
            "include_attributes": ["my-str"],
        }))
        .await;
        assert_eq!(
            ordered["rows"],
            json!([{"id": "b", "my-str": "y"}, {"id": "a", "my-str": "patched"}])
        );
        let excluded = query(json!({
            "rank_by": ["my-str", "asc"],
            "exclude_attributes": ["my-bool", "plain", "hlenc_my_2dbool"],
            "filters": ["my-bool", "Eq", true],
        }))
        .await;
        assert_eq!(excluded["rows"][0], json!({"id": "a", "my-str": "patched"}));
        let grouped = query(json!({
            "aggregate_by": {"n": ["Count"]},
            "group_by": ["my-bool"],
        }))
        .await;
        assert_eq!(
            grouped["aggregation_groups"],
            json!([{"my-bool": true, "n": 2}])
        );
        let metadata = client.head_namespace("ns").await.unwrap();
        assert_eq!(metadata.raw["row_count"], 2);
        let meta = wire_metadata(
            "ns",
            &json!({"schema": [
                {"name": "hlenc_my_2dbool", "data_type": "Boolean"}
            ]}),
        );
        assert_eq!(meta["schema"]["my-bool"]["type"], "bool");
        let meta = wire_metadata(
            "ns",
            &json!({"vector_dim": 2, "distance_metric": "cosine", "row_count": 2}),
        );
        assert_eq!(meta["approx_num_rows"], 2);
        assert_eq!(
            meta["schema"]["vector"]["ann"],
            json!({"distance_metric": "cosine_distance"})
        );
    }

    #[tokio::test]
    async fn fts_index_built_once_after_batched_text_upserts_and_rebuilt_after_new_write() {
        use axum::extract::Path as AxumPath;
        use axum::http::StatusCode;
        use axum::routing::delete;
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        #[derive(Default)]
        struct FtsServer {
            fts_builds: AtomicUsize,
            op_polls: AtomicUsize,
            info_calls: AtomicUsize,
            queries: AtomicUsize,
        }
        type Shared = Arc<FtsServer>;

        let state = Shared::default();
        let app = Router::new()
            .route(
                "/ns/{ns}",
                get(|State(s): State<Shared>, AxumPath(ns): AxumPath<String>| async move {
                    s.info_calls.fetch_add(1, AtomicOrdering::SeqCst);
                    Json(json!({
                        "namespace": ns,
                        "row_count": 3,
                        "has_fts_index": s.fts_builds.load(AtomicOrdering::SeqCst) > 0,
                    }))
                })
                .delete(|| async { StatusCode::NO_CONTENT }),
            )
            .route(
                "/ns/{ns}/upsert",
                post(|| async { Json(json!({"upserted": 1})) }),
            )
            .route(
                "/ns/{ns}/fts-index",
                post(|State(s): State<Shared>, AxumPath(ns): AxumPath<String>| async move {
                    let n = s.fts_builds.fetch_add(1, AtomicOrdering::SeqCst) + 1;
                    (
                        StatusCode::ACCEPTED,
                        Json(json!({
                            "operation_id": format!("op-{n}"),
                            "kind": "fts_index",
                            "namespace": ns,
                            "status": "running",
                        })),
                    )
                }),
            )
            .route(
                "/operations/{op_id}",
                get(|State(s): State<Shared>| async move {
                    let polls = s.op_polls.fetch_add(1, AtomicOrdering::SeqCst);
                    let status = if polls % 2 == 0 {
                        "running"
                    } else {
                        "succeeded"
                    };
                    Json(json!({"status": status}))
                }),
            )
            .route(
                "/ns/{ns}/query",
                post(|State(s): State<Shared>| async move {
                    s.queries.fetch_add(1, AtomicOrdering::SeqCst);
                    Json(json!({
                        "results": [{"id": "d1", "score": 2.5, "text": "hello world", "attributes": {}}]
                    }))
                }),
            )
            .route("/ns/{ns}/delete", delete(|| async { StatusCode::OK }))
            .with_state(Arc::clone(&state));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = HttpSearchClient::new(None, &base_url);

        // 3 batched text upserts must NOT trigger intermediate FTS builds.
        for i in 0..3 {
            client
                .upsert(
                    "scifact-batch",
                    &[UpsertDoc {
                        id: format!("d{i}"),
                        vector: Some(vec![1.0, 0.0]),
                        vectors: None,
                        attributes: HashMap::from([(
                            "text".to_owned(),
                            Value::String(format!("document {i}")),
                        )]),
                    }],
                )
                .await
                .unwrap();
        }
        assert_eq!(state.fts_builds.load(AtomicOrdering::SeqCst), 0);

        // First BM25 query builds FTS once and polls until succeeded;
        // subsequent BM25 queries hit the clean fast path with zero extra builds or info calls.
        for _ in 0..3 {
            let out = client
                .ranked_query(
                    "scifact-batch",
                    &json!(["text", "BM25", "hello"]),
                    5,
                    None,
                    None,
                )
                .await
                .unwrap();
            assert_eq!(out.rows[0].id, "d1");
        }
        assert_eq!(state.fts_builds.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(state.info_calls.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(state.queries.load(AtomicOrdering::SeqCst), 3);

        // A vector-only upsert (no `text`) does not invalidate the FTS index.
        client
            .upsert(
                "scifact-batch",
                &[UpsertDoc {
                    id: "v1".to_owned(),
                    vector: Some(vec![0.0, 1.0]),
                    vectors: None,
                    attributes: HashMap::from([("tag".to_owned(), json!("dense"))]),
                }],
            )
            .await
            .unwrap();
        client
            .ranked_query(
                "scifact-batch",
                &json!(["text", "BM25", "hello"]),
                5,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(state.fts_builds.load(AtomicOrdering::SeqCst), 1);

        // A new text upsert marks the namespace dirty and triggers exactly one rebuild on next BM25 query.
        client
            .upsert(
                "scifact-batch",
                &[UpsertDoc {
                    id: "d3".to_owned(),
                    vector: Some(vec![0.5, 0.5]),
                    vectors: None,
                    attributes: HashMap::from([("text".to_owned(), json!("new document"))]),
                }],
            )
            .await
            .unwrap();
        client
            .ranked_query(
                "scifact-batch",
                &json!(["text", "HybridText", "new"]),
                5,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(state.fts_builds.load(AtomicOrdering::SeqCst), 2);

        // Deleting the namespace clears cached FTS state.
        client.delete_namespace("scifact-batch").await.unwrap();
        assert!(!client.fts.is_clean("scifact-batch"));
    }

    #[tokio::test]
    async fn fts_index_skips_rebuild_when_cold_client_sees_existing_index() {
        use axum::extract::Path as AxumPath;
        use axum::http::StatusCode;
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        let builds = Arc::new(AtomicUsize::new(0));
        let builds_for_handler = Arc::clone(&builds);
        let app = Router::new()
            .route(
                "/ns/{ns}",
                get(|AxumPath(ns): AxumPath<String>| async move {
                    Json(json!({
                        "namespace": ns,
                        "row_count": 10,
                        "has_fts_index": ns == "already-indexed",
                    }))
                }),
            )
            .route(
                "/ns/{ns}/fts-index",
                post(move |AxumPath(ns): AxumPath<String>| {
                    let builds = Arc::clone(&builds_for_handler);
                    async move {
                        builds.fetch_add(1, AtomicOrdering::SeqCst);
                        (
                            StatusCode::ACCEPTED,
                            Json(json!({
                                "operation_id": format!("op-{ns}"),
                                "status": "running",
                            })),
                        )
                    }
                }),
            )
            .route(
                "/operations/{op_id}",
                get(|| async { Json(json!({"status": "succeeded"})) }),
            )
            .route(
                "/ns/{ns}/query",
                post(|| async { Json(json!({"results": []})) }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = HttpSearchClient::new(None, &base_url);

        // Cold client queries a namespace that already has an FTS index: 0 builds.
        client
            .ranked_query(
                "already-indexed",
                &json!(["text", "BM25", "q"]),
                5,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(builds.load(AtomicOrdering::SeqCst), 0);

        // Cold client queries a namespace with rows and `has_fts_index: false`: 1 build.
        client
            .ranked_query("needs-index", &json!(["text", "BM25", "q"]), 5, None, None)
            .await
            .unwrap();
        assert_eq!(builds.load(AtomicOrdering::SeqCst), 1);

        // Second query on `needs-index` hits the clean fast path: still 1 build.
        client
            .ranked_query("needs-index", &json!(["text", "BM25", "q"]), 5, None, None)
            .await
            .unwrap();
        assert_eq!(builds.load(AtomicOrdering::SeqCst), 1);
    }

    #[tokio::test]
    async fn fts_index_build_coalesces_concurrent_queries() {
        use axum::http::StatusCode;
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        let builds = Arc::new(AtomicUsize::new(0));
        let builds_for_handler = Arc::clone(&builds);
        let app = Router::new()
            .route(
                "/ns/{ns}/upsert",
                post(|| async { Json(json!({"upserted": 1})) }),
            )
            .route(
                "/ns/{ns}/fts-index",
                post(move || {
                    let builds = Arc::clone(&builds_for_handler);
                    async move {
                        builds.fetch_add(1, AtomicOrdering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        (
                            StatusCode::ACCEPTED,
                            Json(json!({"operation_id": "op-coalesce", "status": "running"})),
                        )
                    }
                }),
            )
            .route(
                "/operations/{op_id}",
                get(|| async { Json(json!({"status": "succeeded"})) }),
            )
            .route(
                "/ns/{ns}/query",
                post(|| async { Json(json!({"results": []})) }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = HttpSearchClient::new(None, &base_url);

        client
            .upsert(
                "concurrent",
                &[UpsertDoc {
                    id: "1".to_owned(),
                    vector: Some(vec![1.0]),
                    vectors: None,
                    attributes: HashMap::from([("text".to_owned(), json!("abc"))]),
                }],
            )
            .await
            .unwrap();

        let rank = json!(["text", "BM25", "abc"]);
        let (a, b) = tokio::join!(
            client.ranked_query("concurrent", &rank, 5, None, None),
            client.ranked_query("concurrent", &rank, 5, None, None),
        );
        a.unwrap();
        b.unwrap();
        assert_eq!(builds.load(AtomicOrdering::SeqCst), 1);
    }

    #[tokio::test]
    async fn fts_index_build_surfaces_failure_and_timeout() {
        use axum::extract::Path as AxumPath;
        use axum::http::StatusCode;

        let app = Router::new()
            .route(
                "/ns/{ns}/upsert",
                post(|| async { Json(json!({"upserted": 1})) }),
            )
            .route(
                "/ns/{ns}/fts-index",
                post(|AxumPath(ns): AxumPath<String>| async move {
                    (
                        StatusCode::ACCEPTED,
                        Json(json!({"operation_id": format!("op-{ns}"), "status": "running"})),
                    )
                }),
            )
            .route(
                "/operations/{op_id}",
                get(|AxumPath(op_id): AxumPath<String>| async move {
                    if op_id == "op-fail-ns" {
                        Json(json!({"status": "failed", "error": "disk full"}))
                    } else {
                        Json(json!({"status": "running"}))
                    }
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = HttpSearchClient::new(None, &base_url)
            .with_fts_build_timeout(Duration::from_millis(60));

        for ns in ["fail-ns", "slow-ns"] {
            client
                .upsert(
                    ns,
                    &[UpsertDoc {
                        id: "1".to_owned(),
                        vector: Some(vec![1.0]),
                        vectors: None,
                        attributes: HashMap::from([("text".to_owned(), json!("abc"))]),
                    }],
                )
                .await
                .unwrap();
        }

        let fail_err = client
            .ranked_query("fail-ns", &json!(["text", "BM25", "abc"]), 5, None, None)
            .await
            .unwrap_err();
        assert!(fail_err.to_string().contains("disk full"), "{fail_err}");
        assert!(!client.fts.is_clean("fail-ns"));

        let timeout_err = client
            .ranked_query("slow-ns", &json!(["text", "BM25", "abc"]), 5, None, None)
            .await
            .unwrap_err();
        assert!(
            timeout_err.to_string().contains("timed out"),
            "{timeout_err}"
        );
        assert!(!client.fts.is_clean("slow-ns"));
    }

    #[tokio::test]
    async fn expanded_namespace_ids_pass_through_and_encode_traversal_segments() {
        use axum::extract::Path as AxumPath;
        use axum::http::StatusCode;

        let prefix = "tpufbench_Cohere.1M-v3_";
        let max_len_ns = format!("{prefix}{}", "A".repeat(128 - prefix.len()));
        assert_eq!(max_len_ns.len(), 128);
        for valid in [
            "Acme",
            "org.team.prod",
            "ns_underscore",
            "tpufbench_cohere_1m_v3.parity-Run01",
            ".hidden",
            "a..b",
            max_len_ns.as_str(),
        ] {
            assert_eq!(encoded_namespace_segment(valid), valid);
        }
        assert_eq!(encoded_namespace_segment("."), "%2E");
        assert_eq!(encoded_namespace_segment(".."), "%2E%2E");
        assert_eq!(encoded_namespace_segment("a/b"), "a%2Fb");

        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_upsert = Arc::clone(&seen);
        let seen_query = Arc::clone(&seen);
        let seen_info = Arc::clone(&seen);
        let seen_delete = Arc::clone(&seen);

        let app = Router::new()
            .route(
                "/ns/{ns}",
                get(move |AxumPath(ns): AxumPath<String>| {
                    let seen = Arc::clone(&seen_info);
                    async move {
                        seen.lock().unwrap().push(format!("GET:{ns}"));
                        Json(json!({"namespace": ns, "row_count": 1, "has_fts_index": true}))
                    }
                })
                .delete(move |AxumPath(ns): AxumPath<String>| {
                    let seen = Arc::clone(&seen_delete);
                    async move {
                        seen.lock().unwrap().push(format!("DELETE:{ns}"));
                        StatusCode::NO_CONTENT
                    }
                }),
            )
            .route(
                "/ns/{ns}/upsert",
                post(move |AxumPath(ns): AxumPath<String>| {
                    let seen = Arc::clone(&seen_upsert);
                    async move {
                        seen.lock().unwrap().push(format!("UPSERT:{ns}"));
                        Json(json!({"upserted": 1}))
                    }
                }),
            )
            .route(
                "/ns/{ns}/query",
                post(move |AxumPath(ns): AxumPath<String>| {
                    let seen = Arc::clone(&seen_query);
                    async move {
                        seen.lock().unwrap().push(format!("QUERY:{ns}"));
                        Json(json!({"results": []}))
                    }
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = HttpSearchClient::new(None, &base_url);

        for ns in [
            "org.team.prod",
            "TpufBench_Mixed.Case-01",
            max_len_ns.as_str(),
        ] {
            client
                .upsert(
                    ns,
                    &[UpsertDoc {
                        id: "1".to_owned(),
                        vector: Some(vec![1.0]),
                        vectors: None,
                        attributes: HashMap::new(),
                    }],
                )
                .await
                .unwrap();
            client.query(ns, &[1.0], 5, None, None).await.unwrap();
            let meta = client.head_namespace(ns).await.unwrap();
            assert_eq!(meta.raw["namespace"], ns);
            client.delete_namespace(ns).await.unwrap();
        }

        let recorded = seen.lock().unwrap();
        for ns in [
            "org.team.prod",
            "TpufBench_Mixed.Case-01",
            max_len_ns.as_str(),
        ] {
            assert!(recorded.contains(&format!("UPSERT:{ns}")));
            assert!(recorded.contains(&format!("QUERY:{ns}")));
            assert!(recorded.contains(&format!("GET:{ns}")));
            assert!(recorded.contains(&format!("DELETE:{ns}")));
        }
    }

    async fn spawn_capture_server(captured: Arc<Mutex<Vec<Value>>>) -> String {
        #[derive(Deserialize)]
        struct ListQuery {
            limit: Option<String>,
            order: Option<String>,
            cursor: Option<String>,
            filter: Option<String>,
        }

        async fn warmup_handler(
            State(captured): State<Arc<Mutex<Vec<Value>>>>,
            headers: HeaderMap,
        ) -> Json<Value> {
            captured.lock().unwrap().push(json!({
                "authorization": headers
                    .get(axum::http::header::AUTHORIZATION)
                    .and_then(|value| value.to_str().ok())
            }));
            Json(json!({"status": "ok"}))
        }

        async fn upsert_handler(
            State(captured): State<Arc<Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            captured.lock().unwrap().push(body);
            Json(json!({"upserted": 1}))
        }

        async fn query_handler(
            State(captured): State<Arc<Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            captured.lock().unwrap().push(body);
            Json(json!({
                "query_id": "q-test",
                "results": [{
                    "id": "set-a#bw#0",
                    "score": 1.0,
                    "vector": null,
                    "text": "boxed warning hepatotoxicity",
                    "attributes": {
                        "section": "boxed_warning",
                        "route": ["ORAL"]
                    }
                }]
            }))
        }

        async fn facet_handler(
            State(captured): State<Arc<Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            captured.lock().unwrap().push(body);
            Json(json!({
                "facets": [{
                    "field": "route",
                    "buckets": [{"value": "ORAL", "count": 2}],
                    "truncated": false
                }]
            }))
        }

        async fn delete_handler(
            State(captured): State<Arc<Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            captured.lock().unwrap().push(body);
            Json(json!({"deleted": 2}))
        }

        async fn list_handler(
            State(captured): State<Arc<Mutex<Vec<Value>>>>,
            Query(query): Query<ListQuery>,
        ) -> Json<Value> {
            let filter = query.filter.clone().unwrap_or_default();
            captured.lock().unwrap().push(json!({
                "list_limit": query.limit,
                "list_order": query.order,
                "list_cursor": query.cursor,
                "list_filter": query.filter,
            }));
            let mut rows = Vec::new();
            if filter.is_empty()
                || filter.contains("section = 'boxed_warning'")
                || filter.contains("set-a#bw#0")
            {
                rows.push(json!({
                    "id": "set-a#bw#0",
                    "vector": [0.0],
                    "text": "boxed warning hepatotoxicity",
                    "ingested_at_micros": 1,
                    "attributes": {
                        "section": "boxed_warning",
                        "route": ["ORAL"]
                    }
                }));
            }
            if filter.contains("set-b''special#warnings#1") {
                rows.push(json!({
                    "id": "set-b'special#warnings#1",
                    "vector": [1.0],
                    "text": "warnings dosage",
                    "ingested_at_micros": 2,
                    "attributes": {
                        "section": "warnings",
                        "route": ["INTRAVENOUS"]
                    }
                }));
            }
            Json(json!({
                "rows": rows,
                "next_cursor": null
            }))
        }

        async fn namespace_handler(
            axum::extract::Path(namespace): axum::extract::Path<String>,
        ) -> Json<Value> {
            let id_type = if namespace == "numbers" {
                "u64"
            } else {
                "string"
            };
            Json(json!({
                "namespace": namespace,
                "id_type": id_type,
                "row_count": 7
            }))
        }

        let app = Router::new()
            .route("/ns/{namespace}", get(namespace_handler))
            .route("/ns/{namespace}/warmup", post(warmup_handler))
            .route("/ns/{namespace}/upsert", post(upsert_handler))
            .route("/ns/{namespace}/query", post(query_handler))
            .route("/ns/{namespace}/facet", post(facet_handler))
            .route("/ns/{namespace}/delete", post(delete_handler))
            .route("/ns/{namespace}/list", get(list_handler))
            .with_state(captured);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }
}
