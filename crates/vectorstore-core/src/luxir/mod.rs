//! Luxir store adapter for single-tenant gateways: Community Edition and
//! dedicated Pro installs.
//!
//! Luxir (<https://github.com/luxir-search/luxir>) is a self-hosted search
//! engine with HTTP/JSON and gRPC APIs. This adapter speaks its HTTP JSON
//! API and serves the Turbopuffer wire contract the gateway accepts: one
//! namespace is one Luxir collection with the same name. Every operation
//! either maps onto a native Luxir request or fails with a feature-named
//! `UnsupportedByStore` 422; nothing is silently dropped.
//!
//! Luxir has no TLS or authentication: run it inside the install's private
//! network, reachable only from the gateway.
mod admin;
mod conditions;
mod filter;
pub mod names;
mod schema;
mod wire;

use crate::capabilities::{BlobStorage, Capabilities, Coverage, SchemaLimits, WireFeature};
use crate::models::*;
use crate::turbopuffer::*;
use async_trait::async_trait;
use futures::stream::{self, StreamExt, TryStreamExt};
use schema::{FieldKind, Scalar, Schema};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const STORE_KIND: &str = "luxir";
/// Collection that holds Layer's per-namespace metadata (embedding profiles).
/// No namespace maps to a name containing `__` (see [`names`]).
pub const META_COLLECTION: &str = "hevlayer__meta";
/// Most rows one ranked query or scan page returns.
const MAX_TOP_K: u64 = 10_000;
/// Bounded batch size when cloning a namespace's documents.
const CLONE_PAGE_SIZE: u64 = 1_000;
/// Keep independent reads in flight without issuing every leg of a large batch at once.
/// 8 matches the 8-leg 1M batch; matched local runs: p90 687 ms at 4, 666 ms at 8, 664 ms at 16.
const MULTI_QUERY_CONCURRENCY: usize = 8;
/// How long a namespace's logical size stays fresh for query billing.
const SIZE_TTL: Duration = Duration::from_secs(30);
/// Luxir 0.1.0 applies positive filters inside the kNN candidate search but
/// a negated clause (`prohibited`) only to the k candidates afterwards, so
/// `k` filtered neighbours can come back as fewer (or none). A kNN whose
/// filter negates searches every live document instead, up to this size.
const NEGATED_KNN_EXACT_LIMIT: u64 = 250_000;
/// Most filtered documents a gateway-side grouped aggregate reads. Luxir
/// cannot facet a double field, so a float `group_by` key reads the matching
/// rows' group and aggregate fields instead; larger inputs return 422.
const GROUP_SCAN_LIMIT: u64 = 250_000;
/// Growth factor of `k` per pass when a large negated kNN is deepened.
const NEGATED_KNN_GROWTH: u64 = 4;

type Result<T> = std::result::Result<T, TurbopufferError>;


pub struct LuxirClient {
    http: reqwest::Client,
    endpoint: reqwest::Url,
    schemas: Mutex<HashMap<String, Arc<Schema>>>,
    sizes: Mutex<HashMap<String, (Instant, u64, u64)>>,
}

fn transport_error(error: reqwest::Error) -> TurbopufferError {
    TurbopufferError::Other(format!("luxir transport failure: {}", error.without_url()))
}
pub(crate) fn unsupported(feature: &str) -> TurbopufferError {
    TurbopufferError::from_status(
        reqwest::StatusCode::UNPROCESSABLE_ENTITY,
        &json!({
            "status": "error",
            "error": "UnsupportedByStore",
            "store": STORE_KIND,
            "feature": feature,
            "message": format!("UnsupportedByStore: {STORE_KIND}: {feature}"),
        })
        .to_string(),
    )
}
/// Attach the public operation where the response crosses the wire boundary.
fn with_rejection_route(
    mut response: TurbopufferPassthroughResponse,
    route: &str,
) -> TurbopufferPassthroughResponse {
    if response.status != 422 {
        return response;
    }
    let Ok(mut body) = serde_json::from_slice::<Value>(&response.body) else {
        return response;
    };
    if body["error"] == "UnsupportedByStore" && body["store"] == STORE_KIND {
        body["route"] = json!(route);
        response.body = body.to_string().into_bytes();
    }
    response
}

fn wire_route(method: &str, path: &str) -> &'static str {
    let mut segments = path.trim_start_matches('/').splitn(4, '/');
    match (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
        method,
    ) {
        (Some("v1" | "v2"), Some("namespaces"), None, None, "GET") => "listTurbopufferNamespaces",
        (Some("v1" | "v2"), Some("namespaces"), Some(_), None, "POST") => "writeNamespace",
        (Some("v1" | "v2"), Some("namespaces"), Some(_), None, "DELETE") => "deleteNamespace",
        (_, Some("namespaces"), Some(_), Some("query"), "POST") => "queryNamespace",
        (_, Some("namespaces"), Some(_), Some("schema"), "GET") => "getTurbopufferNamespaceSchema",
        (_, Some("namespaces"), Some(_), Some("schema"), "POST") => {
            "updateTurbopufferNamespaceSchema"
        }
        (_, Some("namespaces"), Some(_), Some("metadata"), "GET") => "getNamespaceMetadata",
        (_, Some("namespaces"), Some(_), Some("metadata"), "PATCH") => {
            "updateTurbopufferNamespaceMetadata"
        }
        (_, Some("namespaces"), Some(_), Some("hint_cache_warm"), "GET") => "hintCacheWarm",
        (_, Some("namespaces"), Some(_), Some("explain_query"), "POST") => {
            "explainTurbopufferQuery"
        }
        (_, Some("namespaces"), Some(_), Some("_debug/recall"), "POST") => {
            "evaluateTurbopufferRecall"
        }
        _ => "passthrough",
    }
}

pub(crate) fn invalid(message: &str) -> TurbopufferError {
    TurbopufferError::from_status(
        reqwest::StatusCode::BAD_REQUEST,
        &json!({"status":"error","error":message}).to_string(),
    )
}
fn not_found(namespace: &str) -> TurbopufferError {
    TurbopufferError::from_status(
        reqwest::StatusCode::NOT_FOUND,
        &json!({"status":"error","error":format!("namespace '{namespace}' was not found")})
            .to_string(),
    )
}
fn is_not_found(error: &TurbopufferError) -> bool {
    matches!(error, TurbopufferError::Response(r) if r.status == 404) || error.is_not_found()
}

/// Reject keys outside `allowed`, naming the feature that owns each key.
fn keys(value: &Value, allowed: &[&str]) -> Result<()> {
    for key in value
        .as_object()
        .ok_or_else(|| invalid("expected a JSON object"))?
        .keys()
    {
        if !allowed.contains(&key.as_str()) {
            let feature = WireFeature::for_wire_key(key)
                .map(|f| f.id())
                .unwrap_or(key.as_str());
            return Err(unsupported(feature));
        }
    }
    Ok(())
}

fn optional_bool(body: &Value, key: &str) -> Result<()> {
    match body.get(key) {
        None | Some(Value::Null | Value::Bool(_)) => Ok(()),
        Some(_) => Err(invalid(&format!("{key} must be a boolean"))),
    }
}

fn parse_clone_source(op: &str, value: &Value) -> Result<String> {
    match value {
        Value::String(source) if !source.trim().is_empty() => Ok(source.clone()),
        Value::Object(object) => {
            for (k, v) in object {
                match k.as_str() {
                    "source_namespace" => {}
                    "source_api_key" | "source_region" if !v.is_null() => {
                        return Err(unsupported(op));
                    }
                    "source_api_key" | "source_region" => {}
                    _ => return Err(invalid(&format!("unknown {op} field '{k}'"))),
                }
            }
            object
                .get("source_namespace")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_owned)
                .ok_or_else(|| {
                    invalid(&format!(
                        "`{op}` must be a namespace name or an object with `source_namespace`"
                    ))
                })
        }
        _ => Err(invalid(&format!(
            "`{op}` must be a namespace name or an object with `source_namespace`"
        ))),
    }
}

fn coverage(feature: WireFeature) -> Coverage {
    use WireFeature::*;
    match feature {
        Dense | Fts | DeleteIds | UpsertRows | UpsertColumns | Fetch | MultipleFields
        | MultiVector | Projection | ScalarFilters | NotFilters | ArrayFilters | NearestToId
        | Collapse | Consistency | VectorEncoding => Coverage::supported(),
        NamespaceCrud => Coverage::approximate(
            "Any turbopuffer name; one whose escaped Luxir collection name exceeds 255 bytes returns 422 namespace.name. Metadata PATCH stores the pinning configuration only: Luxir serves from local storage, so pinning provisions no replicas",
        ),
        DistanceMetric => Coverage::approximate(
            "cosine_distance, euclidean_squared and dot_product; a vector attribute's metric is fixed at creation",
        ),
        OrderedScan => Coverage::approximate("Ordered by id ascending only"),
        Facet => Coverage::approximate(
            "Scalar attributes, standalone or on ranked queries; on multi-query bodies (independent legs, RRF and weighted RRF) facets count every document any leg returned",
        ),
        MultiQuery => Coverage::approximate(
            "Independent legs or RRF over BM25 and dense legs; weighted RRF is fused in the gateway",
        ),
        RegexFilters => Coverage::approximate(
            "Regex and IRegex on string and []string attributes (any element matches); Luxir's anchored regex syntax",
        ),
        AdvancedFilters => Coverage::approximate(
            "Scalar string Glob, NotGlob, IGlob and NotIGlob with *, ?, [...] classes and {a,b} alternation, and ContainsAllTokens on full-text attributes",
        ),
        Aggregate => Coverage::approximate(
            "Count, Sum, Avg, Min, Max, and Distinct (cardinality), optionally grouped by string, integer, bool or datetime attributes natively, or ForEachUnique over arrays of those (groups in key order, null keys supported). A float group key is grouped in the gateway from up to 250,000 matching rows; more returns 422 aggregate_by.group_scan_limit",
        ),
        PatchRows | PatchColumns => Coverage::approximate(
            "Read-modify-write in the gateway: not atomic with concurrent writes to the same row",
        ),
        ConditionalWrites => Coverage::approximate(
            "Read-then-write in the gateway: rows are read, conditions evaluated, then written in one all-or-none request; not atomic with writes that bypass the gateway",
        ),
        LatestRelation => Coverage::approximate(
            "Complete bounded source scan in id order; observed consistency only, no snapshot or joins",
        ),
        Export => Coverage::approximate(
            "Complete bounded projected source (scans/rows) and scan jobs over ordered id pages; JSON only",
        ),
        DeleteByFilter => Coverage::approximate(
            "Matching ids are resolved, then deleted in one all-or-none request; not atomic with concurrent writes",
        ),
        Embed => Coverage::approximate(
            "Gateway-resolved embedding (RFC 0118); profiles persist in the Luxir install",
        ),
        Fuzzy => Coverage::approximate(
            "Token-level byte-wise Levenshtein (max edit distance 0-2); multi-word queries AND per-token clauses; constant_score 1.0 for rank_by; Luxir's 50/64 expansion cap applies",
        ),
        Hybrid => Coverage::approximate(
            "HybridText with BM25 + dense + fuzzy legs, gateway RRF",
        ),
        Auto => Coverage::approximate(
            "Gateway routing over BM25, dense and fuzzy legs",
        ),
        Search => Coverage::approximate(
            "BM25 + dense + fuzzy subset: one BM25 leg per full-text attribute, fuzzy legs on attributes with schema.fuzzy",
        ),
        LegBreakdown | Threads => Coverage::approximate(
            "Gateway-fused HybridText/Auto legs over BM25, dense and fuzzy",
        ),
        Warm => Coverage::approximate("Accepted as a no-op: Luxir serves from local storage"),
        Copy | Branch => Coverage::approximate(
            "Copies schema and documents within the same Luxir install; external source_api_key/source_region is unsupported",
        ),
        AdvancedText => Coverage::approximate(
            "Sum, Max, Product score combinations over ANN, BM25, Fuzzy and Glob legs; Product(weight, leg) weighted legs; BM25 last_as_prefix",
        ),
        _ => Coverage::unsupported(),
    }
}

pub const CAPABILITIES: Capabilities = Capabilities {
    kind: STORE_KIND,
    coverage,
    limits: SchemaLimits {
        embed: Coverage::approximate(
            "Gateway-resolved embedding (RFC 0118); profiles persist in the Luxir install",
        ),
        max_gateway_embed_attributes: None,
        max_full_text_search_fields: None,
        max_vector_fields: None,
    },
    blobs: BlobStorage::NONE,
};

/// `vector_encoding: "base64"` for a ranked or multi-query response: the
/// top-level `rows` and every `results[].rows`.
fn encode_result_vectors(out: &mut Value, schema: &Schema) {
    if let Some(rows) = out.get_mut("rows").and_then(Value::as_array_mut) {
        wire::encode_row_vectors(rows, schema);
    }
    for result in out
        .get_mut("results")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if let Some(rows) = result.get_mut("rows").and_then(Value::as_array_mut) {
            wire::encode_row_vectors(rows, schema);
        }
    }
}

/// Group keys order nulls first, numbers numerically, strings bytewise.
fn compare_keys(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
        (Value::Null, _) => std::cmp::Ordering::Less,
        (_, Value::Null) => std::cmp::Ordering::Greater,
        (Value::Number(x), Value::Number(y)) => x
            .as_f64()
            .partial_cmp(&y.as_f64())
            .unwrap_or(std::cmp::Ordering::Equal),
        (Value::String(x), Value::String(y)) => x.cmp(y),
        _ => a.to_string().cmp(&b.to_string()),
    }
}

/// The key carrying a query's result limit: `limit` is the documented alias
/// of `top_k`. Both at once must agree. An object `limit` (per-attribute
/// limit) is not an alias; `limit()` reports it.
pub(super) fn limit_key(body: &Value) -> Result<&'static str> {
    let present = |key| body.get(key).is_some_and(|v| !v.is_null());
    match (present("limit"), present("top_k")) {
        (true, true) if !body["limit"].is_object() && body["limit"] != body["top_k"] => {
            Err(invalid("limit and top_k conflict; send one"))
        }
        (true, _) => Ok("limit"),
        _ => Ok("top_k"),
    }
}

fn limit(body: &Value, key: &str, default: u64) -> Result<u64> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(value) if key == "limit" && value.get("per").is_some_and(Value::is_object) => {
            Err(unsupported("limit.per"))
        }
        Some(value) => value
            .as_u64()
            .filter(|n| *n > 0 && *n <= MAX_TOP_K)
            .ok_or_else(|| invalid(&format!("{key} must be an integer in 1..={MAX_TOP_K}"))),
    }
}

fn merge_patch(row: &mut Value, patch: &Value, schema: &Schema) -> Result<()> {
    for (key, value) in patch.as_object().into_iter().flatten() {
        if schema.metric(key).is_some() {
            return Err(invalid("vectors cannot be patched"));
        }
        if key != "id" {
            row[key] = value.clone();
        }
    }
    Ok(())
}

fn stats_logical_bytes(collection: &Value) -> u64 {
    let totals = &collection["totals"];
    // Current Luxir reports the published snapshot size without walking the
    // index directory. Older responses expose the size as bytes.
    totals["committed_bytes"]
        .as_u64()
        .or_else(|| totals["bytes"].as_u64())
        .unwrap_or(0)
}

fn metadata_from_stats(schema: &Schema, collection: &Value, builds_in_flight: u64) -> Value {
    // Luxir omits zero counters. Compute segment lag per shard so a merge
    // reducing one shard's segment count cannot hide work on another.
    let mut active_inverters = 0;
    let mut uncommitted_segments = 0;
    let mut pending_merges = 0;
    let mut retained_delete_bytes = 0;
    for shard in collection["shards"].as_array().into_iter().flatten() {
        let index = &shard["index"];
        let totals = &index["totals"];
        let count = |v: &Value| v.as_u64().unwrap_or_default();
        active_inverters += count(&index["inverters_busy"]) + count(&index["inverters_flushing"]);
        uncommitted_segments +=
            count(&totals["segments"]).saturating_sub(count(&totals["committed_segments"]));
        pending_merges += count(&index["active_merges"]);
        retained_delete_bytes += count(&index["retained_delete_bytes"]);
    }
    let lexical = active_inverters > 0
        || uncommitted_segments > 0
        || pending_merges > 0
        || retained_delete_bytes > 0;
    let vector = builds_in_flight > 0;
    let status = |busy| if busy { "updating" } else { "up-to-date" };
    // Retained delete packets are memory usage, not a WAL backlog.
    let unindexed_bytes = (!(lexical || vector)).then_some(0);

    let rows = collection["totals"]["live_docs"].as_u64().unwrap_or(0);
    let mut wire_schema = schema.to_wire();
    for (name, _, metric) in schema.vector_fields() {
        let metric = match metric {
            "cosine" => "cosine_distance",
            "ip" => "dot_product",
            "l2" => "euclidean_squared",
            _ => continue,
        };
        wire_schema[name]["ann"] = json!({"distance_metric": metric});
    }
    json!({
        "schema": wire_schema,
        "approx_num_rows": rows,
        "approx_row_count": rows,
        "approx_logical_bytes": stats_logical_bytes(collection),
        "index": {"status": status(lexical || vector), "unindexed_bytes": unindexed_bytes},
        "unindexed_bytes": unindexed_bytes,
        "layer": {"indexing": {
            "lexical": {
                "status": status(lexical),
                "active_inverters": active_inverters,
                "uncommitted_segments": uncommitted_segments,
                "pending_merges": pending_merges,
                "retained_delete_bytes": retained_delete_bytes,
            },
            "vector": {
                "status": status(vector),
                "builds_in_flight": builds_in_flight,
                "unindexed_docs": null,
            },
        }},
    })
}

/// Luxir's error envelope, re-shaped as Turbopuffer's.
fn upstream_error(status: u16, body: &[u8]) -> TurbopufferError {
    let parsed: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let message = parsed
        .pointer("/error/message")
        .and_then(Value::as_str)
        .map(
            |m| match parsed.pointer("/error/code").and_then(Value::as_str) {
                Some(code) => format!("luxir {code}: {m}"),
                None => format!("luxir: {m}"),
            },
        )
        .unwrap_or_else(|| format!("luxir: {}", String::from_utf8_lossy(body)));
    TurbopufferError::from_status(
        reqwest::StatusCode::from_u16(status).unwrap_or(reqwest::StatusCode::BAD_GATEWAY),
        &json!({"status":"error","error":message}).to_string(),
    )
}

impl LuxirClient {
    pub fn new(endpoint: &str) -> Result<Self> {
        let endpoint = reqwest::Url::parse(endpoint).map_err(|_| invalid("invalid Luxir URL"))?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || endpoint.path() != "/"
        {
            return Err(invalid(
                "Luxir endpoint must be an HTTP origin without credentials",
            ));
        }
        Ok(Self {
            endpoint,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(120))
                .build()
                .map_err(transport_error)?,
            schemas: Mutex::new(HashMap::new()),
            sizes: Mutex::new(HashMap::new()),
        })
    }

    /// Build a native request on this client's validated origin.
    pub fn native_request(
        &self,
        method: reqwest::Method,
        path: &str,
        query: Option<&str>,
    ) -> reqwest::RequestBuilder {
        let mut url = self.endpoint.clone();
        url.set_path(path);
        url.set_query(query);
        self.http.request(method, url)
    }

    fn url(&self, namespace: Option<&str>, operation: &str) -> Result<reqwest::Url> {
        let mut url = self.endpoint.clone();
        let mut segments = url
            .path_segments_mut()
            .map_err(|_| invalid("invalid origin"))?;
        segments.clear().push("collections");
        if let Some(ns) = namespace {
            // Layer's own collections are addressed by their literal names.
            if ns == META_COLLECTION || ns == admin::PINNING_COLLECTION {
                segments.push(ns);
            } else {
                segments.push(&names::collection(ns)?);
            }
        }
        if !operation.is_empty() {
            segments.push(operation);
        }
        drop(segments);
        Ok(url)
    }

    /// One Luxir HTTP call. Bounded responses are JSON or NDJSON; any
    /// error envelope, non-`ok` status or truncated stream fails the call.
    async fn request(
        &self,
        method: reqwest::Method,
        url: reqwest::Url,
        body: Option<&Value>,
    ) -> Result<Value> {
        let mut request = self.http.request(method, url);
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await.map_err(transport_error)?;
        let status = response.status();
        let bytes = response.bytes().await.map_err(transport_error)?;
        if !status.is_success() {
            return Err(upstream_error(status.as_u16(), &bytes));
        }
        let values = match serde_json::from_slice::<Value>(&bytes) {
            Ok(value) => vec![value],
            Err(_) => String::from_utf8_lossy(&bytes)
                .lines()
                .filter(|s| !s.trim().is_empty())
                .map(serde_json::from_str)
                .collect::<std::result::Result<Vec<Value>, _>>()
                .map_err(|e| TurbopufferError::Other(format!("luxir invalid NDJSON: {e}")))?,
        };
        for batch in &values {
            if batch.get("error").is_some()
                || batch.get("status").is_some_and(|s| s != "ok")
                || batch
                    .get("total_errors")
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
                    > 0
            {
                if batch.pointer("/error/kind").and_then(Value::as_str) == Some("not_found") {
                    return Err(upstream_error(404, batch.to_string().as_bytes()));
                }
                return Err(TurbopufferError::from_status(
                    reqwest::StatusCode::BAD_REQUEST,
                    &json!({"status":"error","error":format!("luxir operation failed: {batch}")})
                        .to_string(),
                ));
            }
        }
        if values.last().is_some_and(|batch| batch["more"] == true) {
            return Err(TurbopufferError::Other(
                "luxir truncated response stream".into(),
            ));
        }
        let mut values = values.into_iter();
        let first = values
            .next()
            .ok_or_else(|| TurbopufferError::Other("luxir empty response".into()))?;
        // Multi-batch NDJSON search responses concatenate their docs.
        let mut merged = first;
        for batch in values {
            if let (Some(docs), Some(more)) = (
                merged.get_mut("docs").and_then(Value::as_array_mut),
                batch.get("docs").and_then(Value::as_array),
            ) {
                docs.extend(more.iter().cloned());
            }
        }
        Ok(merged)
    }

    fn forget(&self, namespace: &str) {
        self.schemas.lock().unwrap().remove(namespace);
        self.sizes.lock().unwrap().remove(namespace);
    }

    /// Luxir says the collection does not exist. It may have existed a moment
    /// ago (an engine that lost its volume), so its cached schema goes too: a
    /// write that trusted it would skip creating the collection, and an archive
    /// restore could never rebuild the namespace.
    fn gone(&self, namespace: &str) -> TurbopufferError {
        self.forget(namespace);
        not_found(namespace)
    }

    /// The collection's persisted schema; `None` when it does not exist.
    async fn schema(&self, namespace: &str) -> Result<Option<Arc<Schema>>> {
        if let Some(schema) = self.schemas.lock().unwrap().get(namespace) {
            return Ok(Some(schema.clone()));
        }
        match self
            .request(
                reqwest::Method::GET,
                self.url(Some(namespace), "_schema")?,
                None,
            )
            .await
        {
            Ok(body) => {
                let schema = Arc::new(Schema::from_native(&body)?);
                self.schemas
                    .lock()
                    .unwrap()
                    .insert(namespace.to_owned(), schema.clone());
                Ok(Some(schema))
            }
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }
    async fn existing_schema(&self, namespace: &str) -> Result<Arc<Schema>> {
        self.schema(namespace)
            .await?
            .ok_or_else(|| not_found(namespace))
    }

    /// Create the collection or add fields. An existing attribute keeps its
    /// type: a conflicting declaration is a 400, never a silent replacement.
    async fn ensure_schema(
        &self,
        namespace: &str,
        requested: &BTreeMap<String, FieldKind>,
        id_uuid: bool,
    ) -> Result<Arc<Schema>> {
        for attempt in 0..2 {
            let existing = self.schema(namespace).await?;
            let mut added = Map::new();
            for (name, kind) in requested {
                match existing.as_ref().and_then(|s| s.fields.get(name)) {
                    Some(current) if schema::compatible(current, kind) => {}
                    Some(_) => {
                        return Err(invalid(&format!(
                            "attribute '{name}' already exists with a different type"
                        )))
                    }
                    None => {
                        let native = names::field(name)?;
                        if schema::wants_array_eq(kind) {
                            added
                                .insert(schema::array_eq_field(&native), schema::array_eq_native());
                        }
                        added.insert(native, schema::native_field(kind));
                    }
                }
            }
            if id_uuid && existing.is_none() {
                added.insert(
                    schema::ID_UUID_FIELD.to_owned(),
                    json!({"type": "int", "index": "none"}),
                );
            }
            let result = match &existing {
                Some(schema) if added.is_empty() => return Ok(schema.clone()),
                Some(_) => {
                    self.request(
                        reqwest::Method::POST,
                        self.url(Some(namespace), "_schema")?,
                        Some(&schema::native_schema(added)),
                    )
                    .await
                }
                None => {
                    self.request(
                        reqwest::Method::POST,
                        self.url(None, "_create")?,
                        Some(&json!({"name": names::collection(namespace)?, "schema": schema::native_schema(added)})),
                    )
                    .await
                }
            };
            self.forget(namespace);
            match result {
                Ok(_) => return self.existing_schema(namespace).await,
                // A concurrent writer created it first: re-read and merge.
                Err(TurbopufferError::Response(r)) if r.status == 409 && attempt == 0 => continue,
                Err(error) => return Err(error),
            }
        }
        Err(TurbopufferError::Other(
            "luxir schema changed concurrently".into(),
        ))
    }

    async fn stats(&self, namespace: &str) -> Result<Value> {
        let body = self
            .request(
                reqwest::Method::GET,
                self.url(Some(namespace), "_stats")?,
                None,
            )
            .await
            .map_err(|e| {
                if is_not_found(&e) {
                    self.gone(namespace)
                } else {
                    e
                }
            })?;
        let native = names::collection(namespace)?;
        let collection = body["collections"]
            .as_array()
            .and_then(|c| c.iter().find(|c| c["name"] == native.as_str()))
            .cloned()
            .ok_or_else(|| self.gone(namespace))?;
        let bytes = stats_logical_bytes(&collection);
        let live = collection["totals"]["live_docs"].as_u64().unwrap_or(0);
        self.sizes
            .lock()
            .unwrap()
            .insert(namespace.to_owned(), (Instant::now(), bytes, live));
        Ok(collection)
    }

    /// Logical bytes for query billing, refreshed at most every [`SIZE_TTL`].
    async fn logical_bytes(&self, namespace: &str) -> u64 {
        if let Some((at, bytes, _)) = self.sizes.lock().unwrap().get(namespace) {
            if at.elapsed() < SIZE_TTL {
                return *bytes;
            }
        }
        match self.stats(namespace).await {
            Ok(collection) => stats_logical_bytes(&collection),
            Err(_) => 0,
        }
    }

    /// Live documents, read fresh: the negated-kNN widening must cover rows
    /// written a moment ago.
    async fn live_docs(&self, namespace: &str) -> Result<u64> {
        let collection = self.stats(namespace).await?;
        Ok(collection["totals"]["live_docs"].as_u64().unwrap_or(0))
    }

    async fn search(&self, namespace: &str, mut body: Value) -> Result<Value> {
        if wire::has_negated_knn(&body) {
            let live = self.live_docs(namespace).await?;
            if live > NEGATED_KNN_EXACT_LIMIT {
                return self.deepen_negated_knn(namespace, body, live).await;
            }
            wire::widen_negated_knn(&mut body, live);
        } else if body.pointer("/query/knn").is_some() {
            // Let Luxir schedule vector scans across its worker arena. This
            // changes execution only; the candidate and scoring rules stay
            // the same.
            body["max_parallel"] = json!(-1);
        }
        admin::record_search(&body);
        self.request(
            reqwest::Method::POST,
            self.url(Some(namespace), "_search")?,
            Some(&body),
        )
        .await
        .map_err(|e| {
            if is_not_found(&e) {
                not_found(namespace)
            } else {
                e
            }
        })
    }

    /// A negated kNN above [`NEGATED_KNN_EXACT_LIMIT`] live documents: Luxir
    /// applies the negation to the `k` candidates, so grow `k` geometrically
    /// until the filtered page is full or `k` covers every live document.
    /// Each pass keeps the request's own exactness, so a full page is the
    /// same top-`limit` a pre-filtered search would return.
    async fn deepen_negated_knn(&self, namespace: &str, body: Value, live: u64) -> Result<Value> {
        let Some(limit) = wire::negated_knn_page(&body) else {
            // Nested (fused or multi-leg) negated kNN: no page to measure.
            return Err(unsupported("not_filters"));
        };
        let mut k = body["query"]["knn"]["k"]
            .as_u64()
            .unwrap_or(limit)
            .max(limit)
            .saturating_mul(NEGATED_KNN_GROWTH)
            .min(live)
            .max(1);
        loop {
            let mut attempt = body.clone();
            attempt["query"]["knn"]["k"] = json!(k);
            let response = self
                .request(
                    reqwest::Method::POST,
                    self.url(Some(namespace), "_search")?,
                    Some(&attempt),
                )
                .await
                .map_err(|e| {
                    if is_not_found(&e) {
                        not_found(namespace)
                    } else {
                        e
                    }
                })?;
            let found = response["docs"].as_array().map_or(0, Vec::len) as u64;
            if found >= limit || k >= live {
                return Ok(response);
            }
            k = k.saturating_mul(NEGATED_KNN_GROWTH).min(live);
        }
    }

    /// Raw documents by id, every stored attribute and vector included.
    async fn fetch_raw(&self, namespace: &str, ids: &[String]) -> Result<Vec<Value>> {
        let Some(schema) = self.schema(namespace).await? else {
            return Ok(Vec::new());
        };
        let mut out = Vec::with_capacity(ids.len());
        let ids: Vec<String> = if schema.id_uuid {
            ids.iter()
                .map(|id| wire::canonical_uuid(id).unwrap_or_else(|| id.clone()))
                .collect()
        } else {
            ids.to_vec()
        };
        for chunk in ids.chunks(MAX_TOP_K as usize) {
            let body = json!({
                "query": {"any_of": {"field": "id", "values": chunk}},
                "fields": wire::all_fields(&schema),
                "limit": chunk.len(),
                "document_format": "rows",
            });
            let response = self.search(namespace, body).await?;
            for doc in response["docs"].as_array().into_iter().flatten() {
                out.push(wire::decode_doc(doc.clone(), &schema));
            }
        }
        Ok(out)
    }

    /// Layer's query-by-vector spellings (`vector`, `nearest_to_id`) as the
    /// equivalent dense `rank_by` on the `vector` attribute.
    async fn resolve_vector_keys(&self, namespace: &str, body: &Value) -> Result<Option<Value>> {
        let (Some(object), true) = (
            body.as_object(),
            body.get("vector").is_some() || body.get("nearest_to_id").is_some(),
        ) else {
            return Ok(None);
        };
        if object.contains_key("rank_by")
            || (object.contains_key("vector") && object.contains_key("nearest_to_id"))
        {
            return Err(invalid(
                "rank_by, vector and nearest_to_id are mutually exclusive",
            ));
        }
        let vector = if let Some(vector) = object.get("vector") {
            vector.clone()
        } else {
            let ids = match &object["nearest_to_id"] {
                id @ (Value::String(_) | Value::Number(_)) => vec![wire::row_id(id)?],
                Value::Array(ids) => ids.iter().map(wire::row_id).collect::<Result<Vec<_>>>()?,
                _ => return Err(invalid("nearest_to_id must be an id or an array of ids")),
            };
            if ids.is_empty() {
                return Err(invalid("nearest_to_id must not be empty"));
            }
            let docs = self.fetch_raw(namespace, &ids).await?;
            let mut sum: Vec<f64> = Vec::new();
            for id in &ids {
                let vector: Vec<f64> = docs
                    .iter()
                    .find(|doc| doc["id"] == id.as_str())
                    .and_then(|doc| serde_json::from_value(doc["vector"].clone()).ok())
                    .ok_or_else(|| {
                        TurbopufferError::from_status(
                            reqwest::StatusCode::NOT_FOUND,
                            &json!({"status":"error","error":format!("no stored vector found for nearest_to_id {id:?}")}).to_string(),
                        )
                    })?;
                if sum.is_empty() {
                    sum = vec![0.0; vector.len()];
                }
                if sum.len() != vector.len() {
                    return Err(invalid("nearest_to_id vectors differ in dimensions"));
                }
                for (total, x) in sum.iter_mut().zip(vector) {
                    *total += x;
                }
            }
            json!(sum.iter().map(|x| x / ids.len() as f64).collect::<Vec<_>>())
        };
        let mut rewritten = object.clone();
        rewritten.remove("vector");
        rewritten.remove("nearest_to_id");
        rewritten.insert("rank_by".into(), json!(["vector", "ANN", vector]));
        Ok(Some(Value::Object(rewritten)))
    }

    async fn query_body(&self, namespace: &str, body: &Value) -> Result<Value> {
        let resolved = self.resolve_vector_keys(namespace, body).await?;
        let body = resolved.as_ref().unwrap_or(body);
        let schema = self.existing_schema(namespace).await?;
        let response = if body.get("queries").is_some() {
            self.multi_query(namespace, &schema, body).await?
        } else if body.get("aggregate_by").is_some() {
            self.aggregate(namespace, &schema, body).await?
        } else {
            self.query_ranked_rows(namespace, &schema, body).await?
        };
        Ok(self.with_query_billing(namespace, response).await)
    }

    async fn query_ranked_rows(
        &self,
        namespace: &str,
        schema: &Schema,
        body: &Value,
    ) -> Result<Value> {
        let base64 = wire::vector_encoding(body)?;
        let mut out = self.ranked_rows(namespace, schema, body).await?;
        if base64 {
            encode_result_vectors(&mut out, schema);
        }
        Ok(out)
    }

    async fn ranked_rows(&self, namespace: &str, schema: &Schema, body: &Value) -> Result<Value> {
        if let Some(combo) = wire::ScoreCombination::parse(body, schema)? {
            return self
                .score_combination_query(namespace, schema, body, combo)
                .await;
        }
        if let Some(limit) = wire::PerGroupLimit::parse(body, schema)? {
            let mut expanded = body.clone();
            expanded["limit"] = json!(MAX_TOP_K);
            let mut request = wire::top_docs(&expanded, schema)?;
            if !request.extra_query_vectors.is_empty() {
                return Err(unsupported("multivector"));
            }
            // PerGroupLimit fetches MAX_TOP_K; revert to 2-clause sort for
            // deterministic ordering without a refinement round-trip.
            if let Some(ref fs) = request.field_sort {
                wire::revert_to_two_clause_sort(&mut request.body, fs);
            }
            // Unscored paths already include an id order in their native sort.
            if request.body.get("sort").is_none() {
                request.body["sort"] = json!(["score desc", "id asc"]);
            }
            let fields = request.body["fields"].as_array_mut().unwrap();
            let mut added = Vec::new();
            for attribute in &limit.attributes {
                let field = json!(names::field(attribute)?);
                if !fields.contains(&json!("*")) && !fields.contains(&field) {
                    fields.push(field);
                    added.push(attribute);
                }
            }
            let response = self.search(namespace, request.body).await?;
            let candidates = wire::rows(&response, schema, request.score)?;
            let full_page = candidates.len() as u64 == MAX_TOP_K;
            let rows = limit.select(candidates, &added);
            if rows.len() < limit.total && full_page {
                return Err(unsupported("limit.per.candidate_window"));
            }
            return Ok(json!({"rows": rows}));
        }
        let request = wire::top_docs(body, schema)?;
        let has_facets = request.body.get("ops").is_some();
        let limit = request.body["limit"].as_u64().unwrap_or(10) as usize;

        if !request.extra_query_vectors.is_empty() {
            return self
                .multivector_query(namespace, schema, request, limit)
                .await;
        }

        let field_sort = request.field_sort;
        let refinement_fields = field_sort.as_ref().map(|_| request.body["fields"].clone());
        let score = request.score;
        let response = self.search(namespace, request.body).await?;
        let mut rows = wire::rows(&response, schema, score)?;

        if let Some(ref fs) = field_sort {
            if let Some(boundary) = wire::sort_interior_ties(&mut rows, fs, limit) {
                let refinement = wire::boundary_refinement_query(
                    fs,
                    &boundary,
                    schema,
                    refinement_fields.as_ref().unwrap(),
                );
                let ref_response = self.search(namespace, refinement).await?;
                let ref_rows = wire::rows(&ref_response, schema, score)?;
                rows = wire::merge_boundary_refinement(rows, ref_rows, fs, &boundary, limit);
            }
            wire::strip_added_sort_field(&mut rows, fs);
        }

        let mut out = json!({"rows": rows});
        if has_facets {
            if let Some(ops) = response.get("ops") {
                out["facets"] = ops.clone();
            }
        }
        Ok(out)
    }

    async fn score_combination_query(
        &self,
        namespace: &str,
        schema: &Schema,
        body: &Value,
        combo: wire::ScoreCombination,
    ) -> Result<Value> {
        let limit_key = limit_key(body)?;
        let result_limit = limit(body, limit_key, 10)? as usize;
        let fields = wire::projection_for_combination(body, schema)?;
        let results = futures::future::try_join_all(combo.legs.iter().map(|leg| async {
            let response = self.search(namespace, leg.body.clone()).await?;
            wire::rows(&response, schema, leg.score)
        }))
        .await?;
        let mut scores: HashMap<String, (Vec<f64>, Value)> = HashMap::new();
        for (leg_index, leg_rows) in results.into_iter().enumerate() {
            for row in leg_rows {
                let id = wire::row_id(&row["id"])?;
                let dist = row["$dist"].as_f64().unwrap_or(0.0);
                let entry = scores
                    .entry(id)
                    .or_insert_with(|| (vec![0.0; combo.legs.len()], row.clone()));
                entry.0[leg_index] = dist * combo.legs[leg_index].weight;
            }
        }
        let mut ranked: Vec<_> = scores
            .into_iter()
            .map(|(id, (leg_scores, row))| {
                let combined = wire::combine_scores(&combo.op, &leg_scores);
                (id, combined, row)
            })
            .collect();
        ranked.sort_unstable_by(|(a_id, a_score, _), (b_id, b_score, _)| {
            b_score.total_cmp(a_score).then_with(|| a_id.cmp(b_id))
        });
        ranked.truncate(result_limit);
        let include_all = fields.as_array().is_some_and(|f| f.contains(&json!("*")));
        let field_names: Vec<String> = fields
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        let ids: Vec<String> = ranked.iter().map(|(id, _, _)| id.clone()).collect();
        let full_docs = if include_all || !field_names.is_empty() {
            self.fetch_raw(namespace, &ids).await.unwrap_or_default()
        } else {
            Vec::new()
        };
        let doc_map: HashMap<String, Value> = full_docs
            .into_iter()
            .filter_map(|doc| {
                let id = doc["id"].as_str()?.to_owned();
                Some((id, doc))
            })
            .collect();
        let rows: Vec<Value> = ranked
            .into_iter()
            .map(|(id, combined, _)| {
                let mut row = if let Some(full) = doc_map.get(&id) {
                    wire::decode_doc(full.clone(), schema)
                } else {
                    json!({})
                };
                row["id"] = wire::decode_id(json!(id));
                row["$dist"] = json!(combined);
                row
            })
            .collect();
        Ok(json!({"rows": rows}))
    }

    /// Multi-vector kNN with multiple query vectors: run one kNN per query
    /// vector and merge using MaxSim (best distance per document).
    async fn multivector_query(
        &self,
        namespace: &str,
        schema: &Schema,
        request: wire::Request,
        limit: usize,
    ) -> Result<Value> {
        let score = request.score;
        let mut queries = vec![request.body.clone()];
        for extra in &request.extra_query_vectors {
            let mut body = request.body.clone();
            body["query"]["knn"]["query"] = extra.clone();
            queries.push(body);
        }
        let results: Vec<Value> = stream::iter(queries)
            .map(|body| self.search(namespace, body))
            .buffered(MULTI_QUERY_CONCURRENCY)
            .try_collect()
            .await?;
        let mut best: HashMap<String, Value> = HashMap::new();
        for response in &results {
            for row in wire::rows(response, schema, score)? {
                let id = row["id"].to_string();
                let dist = row.get("$dist").and_then(Value::as_f64).unwrap_or(f64::MAX);
                let dominated = best
                    .get(&id)
                    .and_then(|r| r.get("$dist").and_then(Value::as_f64))
                    .is_some_and(|d| d <= dist);
                if !dominated {
                    best.insert(id, row);
                }
            }
        }
        let mut ranked: Vec<Value> = best.into_values().collect();
        ranked.sort_by(|a, b| {
            let da = a.get("$dist").and_then(Value::as_f64).unwrap_or(f64::MAX);
            let db = b.get("$dist").and_then(Value::as_f64).unwrap_or(f64::MAX);
            da.partial_cmp(&db).unwrap_or(std::cmp::Ordering::Equal)
        });
        ranked.truncate(limit);
        Ok(json!({"rows": ranked}))
    }

    async fn with_query_billing(&self, namespace: &str, mut response: Value) -> Value {
        let returned = serde_json::to_vec(&response).map(|b| b.len()).unwrap_or(0);
        response["billing"] = json!({
            "billable_logical_bytes_queried": self.logical_bytes(namespace).await,
            "billable_logical_bytes_returned": returned,
        });
        response
    }

    async fn multi_query(&self, namespace: &str, schema: &Schema, body: &Value) -> Result<Value> {
        keys(
            body,
            &[
                "queries",
                "rerank_by",
                "top_k",
                "limit",
                "include_attributes",
                "exclude_attributes",
                "facets",
                "consistency",
                "disable_cache",
                "vector_encoding",
            ],
        )?;
        optional_bool(body, "disable_cache")?;
        wire::consistency(body.get("consistency"))?;
        let base64 = wire::vector_encoding(body)?;
        let mut out = self.multi_query_rows(namespace, schema, body).await?;
        if base64 {
            encode_result_vectors(&mut out, schema);
        }
        Ok(out)
    }

    async fn multi_query_rows(
        &self,
        namespace: &str,
        schema: &Schema,
        body: &Value,
    ) -> Result<Value> {
        let queries = body["queries"]
            .as_array()
            .ok_or_else(|| invalid("queries must be an array"))?;
        if queries.is_empty() || queries.len() > 16 {
            return Err(invalid("queries must hold 1..=16 queries"));
        }
        match body.get("rerank_by") {
            None | Some(Value::Null) => {
                let facets = body
                    .get("facets")
                    .filter(|f| !f.is_null())
                    .map(|facets| wire::facet_ops(facets, schema))
                    .transpose()?;
                let results: Vec<Value> = stream::iter(0..queries.len())
                    .map(|index| async move {
                        let query = &queries[index];
                        if query.get("aggregate_by").is_some() {
                            self.aggregate(namespace, schema, query).await
                        } else {
                            self.query_ranked_rows(namespace, schema, query).await
                        }
                    })
                    // Yield results and errors in request order, even when a later read finishes first.
                    .buffered(MULTI_QUERY_CONCURRENCY)
                    .try_collect()
                    .await?;
                let mut out = json!({"results": results});
                if let Some(ops) = facets {
                    let mut candidates = Vec::new();
                    for result in out["results"].as_array().into_iter().flatten() {
                        for row in result["rows"].as_array().into_iter().flatten() {
                            candidates.push(wire::row_id(&row["id"])?);
                        }
                    }
                    out["facets"] = self.candidate_facets(namespace, ops, candidates).await?;
                }
                Ok(out)
            }
            Some(_) => {
                let (request, weights) = wire::fusion(body, schema)?;
                if let Some(weights) = weights {
                    let facets = body
                        .get("facets")
                        .filter(|f| !f.is_null())
                        .map(|facets| wire::facet_ops(facets, schema))
                        .transpose()?;
                    let (rows, candidates) = self
                        .weighted_rrf(
                            namespace,
                            schema,
                            &request["ops"]["hybrid"]["fusion"],
                            weights,
                            facets.is_some(),
                        )
                        .await?;
                    let mut out = json!({"rows": rows});
                    if let Some(ops) = facets {
                        out["facets"] = self.candidate_facets(namespace, ops, candidates).await?;
                    }
                    return Ok(out);
                }
                let response = self.search(namespace, request).await?;
                let fused = response.pointer("/ops/hybrid").unwrap_or(&response);
                let rows = wire::rows(fused, schema, wire::Score::Relevance)?;
                let mut out = json!({"results": [{"rows": rows}]});
                if let Some(ops) = fused.get("ops") {
                    out["facets"] = ops.clone();
                }
                Ok(out)
            }
        }
    }

    /// Facets over a multi-query candidate set: every document any leg
    /// returned, counted once, as native fusion `ops` count them. `ids` are
    /// native ids; the response keeps Luxir's `{name: {buckets}}` shape.
    async fn candidate_facets(
        &self,
        namespace: &str,
        ops: Map<String, Value>,
        mut ids: Vec<String>,
    ) -> Result<Value> {
        ids.sort();
        ids.dedup();
        if ids.is_empty() {
            return Ok(Value::Object(
                ops.keys()
                    .map(|name| (name.clone(), json!({"buckets": []})))
                    .collect(),
            ));
        }
        let request = json!({
            "query": {"any_of": {"field": "id", "values": ids}},
            "limit": 0,
            "ops": ops,
        });
        let response = self.search(namespace, request).await?;
        Ok(response.get("ops").cloned().unwrap_or_else(|| json!({})))
    }

    /// The pinned Luxir release implements unweighted RRF only. Fetch the same
    /// ranked legs for explicit weights and merge their ranks in the adapter.
    /// Also returns the native ids of every leg's candidates; zero-weight legs
    /// run only when `all_legs` asks for that candidate set (facets).
    async fn weighted_rrf(
        &self,
        namespace: &str,
        schema: &Schema,
        fusion: &Value,
        weights: Vec<f64>,
        all_legs: bool,
    ) -> Result<(Vec<Value>, Vec<String>)> {
        let legs = weights
            .into_iter()
            .enumerate()
            .filter(|(_, weight)| all_legs || *weight > 0.0);
        let results = futures::future::try_join_all(legs.map(|(index, weight)| async move {
            let mut leg = fusion["sources"][format!("leg{index}")].clone();
            leg["fields"] = fusion["fields"].clone();
            leg["document_format"] = json!("rows");
            let response = self.search(namespace, leg).await?;
            Ok::<_, TurbopufferError>((weight, wire::rows(&response, schema, wire::Score::None)?))
        }))
        .await?;
        let k = fusion["rrf"]["k"].as_u64().unwrap_or(60) as f64;
        let mut fused = HashMap::new();
        let mut candidates = Vec::new();
        for (weight, rows) in results {
            for (index, row) in rows.into_iter().enumerate() {
                let id = wire::row_id(&row["id"])?;
                if all_legs {
                    candidates.push(id.clone());
                }
                if weight <= 0.0 {
                    continue;
                }
                let entry = fused.entry(id).or_insert((0.0, row));
                entry.0 += weight / (k + index as f64 + 1.0);
            }
        }
        let mut ranked: Vec<_> = fused.into_iter().collect();
        ranked.sort_unstable_by(|(a, (score_a, _)), (b, (score_b, _))| {
            score_b.total_cmp(score_a).then_with(|| a.cmp(b))
        });
        let limit = fusion["limit"].as_u64().unwrap_or(10) as usize;
        let rows = ranked
            .into_iter()
            .take(limit)
            .map(|(_, (score, mut row))| {
                row["$dist"] = json!(score);
                row
            })
            .collect();
        Ok((rows, candidates))
    }

    /// `aggregate_by` with optional `group_by` (one or two attributes).
    ///
    /// Aggregates run natively: Luxir's `expr_op` computes the function over
    /// filtered documents, and a `field_facet` (nested for two attributes)
    /// carries the same ops per bucket. Groups come back in key order,
    /// truncated to `top_k` (default 100) like turbopuffer.
    async fn aggregate(&self, namespace: &str, schema: &Schema, body: &Value) -> Result<Value> {
        keys(
            body,
            &[
                "aggregate_by",
                "group_by",
                "filters",
                "consistency",
                "top_k",
                "disable_cache",
            ],
        )?;
        optional_bool(body, "disable_cache")?;
        wire::consistency(body.get("consistency"))?;
        let aggregates = body["aggregate_by"]
            .as_object()
            .ok_or_else(|| invalid("aggregate_by must be an object"))?;
        #[derive(Clone)]
        enum AggKind {
            Count,
            Sum(bool),
            Avg,
            Preserve(Scalar),
            Distinct,
        }
        let mut plan: Vec<(&String, AggKind, Option<String>)> = Vec::new();
        let mut expr_ops = Map::new();
        for (name, aggregate) in aggregates {
            let parts = aggregate.as_array().map(Vec::as_slice).unwrap_or_default();
            match parts {
                [op] | [op, _] if op == "Count" && (parts.len() == 1 || parts[1] == "id") => {
                    plan.push((name, AggKind::Count, None));
                }
                [op, field] if op == "Sum" => {
                    let field = field
                        .as_str()
                        .ok_or_else(|| invalid("Sum takes an attribute name"))?;
                    let float = match schema.fields.get(field) {
                        Some(FieldKind::Scalar {
                            scalar: scalar @ (Scalar::Int | Scalar::Uint | Scalar::Double),
                            multi: false,
                            ..
                        }) => *scalar == Scalar::Double,
                        Some(_) => return Err(unsupported("aggregate_by")),
                        None => return Err(invalid(&format!("unknown attribute '{field}'"))),
                    };
                    let key = format!("o{}", expr_ops.len());
                    expr_ops.insert(
                        key.clone(),
                        json!({"expr_op":{"expr":format!("sum({})", names::field(field)?)}}),
                    );
                    plan.push((name, AggKind::Sum(float), Some(key)));
                }
                [op, field] if op == "Avg" => {
                    let field = field
                        .as_str()
                        .ok_or_else(|| invalid("Avg takes an attribute name"))?;
                    match schema.fields.get(field) {
                        Some(FieldKind::Scalar {
                            scalar: Scalar::Int | Scalar::Uint | Scalar::Double,
                            multi: false,
                            ..
                        }) => {}
                        Some(_) => return Err(unsupported("aggregate_by")),
                        None => return Err(invalid(&format!("unknown attribute '{field}'"))),
                    };
                    let key = format!("o{}", expr_ops.len());
                    expr_ops.insert(
                        key.clone(),
                        json!({"expr_op":{"expr":format!("avg({})", names::field(field)?)}}),
                    );
                    plan.push((name, AggKind::Avg, Some(key)));
                }
                [op, field] if op == "Min" || op == "Max" => {
                    let op_str = op.as_str().unwrap_or("Min");
                    let field = field
                        .as_str()
                        .ok_or_else(|| invalid(&format!("{op_str} takes an attribute name")))?;
                    let scalar = match schema.fields.get(field) {
                        Some(FieldKind::Scalar {
                            scalar,
                            multi: false,
                            ..
                        }) => scalar.clone(),
                        Some(_) => return Err(unsupported("aggregate_by")),
                        None => return Err(invalid(&format!("unknown attribute '{field}'"))),
                    };
                    let fn_name = if op == "Min" { "min" } else { "max" };
                    let key = format!("o{}", expr_ops.len());
                    expr_ops.insert(
                        key.clone(),
                        json!({"expr_op":{"expr":format!("{}({})", fn_name, names::field(field)?)}}),
                    );
                    plan.push((name, AggKind::Preserve(scalar), Some(key)));
                }
                [op, field] if op == "Distinct" || op == "CountDistinct" => {
                    let field = field
                        .as_str()
                        .ok_or_else(|| invalid("Distinct takes an attribute name"))?;
                    match schema.fields.get(field) {
                        Some(FieldKind::Scalar { .. }) => {}
                        Some(_) => return Err(unsupported("aggregate_by")),
                        None => return Err(invalid(&format!("unknown attribute '{field}'"))),
                    };
                    let key = format!("o{}", expr_ops.len());
                    expr_ops.insert(
                        key.clone(),
                        json!({"expr_op":{"expr":format!("cardinality({})", names::field(field)?)}}),
                    );
                    plan.push((name, AggKind::Distinct, Some(key)));
                }
                _ => return Err(unsupported("aggregate_by")),
            }
        }
        let base = json!({"query":{"all":true},"count_limit":-1,"limit":0});
        let mut filter_list = Vec::new();
        if let Some(filters) = body.get("filters").filter(|f| !f.is_null()) {
            filter_list.push(filter::translate(filters, schema)?);
        }
        let with_filters = |extra: Option<Value>| {
            let mut request = base.clone();
            let list: Vec<Value> = filter_list.iter().cloned().chain(extra).collect();
            if !list.is_empty() {
                request["filter"] = Value::Array(list);
            }
            request
        };
        let decode_agg = |kind: &AggKind, source: &Value, key: Option<&String>| -> Option<Value> {
            match kind {
                AggKind::Count => unreachable!(),
                AggKind::Sum(float) => {
                    let v = key.and_then(|k| source.get(k)).filter(|v| v.is_number());
                    Some(match v {
                        Some(v) if *float => json!(v.as_f64()),
                        Some(v) => v.clone(),
                        None if *float => json!(0.0),
                        None => json!(0),
                    })
                }
                AggKind::Avg => {
                    let v = key.and_then(|k| source.get(k)).filter(|v| v.is_number())?;
                    Some(json!(v.as_f64()))
                }
                AggKind::Preserve(scalar) => {
                    let v = key.and_then(|k| source.get(k)).filter(|v| !v.is_null())?;
                    Some(match scalar {
                        Scalar::Double => json!(v.as_f64()),
                        Scalar::Bool => match v.as_i64() {
                            Some(0) => json!(false),
                            Some(1) => json!(true),
                            _ => return None,
                        },
                        Scalar::Date => v
                            .as_i64()
                            .and_then(chrono::DateTime::from_timestamp_millis)
                            .map(|d| json!(d.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)))
                            .or_else(|| v.as_str().map(|s| json!(s)))?,
                        _ => {
                            if !v.is_number() && !v.is_string() {
                                return None;
                            }
                            v.clone()
                        }
                    })
                }
                AggKind::Distinct => {
                    let v = key.and_then(|k| source.get(k)).filter(|v| v.is_number());
                    Some(v.cloned().unwrap_or(json!(0)))
                }
            }
        };
        let row = |count: u64, source: &Value| -> Map<String, Value> {
            plan.iter()
                .filter_map(|(name, kind, key)| {
                    let value = match kind {
                        AggKind::Count => json!(count),
                        other => decode_agg(other, source, key.as_ref())?,
                    };
                    Some(((*name).clone(), value))
                })
                .collect()
        };

        let group_by = wire::group_by(body.get("group_by"))?;
        if group_by.is_empty() {
            let mut request = with_filters(None);
            if !expr_ops.is_empty() {
                request["ops"] = Value::Object(expr_ops.clone());
            }
            let response = self.search(namespace, request).await?;
            let count = response["found"].as_u64().unwrap_or(0);
            let ops = response.get("ops").cloned().unwrap_or(Value::Null);
            return Ok(json!({"aggregations": row(count, &ops)}));
        }
        {
            let mut seen = std::collections::HashSet::new();
            for (alias, _, _) in &group_by {
                if !seen.insert(*alias) {
                    return Err(invalid("group_by repeats an attribute"));
                }
            }
        }

        let top_k = limit(body, "top_k", 100)?.max(1) as usize;
        let mut native_fields = Vec::new();
        let mut key_scalars = Vec::new();
        for (_, field, each_unique) in &group_by {
            match schema.fields.get(*field) {
                Some(FieldKind::Scalar {
                    scalar:
                        scalar @ (Scalar::String
                        | Scalar::Int
                        | Scalar::Uint
                        | Scalar::Bool
                        | Scalar::Date
                        | Scalar::Double),
                    multi,
                    ..
                }) if multi == each_unique => {
                    native_fields.push(names::field(field)?);
                    key_scalars.push(scalar.clone());
                }
                Some(_) => return Err(unsupported("aggregate_by")),
                None => return Ok(json!({"aggregation_groups": []})),
            }
        }
        let mut rows: Vec<(Vec<Value>, Map<String, Value>)> = Vec::new();
        // Luxir's field_facet enumerates string, int (bools are 0/1) and date
        // values but not doubles: a float key groups in the gateway instead.
        if key_scalars.contains(&Scalar::Double) {
            let double_keys: Vec<bool> = key_scalars.iter().map(|s| *s == Scalar::Double).collect();
            let groups = self
                .scan_groups(
                    namespace,
                    with_filters(None),
                    &native_fields,
                    &group_by,
                    &double_keys,
                    &expr_ops,
                )
                .await?;
            for (keys, count, source) in groups {
                rows.push((keys, row(count, &source)));
            }
        } else {
            let mut ops = expr_ops.clone();
            for native in native_fields.iter().rev() {
                let facet = json!({"field_facet":{"field":native,"limit":MAX_TOP_K,"ops":ops}});
                ops = Map::from_iter([("g".to_owned(), facet)]);
            }
            let mut request = with_filters(None);
            request["ops"] = Value::Object(ops);
            let response = self.search(namespace, request).await?;

            let buckets = |node: &Value| -> Result<Vec<Value>> {
                let found = node
                    .pointer("/g/buckets")
                    .or_else(|| node.pointer("/ops/g/buckets"))
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                if found.len() as u64 >= MAX_TOP_K {
                    return Err(unsupported("aggregate_by.group_cardinality"));
                }
                Ok(found)
            };
            fn collect_buckets(
                node: &Value,
                depth: usize,
                n: usize,
                keys: &mut Vec<Value>,
                rows: &mut Vec<(Vec<Value>, Map<String, Value>)>,
                buckets_fn: &dyn Fn(&Value) -> std::result::Result<Vec<Value>, TurbopufferError>,
                row_fn: &dyn Fn(u64, &Value) -> Map<String, Value>,
            ) -> std::result::Result<(), TurbopufferError> {
                for bucket in buckets_fn(node)? {
                    keys.push(bucket["val"].clone());
                    if depth + 1 >= n {
                        let count = bucket["count"].as_u64().unwrap_or(0);
                        rows.push((keys.clone(), row_fn(count, &bucket)));
                    } else {
                        collect_buckets(&bucket, depth + 1, n, keys, rows, buckets_fn, row_fn)?;
                    }
                    keys.pop();
                }
                Ok(())
            }
            let n = group_by.len();
            collect_buckets(&response, 0, n, &mut Vec::new(), &mut rows, &buckets, &row)?;

            // Luxir facets skip documents where the grouped field is absent.
            // Issue supplementary queries for null-key rows.
            let missing = |field: &str| json!({"boolean":{"filter":[{"all":true}],"prohibited":[{"exists":{"field":field}}]}});
            let scalar_indices: Vec<usize> = group_by
                .iter()
                .enumerate()
                .filter(|(_, g)| !g.2)
                .map(|(i, _)| i)
                .collect();
            for &dim in &scalar_indices {
                let mut extra_filters: Vec<Value> = vec![missing(&native_fields[dim])];
                for &other in &scalar_indices {
                    if other != dim {
                        extra_filters.push(json!({"exists":{"field":&native_fields[other]}}));
                    }
                }
                let combined = json!({"boolean":{"filter":extra_filters}});
                let remaining: Vec<usize> = (0..n).filter(|&i| i != dim).collect();
                if remaining.is_empty() {
                    let mut req = with_filters(Some(combined));
                    if !expr_ops.is_empty() {
                        req["ops"] = Value::Object(expr_ops.clone());
                    }
                    let resp = self.search(namespace, req).await?;
                    let count = resp["found"].as_u64().unwrap_or(0);
                    if count > 0 {
                        let ops = resp.get("ops").cloned().unwrap_or(Value::Null);
                        rows.push((vec![Value::Null], row(count, &ops)));
                    }
                } else {
                    let mut null_ops = expr_ops.clone();
                    for &ri in remaining.iter().rev() {
                        let facet = json!({"field_facet":{
                            "field":&native_fields[ri],"limit":MAX_TOP_K,"ops":null_ops
                        }});
                        null_ops = Map::from_iter([("g".to_owned(), facet)]);
                    }
                    let mut req = with_filters(Some(combined));
                    req["ops"] = Value::Object(null_ops);
                    let resp = self.search(namespace, req).await?;
                    let mut null_rows: Vec<(Vec<Value>, Map<String, Value>)> = Vec::new();
                    collect_buckets(
                        &resp,
                        0,
                        remaining.len(),
                        &mut Vec::new(),
                        &mut null_rows,
                        &buckets,
                        &row,
                    )?;
                    for (partial_keys, values) in null_rows {
                        let mut keys = vec![Value::Null; n];
                        for (pos, &ri) in remaining.iter().enumerate() {
                            if pos < partial_keys.len() {
                                keys[ri] = partial_keys[pos].clone();
                            }
                        }
                        rows.push((keys, values));
                    }
                }
            }
            // All-null row (every scalar dimension missing).
            if scalar_indices.len() > 1 {
                let all_missing: Vec<Value> = scalar_indices
                    .iter()
                    .map(|&i| json!({"exists":{"field":&native_fields[i]}}))
                    .collect();
                let combined =
                    json!({"boolean":{"filter":[{"all":true}],"prohibited":all_missing}});
                let mut req = with_filters(Some(combined));
                if !expr_ops.is_empty() {
                    req["ops"] = Value::Object(expr_ops.clone());
                }
                let resp = self.search(namespace, req).await?;
                let count = resp["found"].as_u64().unwrap_or(0);
                if count > 0 {
                    let ops = resp.get("ops").cloned().unwrap_or(Value::Null);
                    rows.push((vec![Value::Null; n], row(count, &ops)));
                }
            }
        }

        rows.sort_by(|a, b| {
            a.0.iter()
                .zip(&b.0)
                .map(|(x, y)| compare_keys(x, y))
                .find(|o| o.is_ne())
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        rows.truncate(top_k);
        let groups: Vec<Value> = rows
            .into_iter()
            .map(|(keys, mut values)| {
                for (((field, _, _), key), scalar) in group_by.iter().zip(keys).zip(&key_scalars) {
                    // Keys sort in native form (dates as epoch millis, bools
                    // as 0/1) and are returned in wire form.
                    let key = match scalar {
                        Scalar::Bool => wire::native_bool(key),
                        Scalar::Date => wire::native_date(key),
                        Scalar::Double => key.as_f64().map_or(key, |x| json!(x)),
                        _ => key,
                    };
                    values.insert((*field).to_owned(), key);
                }
                Value::Object(values)
            })
            .collect();
        Ok(json!({"aggregation_groups": groups}))
    }

    /// Grouped aggregates computed in the gateway from the matching rows, for
    /// group keys Luxir cannot facet (doubles). `request` is the filtered
    /// aggregate search; `expr_ops` holds the `fn(field)` expressions the
    /// native path would send. Returns raw (native) keys, the group's row
    /// count and an `ops`-shaped object of raw aggregate values, so keys and
    /// values decode exactly as native facet buckets do.
    async fn scan_groups(
        &self,
        namespace: &str,
        request: Value,
        native_fields: &[String],
        group_by: &[(&str, &str, bool)],
        double_keys: &[bool],
        expr_ops: &Map<String, Value>,
    ) -> Result<Vec<(Vec<Value>, u64, Value)>> {
        enum Acc {
            Sum(i128, f64, bool),
            Avg(f64, u64),
            Min(Option<Value>),
            Max(Option<Value>),
            Distinct(std::collections::HashSet<String>),
        }
        let mut specs = Vec::new();
        let mut fields = vec![json!("id")];
        fields.extend(native_fields.iter().map(|f| json!(f)));
        for (key, op) in expr_ops {
            let expr = op
                .pointer("/expr_op/expr")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let (func, field) = expr
                .strip_suffix(')')
                .and_then(|e| e.split_once('('))
                .ok_or_else(|| invalid("unsupported aggregate expression"))?;
            if !fields.contains(&json!(field)) {
                fields.push(json!(field));
            }
            specs.push((key.clone(), func.to_owned(), field.to_owned()));
        }
        let fresh = || -> Vec<Acc> {
            specs
                .iter()
                .map(|(_, func, _)| match func.as_str() {
                    "sum" => Acc::Sum(0, 0.0, false),
                    "avg" => Acc::Avg(0.0, 0),
                    "min" => Acc::Min(None),
                    "max" => Acc::Max(None),
                    _ => Acc::Distinct(Default::default()),
                })
                .collect()
        };
        let identity = |value: &Value, double: bool| -> String {
            match value.as_f64() {
                Some(x) if double => format!("{:?}", x),
                _ => value.to_string(),
            }
        };
        let mut groups: HashMap<String, (Vec<Value>, u64, Vec<Acc>)> = HashMap::new();
        let mut cursor: Option<String> = None;
        loop {
            let mut page = request.clone();
            page["limit"] = json!(MAX_TOP_K);
            page["sort"] = json!("id");
            page["fields"] = Value::Array(fields.clone());
            page["document_format"] = json!("rows");
            if let Some(cursor) = &cursor {
                let mut filters = page["filter"].as_array().cloned().unwrap_or_default();
                filters.push(json!({"range":{"field":"id","gt":cursor}}));
                page["filter"] = Value::Array(filters);
            }
            let response = self.search(namespace, page).await?;
            if cursor.is_none() && response["found"].as_u64().unwrap_or(0) > GROUP_SCAN_LIMIT {
                return Err(unsupported("aggregate_by.group_scan_limit"));
            }
            let docs = response["docs"].as_array().cloned().unwrap_or_default();
            for doc in &docs {
                // One key list per group the row belongs to: ForEachUnique
                // dimensions fan out over distinct elements and drop rows
                // without any, scalar dimensions use null for a missing value.
                let mut combos: Vec<Vec<Value>> = vec![Vec::new()];
                for ((native, (_, _, each_unique)), double) in
                    native_fields.iter().zip(group_by).zip(double_keys)
                {
                    let value = doc.get(native).cloned().unwrap_or(Value::Null);
                    let mut choices = Vec::new();
                    if *each_unique {
                        let mut seen = std::collections::HashSet::new();
                        for item in value.as_array().into_iter().flatten() {
                            if seen.insert(identity(item, *double)) {
                                choices.push(item.clone());
                            }
                        }
                    } else {
                        choices.push(value);
                    }
                    combos = combos
                        .into_iter()
                        .flat_map(|keys| {
                            choices.iter().map(move |choice| {
                                let mut keys = keys.clone();
                                keys.push(choice.clone());
                                keys
                            })
                        })
                        .collect();
                }
                for keys in combos {
                    let id = keys
                        .iter()
                        .zip(double_keys)
                        .map(|(key, double)| identity(key, *double))
                        .collect::<Vec<_>>()
                        .join("\u{1f}");
                    let entry = groups
                        .entry(id)
                        .or_insert_with(|| (keys.clone(), 0, fresh()));
                    entry.1 += 1;
                    for ((_, _, field), acc) in specs.iter().zip(entry.2.iter_mut()) {
                        let Some(value) = doc.get(field).filter(|v| !v.is_null()) else {
                            continue;
                        };
                        match acc {
                            Acc::Sum(int, float, is_float) => match value.as_i64() {
                                Some(x) if !*is_float => *int += i128::from(x),
                                _ => {
                                    *is_float = true;
                                    *float += value.as_f64().unwrap_or(0.0);
                                }
                            },
                            Acc::Avg(sum, n) => {
                                if let Some(x) = value.as_f64() {
                                    *sum += x;
                                    *n += 1;
                                }
                            }
                            Acc::Min(best) => {
                                if best.as_ref().is_none_or(|b| compare_keys(value, b).is_lt()) {
                                    *best = Some(value.clone());
                                }
                            }
                            Acc::Max(best) => {
                                if best.as_ref().is_none_or(|b| compare_keys(value, b).is_gt()) {
                                    *best = Some(value.clone());
                                }
                            }
                            Acc::Distinct(seen) => match value {
                                Value::Array(items) => {
                                    seen.extend(items.iter().map(Value::to_string))
                                }
                                other => {
                                    seen.insert(other.to_string());
                                }
                            },
                        }
                    }
                }
            }
            if (docs.len() as u64) < MAX_TOP_K {
                break;
            }
            cursor = docs
                .last()
                .and_then(|doc| doc["id"].as_str())
                .map(str::to_owned);
            if cursor.is_none() {
                break;
            }
        }
        Ok(groups
            .into_values()
            .map(|(keys, count, accs)| {
                let mut source = Map::new();
                for ((key, _, _), acc) in specs.iter().zip(accs) {
                    let value = match acc {
                        Acc::Sum(int, float, is_float) => Some(if is_float {
                            json!(float + int as f64)
                        } else {
                            i64::try_from(int).map_or_else(|_| json!(int as f64), |x| json!(x))
                        }),
                        Acc::Avg(sum, n) => (n > 0).then(|| json!(sum / n as f64)),
                        Acc::Min(best) | Acc::Max(best) => best,
                        Acc::Distinct(seen) => Some(json!(seen.len())),
                    };
                    if let Some(value) = value {
                        source.insert(key.clone(), value);
                    }
                }
                (keys, count, Value::Object(source))
            })
            .collect())
    }

    /// Ids matching `filters`, in id order, for delete/patch by filter.
    async fn matching_ids(&self, namespace: &str, filters: &Value) -> Result<Vec<String>> {
        let mut ids = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let page = self
                .scan(
                    namespace,
                    cursor.as_deref(),
                    MAX_TOP_K as u32,
                    Some(filters),
                    Some(&[]),
                )
                .await?;
            ids.extend(page.documents.into_iter().map(|d| d.id));
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => return Ok(ids),
            }
        }
    }

    async fn scan(
        &self,
        namespace: &str,
        cursor: Option<&str>,
        page_size: u32,
        filters: Option<&Value>,
        include_attributes: Option<&[String]>,
    ) -> Result<DocumentPage> {
        let schema = self.existing_schema(namespace).await?;
        let page_size = (page_size as u64).clamp(1, MAX_TOP_K);
        let mut filter_list = Vec::new();
        if let Some(cursor) = cursor {
            filter_list.push(json!({"range":{"field":"id","gt":cursor}}));
        }
        if let Some(filters) = filters.filter(|f| !f.is_null()) {
            filter_list.push(filter::translate(filters, &schema)?);
        }
        let fields = match include_attributes {
            None => wire::all_fields(&schema),
            Some(fields) => wire::named_fields(fields, &schema),
        };
        let mut request = json!({
            "query": {"all": true},
            "sort": "id",
            "fields": fields,
            "limit": page_size + 1,
            "document_format": "rows",
        });
        if !filter_list.is_empty() {
            request["filter"] = json!(filter_list);
        }
        let response = self.search(namespace, request).await?;
        let mut documents = Vec::new();
        for doc in response["docs"].as_array().into_iter().flatten() {
            let mut doc = wire::decode_doc(doc.clone(), &schema);
            let id = doc
                .as_object_mut()
                .and_then(|d| d.remove("id"))
                .and_then(|id| id.as_str().map(str::to_owned))
                .ok_or_else(|| invalid("luxir document without id"))?;
            documents.push(DocumentResponse {
                id,
                attributes: serde_json::from_value(doc).unwrap_or_default(),
            });
        }
        let next_cursor = if documents.len() as u64 > page_size {
            documents.truncate(page_size as usize);
            documents.last().map(|d| d.id.clone())
        } else {
            None
        };
        Ok(DocumentPage {
            documents,
            next_cursor,
        })
    }

    async fn write(&self, namespace: &str, body: &Value) -> Result<Value> {
        names::collection(namespace)?;
        let branch = body.get("branch_from_namespace").filter(|v| !v.is_null());
        let copy = body.get("copy_from_namespace").filter(|v| !v.is_null());
        if branch.is_some() || copy.is_some() {
            if branch.is_some() && copy.is_some() {
                return Err(invalid(
                    "`branch_from_namespace` and `copy_from_namespace` cannot be combined in one request",
                ));
            }
            let (op, value) = match (branch, copy) {
                (Some(v), None) => ("branch_from_namespace", v),
                (None, Some(v)) => ("copy_from_namespace", v),
                _ => unreachable!(),
            };
            const CLONE_CONFLICTS: &[&str] = &[
                "schema",
                "upsert_rows",
                "upsert_columns",
                "patch_rows",
                "patch_columns",
                "deletes",
                "delete_by_filter",
                "patch_by_filter",
            ];
            if let Some(conflict) = body
                .as_object()
                .and_then(|obj| CLONE_CONFLICTS.iter().find(|k| obj.contains_key(**k)))
            {
                return Err(invalid(&format!(
                    "`{op}` cannot be combined with `{conflict}`"
                )));
            }
            keys(body, &[op, "disable_backpressure"])?;
            optional_bool(body, "disable_backpressure")?;
            let source = parse_clone_source(op, value)?;
            return self.clone_namespace(&source, namespace).await;
        }
        keys(
            body,
            &[
                "schema",
                "distance_metric",
                "upsert_rows",
                "upsert_columns",
                "patch_rows",
                "patch_columns",
                "deletes",
                "delete_by_filter",
                "patch_by_filter",
                EMBEDDING_PROFILES_KEY,
                "disable_backpressure",
                "return_affected_ids",
                "upsert_condition",
                "patch_condition",
                "delete_condition",
            ],
        )?;
        // Luxir commits writes directly, so there is no queue to bypass.
        optional_bool(body, "disable_backpressure")?;
        optional_bool(body, "return_affected_ids")?;
        let return_affected_ids = body["return_affected_ids"] == true;
        let written_bytes = serde_json::to_vec(body).map(|b| b.len()).unwrap_or(0);
        let mut upserts = wire::rows_of(body, "upsert_rows", "upsert_columns")?;
        let mut patches = wire::rows_of(body, "patch_rows", "patch_columns")?;
        let filtered_patch = wire::filtered_patch(body)?;
        let mut delete_ids = Vec::new();
        for id in body
            .get("deletes")
            .map(|d| {
                d.as_array()
                    .ok_or_else(|| invalid("deletes must be an array"))
            })
            .transpose()?
            .into_iter()
            .flatten()
        {
            wire::row_id(id)?;
            delete_ids.push(id.clone());
        }

        // Schema: explicit declarations, then inference for undeclared
        // attributes, exactly once per attribute.
        let existing = self.schema(namespace).await?;
        // `schema.id: "uuid"` types a new namespace's ids; ids are then
        // validated and stored in canonical lowercase form.
        let declared_uuid = body.pointer("/schema/id").and_then(Value::as_str) == Some("uuid");
        let id_uuid = existing.as_ref().map_or(declared_uuid, |s| s.id_uuid);
        if declared_uuid && !id_uuid {
            return Err(invalid(
                "the id type of an existing namespace cannot change",
            ));
        }
        if id_uuid {
            for row in upserts.iter_mut().chain(patches.iter_mut()) {
                row["id"] = wire::uuid_id(&row["id"])?;
            }
            for id in &mut delete_ids {
                *id = wire::uuid_id(id)?;
            }
        }
        if conditions::present(body) {
            conditions::apply(
                self,
                namespace,
                existing.is_some(),
                body,
                &mut upserts,
                &mut patches,
                &mut delete_ids,
            )
            .await?;
        }
        let mut deletes = delete_ids
            .iter()
            .map(wire::row_id)
            .collect::<Result<Vec<_>>>()?;
        let metric = body
            .get("distance_metric")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| {
                existing.as_ref().and_then(|s| {
                    s.vector_fields().next().map(|(_, _, m)| match m {
                        "ip" => "dot_product".to_owned(),
                        "l2" => "euclidean_squared".to_owned(),
                        _ => "cosine_distance".to_owned(),
                    })
                })
            });
        if let Some(metric) = body.get("distance_metric").filter(|m| !m.is_null()) {
            schema::native_metric(metric.as_str().unwrap_or(""))?;
        }
        let mut requested = BTreeMap::new();
        if let Some(declared) = body.get("schema").filter(|s| !s.is_null()) {
            for (name, definition) in declared
                .as_object()
                .ok_or_else(|| invalid("schema must be an object"))?
            {
                if name == "id" {
                    continue;
                }
                let kind = schema::wire_field(
                    name,
                    definition,
                    metric.as_deref().unwrap_or("cosine_distance"),
                )?;
                requested.insert(name.clone(), kind);
            }
        }
        for row in upserts
            .iter()
            .chain(&patches)
            .chain(filtered_patch.iter().map(|(_, patch)| *patch))
        {
            for (name, value) in row.as_object().into_iter().flatten() {
                if name == "id"
                    || requested.contains_key(name)
                    || existing
                        .as_ref()
                        .is_some_and(|s| s.fields.contains_key(name))
                {
                    continue;
                }
                if let Some(kind) = schema::infer(name, value, metric.as_deref())? {
                    requested.insert(name.clone(), kind);
                }
            }
        }
        if filtered_patch.is_some()
            || (body.get("schema").is_some_and(|value| !value.is_null()) && !requested.is_empty())
        {
            let mut candidate = existing.as_deref().cloned().unwrap_or_default();
            for (name, kind) in &requested {
                candidate
                    .fields
                    .entry(name.clone())
                    .or_insert_with(|| kind.clone());
            }
            for row in upserts.iter().chain(&patches) {
                wire::encode_doc(row.clone(), &candidate)?;
            }
            if let Some((filters, patch)) = filtered_patch {
                for key in patch.as_object().unwrap().keys() {
                    if candidate.metric(key).is_some() {
                        return Err(invalid("vectors cannot be patched"));
                    }
                }
                wire::encode_doc(patch.clone(), &candidate)?;
                filter::translate(filters, &candidate)?;
            }
        }
        let has_rows = !upserts.is_empty() || !patches.is_empty();
        let schema = if !requested.is_empty() || (existing.is_none() && (has_rows || id_uuid)) {
            self.ensure_schema(namespace, &requested, id_uuid).await?
        } else {
            match existing {
                Some(schema) => schema,
                None if body.get(EMBEDDING_PROFILES_KEY).is_some() => {
                    self.ensure_schema(namespace, &requested, id_uuid).await?
                }
                None if deletes.is_empty()
                    && body.get("delete_by_filter").is_none()
                    && filtered_patch.is_none() =>
                {
                    let mut response = json!({"status":"OK","rows_affected":0});
                    if return_affected_ids {
                        response["upserted_ids"] = json!([]);
                        response["patched_ids"] = json!([]);
                        response["deleted_ids"] = json!([]);
                    }
                    return Ok(response);
                }
                None => return Err(not_found(namespace)),
            }
        };

        let delete_filter = body.get("delete_by_filter").filter(|f| !f.is_null());
        let filtered_deletes = if let Some(filters) = delete_filter {
            self.matching_ids(namespace, filters).await?
        } else {
            Vec::new()
        };
        let patch_rows = patches
            .iter()
            .map(|row| Ok((wire::row_id(&row["id"])?, row)))
            .collect::<Result<Vec<_>>>()?;
        let mut filtered_rows = Vec::new();
        if let Some((filters, patch)) = filtered_patch {
            let deleted: std::collections::HashSet<_> = filtered_deletes.iter().collect();
            filtered_rows.extend(
                self.matching_ids(namespace, filters)
                    .await?
                    .into_iter()
                    .filter(|id| !deleted.contains(id))
                    .map(|id| (id, patch)),
            );
            if filtered_rows.len() > 50_000 {
                return Err(invalid("patch_by_filter matches more than 50000 rows"));
            }
        }
        // Patches merge into the stored row; ids that do not exist are
        // skipped, as on turbopuffer.
        // Wire ids (uuid ids canonical), in request order, for
        // `return_affected_ids`. Each list matches its `rows_*` count.
        let upserted_ids: Vec<Value> = upserts.iter().map(|row| row["id"].clone()).collect();
        let mut patched_ids = Vec::new();
        let upserted = upserts.len();
        let mut patched = 0usize;
        if !patch_rows.is_empty() || !filtered_rows.is_empty() {
            let ids = filtered_rows
                .iter()
                .chain(&patch_rows)
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>();
            let mut stored: HashMap<String, Value> = self
                .fetch_raw(namespace, &ids)
                .await?
                .into_iter()
                .filter_map(|doc| Some((doc["id"].as_str()?.to_owned(), doc)))
                .collect();
            let mut filtered_updates = Vec::new();
            if filtered_patch.is_some() {
                for id in &filtered_deletes {
                    stored.remove(id);
                }
                for (id, patch) in filtered_rows {
                    if let Some(row) = stored.get_mut(&id) {
                        merge_patch(row, patch, &schema)?;
                        let mut update = row.clone();
                        update["id"] = wire::decode_id(json!(id));
                        patched_ids.push(update["id"].clone());
                        filtered_updates.push(update);
                        patched += 1;
                    }
                }
                // Explicit upserts follow the filter patch and supply the
                // base row when an explicit patch names the same id.
                for row in &upserts {
                    stored.insert(wire::row_id(&row["id"])?, row.clone());
                }
                filtered_updates.append(&mut upserts);
                upserts = filtered_updates;
            }
            for (id, patch) in patch_rows {
                let Some(mut row) = stored.remove(&id) else {
                    continue;
                };
                merge_patch(&mut row, patch, &schema)?;
                row["id"] = wire::decode_id(json!(id));
                patched_ids.push(row["id"].clone());
                upserts.push(row);
                patched += 1;
            }
        }
        let mut docs = upserts
            .into_iter()
            .map(|row| wire::encode_doc(row, &schema))
            .collect::<Result<Vec<_>>>()?;
        if filtered_patch.is_some() && !deletes.is_empty() {
            let deleted: std::collections::HashSet<_> =
                deletes.iter().map(String::as_str).collect();
            docs.retain(|doc| !doc["id"].as_str().is_some_and(|id| deleted.contains(id)));
        }
        let deleted_ids: Vec<Value> = delete_ids
            .into_iter()
            .chain(filtered_deletes.iter().map(|id| wire::decode_id(json!(id))))
            .collect();
        deletes.extend(filtered_deletes);
        if !docs.is_empty() || !deletes.is_empty() {
            // Luxir skips segments below the codec's size threshold and
            // carries existing overlays through plain and delete-only commits.
            let commit = if !docs.is_empty() && schema.vector_fields().next().is_some() {
                json!({"build_aux_indexes": ["*"]})
            } else {
                json!({})
            };
            self.request(
                reqwest::Method::POST,
                self.url(Some(namespace), "_update")?,
                Some(&json!({"docs": docs, "delete_ids": deletes, "all_or_none": true, "commit": commit})),
            )
            .await?;
            self.sizes.lock().unwrap().remove(namespace);
        }
        if let Some(profiles) = body.get(EMBEDDING_PROFILES_KEY) {
            self.put_profiles(namespace, profiles).await?;
        }
        let mut response = json!({
            "status": "OK",
            "rows_affected": upserted + patched + deletes.len(),
            "rows_upserted": upserted,
            "rows_patched": patched,
            "rows_deleted": deletes.len(),
            "billing": {"billable_logical_bytes_written": written_bytes},
        });
        if return_affected_ids {
            response["upserted_ids"] = Value::Array(upserted_ids);
            response["patched_ids"] = Value::Array(patched_ids);
            response["deleted_ids"] = Value::Array(deleted_ids);
        }
        Ok(response)
    }

    /// Copy or branch a source namespace's schema and documents into an empty
    /// target namespace on the same Luxir install.
    async fn clone_namespace(&self, source: &str, target: &str) -> Result<Value> {
        names::collection(source)?;
        names::collection(target)?;
        if source == target {
            return Err(invalid("source and destination namespaces must differ"));
        }
        let source_schema = self.existing_schema(source).await?;
        if self.schema(target).await?.is_some() {
            if self.live_docs(target).await? > 0 {
                return Err(invalid(&format!(
                    "destination namespace '{target}' must be empty"
                )));
            }
            // Recreate empty target so it inherits the exact source schema
            // (including uuid id typing and vector metrics).
            let _ = self.delete_collection(target).await;
        }
        let mut native_fields = Map::new();
        for (name, kind) in &source_schema.fields {
            let native = names::field(name)?;
            // Copied rows carry a whole-array hash only where the source has one.
            if source_schema.array_eq.contains(name) {
                native_fields.insert(schema::array_eq_field(&native), schema::array_eq_native());
            }
            native_fields.insert(native, schema::native_field(kind));
        }
        if source_schema.id_uuid {
            native_fields.insert(
                schema::ID_UUID_FIELD.to_owned(),
                json!({"type": "int", "index": "none"}),
            );
        }
        let create_result = self
            .request(
                reqwest::Method::POST,
                self.url(None, "_create")?,
                Some(&json!({
                    "name": names::collection(target)?,
                    "schema": schema::native_schema(native_fields),
                })),
            )
            .await;
        self.forget(target);
        match create_result {
            Ok(_) => {}
            Err(TurbopufferError::Response(r)) if r.status == 409 => {
                return Err(invalid(&format!(
                    "destination namespace '{target}' already exists"
                )));
            }
            Err(error) => return Err(error),
        }

        let copy_result: Result<usize> = async {
            let mut total_copied = 0usize;
            let mut cursor: Option<String> = None;
            let fields = wire::all_fields(&source_schema);
            loop {
                let mut request = json!({
                    "query": {"all": true},
                    "sort": "id",
                    "fields": fields,
                    "limit": CLONE_PAGE_SIZE + 1,
                    "document_format": "rows",
                });
                if let Some(ref c) = cursor {
                    request["filter"] = json!([{"range": {"field": "id", "gt": c}}]);
                }
                let response = self.search(source, request).await?;
                let mut page_docs = response["docs"].as_array().cloned().unwrap_or_default();
                let has_more = page_docs.len() as u64 > CLONE_PAGE_SIZE;
                if has_more {
                    page_docs.truncate(CLONE_PAGE_SIZE as usize);
                }
                if page_docs.is_empty() {
                    break;
                }
                let mut next_cursor = None;
                let mut encoded_docs = Vec::with_capacity(page_docs.len());
                for doc in page_docs {
                    let mut row = wire::decode_doc(doc, &source_schema);
                    let physical_id = row
                        .get("id")
                        .and_then(Value::as_str)
                        .ok_or_else(|| invalid("luxir document without id"))?
                        .to_owned();
                    next_cursor = Some(physical_id.clone());
                    row["id"] = wire::decode_id(Value::String(physical_id));
                    encoded_docs.push(wire::encode_doc(row, &source_schema)?);
                }
                let batch_len = encoded_docs.len();
                let mut update = json!({
                    "docs": encoded_docs,
                    "all_or_none": true,
                });
                if !has_more {
                    update["commit"] = json!({});
                }
                self.request(
                    reqwest::Method::POST,
                    self.url(Some(target), "_update")?,
                    Some(&update),
                )
                .await?;
                total_copied += batch_len;
                if !has_more {
                    break;
                }
                cursor = next_cursor;
            }
            self.sizes.lock().unwrap().remove(target);
            Ok(total_copied)
        }
        .await;

        match copy_result {
            Ok(total_copied) => Ok(json!({
                "status": "OK",
                "rows_affected": total_copied,
                "rows_upserted": total_copied,
                "rows_patched": 0,
                "rows_deleted": 0,
                "billing": {"billable_logical_bytes_written": 0},
            })),
            Err(error) => {
                // Roll back the partially populated collection so a failed clone
                // never leaves half-copied data behind.
                let _ = self.delete_collection(target).await;
                Err(error)
            }
        }
    }

    async fn ensure_meta(&self) -> Result<()> {
        let create = json!({
            "name": META_COLLECTION,
            "schema": {"fields": {"embedding_profiles": {"type":"string","index":"none"}}},
        });
        match self
            .request(
                reqwest::Method::POST,
                self.url(None, "_create")?,
                Some(&create),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(TurbopufferError::Response(r)) if r.status == 409 => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// RFC 0118: `null`/`[]` clears the namespace's profiles; a value replaces them.
    async fn put_profiles(&self, namespace: &str, profiles: &Value) -> Result<()> {
        self.ensure_meta().await?;
        let cleared = profiles.is_null() || profiles.as_array().is_some_and(Vec::is_empty);
        let update = if cleared {
            json!({"delete_ids": [namespace], "all_or_none": true, "commit": {}})
        } else {
            json!({
                "docs": [{"id": namespace, "embedding_profiles": profiles.to_string()}],
                "all_or_none": true,
                "commit": {},
            })
        };
        self.request(
            reqwest::Method::POST,
            self.url(Some(META_COLLECTION), "_update")?,
            Some(&update),
        )
        .await
        .map(|_| ())
    }

    async fn get_profiles(&self, namespace: &str) -> Result<Option<Value>> {
        let request = json!({
            "query": {"any_of": {"field": "id", "values": [namespace]}},
            "fields": ["embedding_profiles"],
            "limit": 1,
            "document_format": "rows",
        });
        match self
            .request(
                reqwest::Method::POST,
                self.url(Some(META_COLLECTION), "_search")?,
                Some(&request),
            )
            .await
        {
            Ok(response) => response["docs"]
                .as_array()
                .and_then(|docs| docs.first())
                .and_then(|doc| doc["embedding_profiles"].as_str())
                .map(|text| {
                    serde_json::from_str(text).map_err(|_| {
                        TurbopufferError::Other("luxir stored invalid profiles".into())
                    })
                })
                .transpose(),
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn list_namespaces(&self, query: Option<&str>) -> Result<Value> {
        let mut prefix = String::new();
        let mut cursor = String::new();
        let mut page_size = 1000usize;
        for (key, value) in reqwest::Url::parse(&format!("http://x/?{}", query.unwrap_or("")))
            .map_err(|_| invalid("invalid query string"))?
            .query_pairs()
        {
            match key.as_ref() {
                "prefix" => prefix = value.into_owned(),
                "cursor" => cursor = value.into_owned(),
                "page_size" => {
                    page_size = value
                        .parse::<usize>()
                        .ok()
                        .filter(|n| (1..=1000).contains(n))
                        .ok_or_else(|| invalid("page_size must be in 1..=1000"))?
                }
                _ => return Err(unsupported("url_parameters")),
            }
        }
        let body = self
            .request(reqwest::Method::GET, self.url(None, "")?, None)
            .await?;
        let mut names: Vec<String> = body["collections"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|c| c.as_str().or_else(|| c["name"].as_str()))
            .filter_map(names::namespace)
            .filter(|name| name.starts_with(&prefix) && name.as_str() > cursor.as_str())
            .collect();
        names.sort();
        let next = (names.len() > page_size).then(|| names[page_size - 1].clone());
        names.truncate(page_size);
        let mut out =
            json!({"namespaces": names.iter().map(|id| json!({"id": id})).collect::<Vec<_>>()});
        if let Some(next) = next {
            out["next_cursor"] = json!(next);
        }
        Ok(out)
    }

    async fn metadata(&self, namespace: &str) -> Result<Value> {
        let schema = self.existing_schema(namespace).await?;
        let collection = self.stats(namespace).await?;
        // Only node stats expose vector builds. Segment overlays are optional
        // below the codec threshold, so missing overlays cannot measure lag.
        let builds = if schema.vector_fields().next().is_some() {
            let mut url = self.endpoint.clone();
            url.set_path("/_stats");
            let node = self.request(reqwest::Method::GET, url, None).await?;
            node["service"]["vector_build"]["in_flight"]
                .as_u64()
                .unwrap_or_default()
        } else {
            0
        };
        Ok(metadata_from_stats(&schema, &collection, builds))
    }

    async fn delete_collection(&self, namespace: &str) -> Result<Value> {
        let result = self
            .request(
                reqwest::Method::POST,
                self.url(None, "_delete")?,
                Some(&json!({"name": names::collection(namespace)?})),
            )
            .await;
        self.forget(namespace);
        match result {
            Ok(_) => {}
            Err(error) if is_not_found(&error) => return Err(not_found(namespace)),
            Err(error) => return Err(error),
        }
        if self.get_profiles(namespace).await?.is_some() {
            self.put_profiles(namespace, &Value::Null).await?;
        }
        self.put_pinning(namespace, None).await?;
        Ok(json!({"status": "OK"}))
    }

    async fn wire(
        &self,
        method: &str,
        path: &str,
        query: Option<&str>,
        body: Option<Value>,
    ) -> Result<Value> {
        if path == "/v1/namespaces" || path == "/v2/namespaces" {
            return match method {
                "GET" => self.list_namespaces(query).await,
                _ => Err(unsupported("namespace_crud")),
            };
        }
        if query.is_some_and(|q| !q.is_empty()) {
            return Err(unsupported("url_parameters"));
        }
        let tail = path
            .strip_prefix("/v2/namespaces/")
            .or_else(|| path.strip_prefix("/v1/namespaces/"))
            .ok_or_else(|| unsupported("passthrough"))?;
        let (ns, action) = tail.split_once('/').unwrap_or((tail, ""));
        let ns = percent_encoding::percent_decode_str(ns)
            .decode_utf8()
            .map_err(|_| invalid("invalid namespace"))?;
        names::collection(&ns)?;
        let body = body.unwrap_or_else(|| json!({}));
        match (method, action) {
            ("POST", "") => self.write(&ns, &body).await,
            ("POST", "query") => self.query_body(&ns, &body).await,
            ("GET", "schema") => Ok(self.existing_schema(&ns).await?.to_wire()),
            ("POST", "schema") => {
                let mut requested = BTreeMap::new();
                let existing = self.schema(&ns).await?;
                let metric = existing
                    .as_ref()
                    .and_then(|s| s.vector_fields().next().map(|(_, _, m)| m.to_owned()));
                let metric = match metric.as_deref() {
                    Some("ip") => "dot_product",
                    Some("l2") => "euclidean_squared",
                    _ => "cosine_distance",
                };
                for (name, definition) in body
                    .as_object()
                    .ok_or_else(|| invalid("schema must be an object"))?
                {
                    requested.insert(name.clone(), schema::wire_field(name, definition, metric)?);
                }
                Ok(self.ensure_schema(&ns, &requested, false).await?.to_wire())
            }
            ("GET", "metadata") => self.wire_metadata(&ns).await,
            ("PATCH", "metadata") => self.patch_metadata(&ns, &body).await,
            ("POST", "explain_query") => self.explain_query(&ns, &body).await,
            ("POST", "_debug/recall") => self.recall(&ns, &body).await,
            ("DELETE", "") => self.delete_collection(&ns).await,
            ("GET", "hint_cache_warm") => {
                self.existing_schema(&ns).await?;
                Ok(json!({"status": "ACCEPTED"}))
            }
            _ => Err(unsupported("passthrough")),
        }
    }
}

fn ok_json(value: &Value) -> TurbopufferPassthroughResponse {
    TurbopufferPassthroughResponse {
        status: 200,
        content_type: Some("application/json".into()),
        body: value.to_string().into_bytes(),
    }
}

#[async_trait]
impl TurbopufferClient for LuxirClient {
    fn luxir_http(&self, _store: &str) -> Option<&crate::luxir::LuxirClient> {
        Some(self)
    }

    fn requires_native_wire(&self, _: &str) -> bool {
        true
    }
    fn capabilities(&self) -> Capabilities {
        CAPABILITIES
    }
    /// Complete sources page the native `rank_by: ["id", "asc"]` query with
    /// an `id Gt` cursor; Luxir commits synchronously, so each page is strong.
    fn supports_projected_source_rows(&self, _namespace: &str) -> bool {
        true
    }
    async fn projected_source_partition(
        &self,
        namespace: &str,
        fields: &[String],
        partition: Option<&Value>,
        budget: &crate::latest_relation::SourceBudget,
    ) -> Result<crate::latest_relation::RelationSource> {
        crate::latest_relation::scan_ordered_partition_projected_strict(
            self,
            namespace,
            budget,
            Some(fields),
            partition,
            true,
        )
        .await
    }
    async fn latest_relation_source(
        &self,
        namespace: &str,
        budget: &crate::latest_relation::ScanBudget,
    ) -> Result<crate::latest_relation::RelationSource> {
        crate::latest_relation::scan_ordered_source(self, namespace, budget).await
    }
    async fn latest_relation_source_for_request(
        &self,
        namespace: &str,
        request: &crate::latest_relation::LatestRequest,
    ) -> Result<crate::latest_relation::RelationSource> {
        let fields = request
            .source_projection()
            .map_err(TurbopufferError::Other)?;
        crate::latest_relation::scan_ordered_source_projected(
            self,
            namespace,
            &request.scan,
            fields.as_deref(),
        )
        .await
    }
    async fn latest_relation_partition(
        &self,
        namespace: &str,
        request: &crate::latest_relation::LatestRequest,
        partition: &Value,
        budget: &crate::latest_relation::SourceBudget,
    ) -> Result<crate::latest_relation::RelationSource> {
        let fields = request
            .source_projection()
            .map_err(TurbopufferError::Other)?;
        crate::latest_relation::scan_ordered_partition_projected(
            self,
            namespace,
            budget,
            fields.as_deref(),
            Some(partition),
        )
        .await
    }
    async fn check_readiness(&self) -> Result<()> {
        let url = self
            .endpoint
            .join("health")
            .map_err(|_| invalid("invalid origin"))?;
        self.http
            .get(url)
            .send()
            .await
            .map_err(transport_error)?
            .error_for_status()
            .map_err(transport_error)?;
        Ok(())
    }
    async fn passthrough(
        &self,
        method: &str,
        path: &str,
        query: Option<&str>,
        body: Option<Value>,
    ) -> Result<TurbopufferPassthroughResponse> {
        match self.wire(method, path, query, body).await {
            Ok(value) => Ok(ok_json(&value)),
            Err(TurbopufferError::Response(response)) => {
                Ok(with_rejection_route(response, wire_route(method, path)))
            }
            Err(error) => Err(error),
        }
    }
    async fn delete_namespace(&self, namespace: &str) -> Result<TurbopufferPassthroughResponse> {
        match self.delete_collection(namespace).await {
            Ok(value) => Ok(ok_json(&value)),
            Err(TurbopufferError::Response(response)) => {
                Ok(with_rejection_route(response, "deleteNamespace"))
            }
            Err(error) => Err(error),
        }
    }
    async fn hint_cache_warm(&self, namespace: &str) -> Result<()> {
        self.existing_schema(namespace).await.map(|_| ())
    }
    async fn upsert(&self, ns: &str, docs: &[UpsertDoc]) -> Result<TurbopufferWriteOutcome> {
        let mut rows = Vec::new();
        for doc in docs {
            let mut row =
                serde_json::to_value(&doc.attributes).map_err(|_| invalid("invalid attributes"))?;
            row["id"] = json!(doc.id);
            if let Some(vector) = &doc.vector {
                row["vector"] = json!(vector);
            }
            if let Some(vectors) = &doc.vectors {
                row["vectors"] = json!(vectors);
            }
            rows.push(row);
        }
        let response = self.write(ns, &json!({"upsert_rows": rows})).await?;
        Ok(TurbopufferWriteOutcome {
            billing: response.get("billing").cloned(),
        })
    }
    async fn patch(&self, ns: &str, docs: &[PatchDoc]) -> Result<TurbopufferWriteOutcome> {
        let rows: Vec<Value> = docs
            .iter()
            .map(|doc| {
                let mut row = serde_json::to_value(&doc.attributes).unwrap_or_else(|_| json!({}));
                row["id"] = json!(doc.id);
                row
            })
            .collect();
        let response = self.write(ns, &json!({"patch_rows": rows})).await?;
        Ok(TurbopufferWriteOutcome {
            billing: response.get("billing").cloned(),
        })
    }
    async fn patch_columns(
        &self,
        ns: &str,
        columns: &PatchColumns,
    ) -> Result<TurbopufferWriteOutcome> {
        let mut body = Map::new();
        body.insert("id".into(), json!(columns.ids));
        for (key, values) in &columns.columns {
            body.insert(key.clone(), json!(values));
        }
        let response = self
            .write(ns, &json!({"patch_columns": Value::Object(body)}))
            .await?;
        Ok(TurbopufferWriteOutcome {
            billing: response.get("billing").cloned(),
        })
    }
    async fn delete(&self, ns: &str, ids: &[String]) -> Result<TurbopufferWriteOutcome> {
        let response = self.write(ns, &json!({"deletes": ids})).await?;
        Ok(TurbopufferWriteOutcome {
            billing: response.get("billing").cloned(),
        })
    }
    async fn delete_by_filter(&self, ns: &str, filters: &Value) -> Result<TurbopufferWriteOutcome> {
        let response = self
            .write(ns, &json!({"delete_by_filter": filters}))
            .await?;
        Ok(TurbopufferWriteOutcome {
            billing: response.get("billing").cloned(),
        })
    }
    async fn query(
        &self,
        ns: &str,
        vector: &[f64],
        k: u32,
        filters: Option<&Value>,
        attrs: Option<&IncludeAttributes>,
    ) -> Result<TurbopufferQueryOutcome> {
        let schema = self.existing_schema(ns).await?;
        let field = schema
            .vector_fields()
            .map(|(name, _, _)| name.clone())
            .find(|name| name == "vector")
            .or_else(|| schema.vector_fields().next().map(|(n, _, _)| n.clone()))
            .ok_or_else(|| invalid("namespace has no vector attribute"))?;
        self.ranked_query(ns, &json!([field, "ANN", vector]), k, filters, attrs)
            .await
    }
    async fn ranked_query(
        &self,
        ns: &str,
        rank: &Value,
        k: u32,
        filters: Option<&Value>,
        attrs: Option<&IncludeAttributes>,
    ) -> Result<TurbopufferQueryOutcome> {
        let mut body = json!({"rank_by": rank, "top_k": k.clamp(1, MAX_TOP_K as u32)});
        if let Some(filters) = filters {
            body["filters"] = filters.clone();
        }
        if let Some(attrs) = attrs {
            body["include_attributes"] = attrs.to_turbopuffer_value();
        }
        let response = self.query_body(ns, &body).await?;
        let mut rows = Vec::new();
        for row in response["rows"]
            .as_array()
            .ok_or_else(|| invalid("missing rows"))?
        {
            let mut attributes = row
                .as_object()
                .ok_or_else(|| invalid("invalid row"))?
                .clone();
            let id = attributes
                .remove("id")
                .ok_or_else(|| invalid("missing id"))?;
            let dist = attributes.remove("$dist").and_then(|v| v.as_f64());
            rows.push(QueryResult {
                numeric_id: id.is_number(),
                id: id
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| id.to_string()),
                dist,
                attributes: attributes.into_iter().collect(),
            });
        }
        Ok(TurbopufferQueryOutcome {
            rows,
            billing: response.get("billing").cloned(),
        })
    }
    async fn multi_ranked_query(
        &self,
        ns: &str,
        legs: &[Value],
        rerank: Option<&Value>,
    ) -> Result<Value> {
        let mut body = json!({"queries": legs});
        if let Some(rerank) = rerank {
            body["rerank_by"] = rerank.clone();
        }
        self.query_body(ns, &body).await
    }
    async fn fetch(&self, ns: &str, id: &str) -> Result<Option<DocumentResponse>> {
        Ok(self.fetch_many(ns, &[id.to_owned()]).await?.remove(id))
    }
    async fn fetch_many(
        &self,
        ns: &str,
        ids: &[String],
    ) -> Result<HashMap<String, DocumentResponse>> {
        let mut out = HashMap::new();
        let native_ids = ids
            .iter()
            .map(|id| wire::row_id(&json!(id)))
            .collect::<Result<Vec<_>>>()?;
        for mut doc in self.fetch_raw(ns, &native_ids).await? {
            let Some(object) = doc.as_object_mut() else {
                continue;
            };
            let Some(id) = object
                .remove("id")
                .map(wire::decode_id)
                .and_then(|v| v.as_str().map(str::to_owned))
            else {
                continue;
            };
            object.remove("vector");
            object.remove("vectors");
            out.insert(
                id.clone(),
                DocumentResponse {
                    id,
                    attributes: object.clone().into_iter().collect(),
                },
            );
        }
        Ok(out)
    }
    async fn fetch_vector(&self, ns: &str, id: &str) -> Result<Option<Vec<f64>>> {
        let docs = self.fetch_raw(ns, &[wire::row_id(&json!(id))?]).await?;
        Ok(docs.first().and_then(|doc| {
            doc.get("vector")
                .and_then(|v| serde_json::from_value::<Vec<f64>>(v.clone()).ok())
                .or_else(|| {
                    doc.get("vectors")
                        .and_then(Value::as_array)
                        .and_then(|vectors| vectors.first())
                        .and_then(|first| serde_json::from_value::<Vec<f64>>(first.clone()).ok())
                })
        }))
    }
    async fn scan_page(
        &self,
        ns: &str,
        cursor: Option<&str>,
        page_size: u32,
        filters: Option<&Value>,
        include_attributes: Option<&[String]>,
    ) -> Result<DocumentPage> {
        let mut page = self
            .scan(ns, cursor, page_size, filters, include_attributes)
            .await?;
        for doc in &mut page.documents {
            let id = wire::decode_id(json!(doc.id));
            doc.id = id
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| id.to_string());
        }
        Ok(page)
    }
    /// Luxir commits synchronously, so an ordinary scan is already strong.
    async fn scan_page_strong(
        &self,
        ns: &str,
        cursor: Option<&str>,
        page_size: u32,
        filters: Option<&Value>,
        include_attributes: Option<&[String]>,
    ) -> Result<DocumentPage> {
        self.scan_page(ns, cursor, page_size, filters, include_attributes)
            .await
    }
    async fn facet(
        &self,
        ns: &str,
        filters: Option<&Value>,
        field: &str,
        top: usize,
    ) -> Result<Vec<FieldValueResult>> {
        let schema = self.existing_schema(ns).await?;
        match schema.fields.get(field) {
            Some(FieldKind::Scalar { .. }) => {}
            Some(_) => return Err(unsupported("facet")),
            None => return Ok(Vec::new()),
        }
        let mut request = json!({
            "query": {"all": true},
            "limit": 0,
            "ops": {"facet": {"field_facet": {"field": names::field(field)?, "limit": top.clamp(1, 10_000)}}},
        });
        if let Some(filters) = filters.filter(|f| !f.is_null()) {
            request["filter"] = json!([filter::translate(filters, &schema)?]);
        }
        let response = self.search(ns, request).await?;
        let buckets = response
            .pointer("/ops/facet/buckets")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Ok(buckets
            .into_iter()
            .map(|bucket| FieldValueResult {
                value: match bucket.get("val").unwrap_or(&bucket["value"]) {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                },
                doc_count: bucket["count"].as_u64().unwrap_or(0),
            })
            .collect())
    }
    async fn head_namespace(&self, ns: &str) -> Result<NamespaceMeta> {
        Ok(parse_metadata_body(self.metadata(ns).await?))
    }
    async fn reconcile_change_token(&self, ns: &str) -> Result<Option<String>> {
        let collection = self.stats(ns).await?;
        let shards = collection["shards"].as_array().cloned().unwrap_or_default();
        let token = shards
            .iter()
            .map(|shard| {
                format!(
                    "{}:{}",
                    shard["index"]["update_version"], shard["index"]["commit_time"]
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        Ok(Some(token))
    }
    async fn embedding_profiles(&self, namespace: &str) -> Result<Option<Value>> {
        names::collection(namespace)?;
        self.get_profiles(namespace).await
    }
}

#[cfg(test)]
mod tests;
