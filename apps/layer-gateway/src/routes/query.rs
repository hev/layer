use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::extract::{OriginalUri, Path, State};
use axum::http::{HeaderMap, HeaderValue};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};
use tracing::warn;

use crate::clients::turbopuffer::{TurbopufferError, UPSERTED_AT_ATTR};
use crate::error::AppError;
use crate::history::{
    header_to_string, log_search_history, now_timestamp, tags_from_headers, traceparent_for_query,
    TRACEPARENT_HEADER,
};
use crate::metrics::{DIRECT_PIPELINE_ID, STATUS_OK, STATUS_TPUF_ERROR};
use crate::models::{IncludeAttributes, QueryRequest, QueryResult, SearchHistoryEntry};
use crate::shards::{active_shard_count, scatter_gather_query};

use crate::AppState;

/// Response header that advertises non-fatal request adjustments.
/// Today the only emitted value is `vector_attribute_dropped`, set when a
/// caller listed `vector` in `include_attributes`: the gateway strips it
/// from the response (it never returns vectors) and flips this header so
/// SDK consumers can surface the misuse.
pub const LAYER_WARNING_HEADER: &str = "x-layer-warning";
pub const VECTOR_ATTRIBUTE_DROPPED_WARNING: &str = "vector_attribute_dropped";
pub const LAYER_STABLE_AS_OF_HEADER: &str = "x-layer-stable-as-of";
pub const LAYER_NEXT_CURSOR_HEADER: &str = "x-layer-next-cursor";

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TemporalFilter {
    pub filter: Value,
    pub upper_bound: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct QueryRunConfig {
    pub watermark: Option<u64>,
    pub inject_filter: bool,
    pub temporal_filter: Option<TemporalFilter>,
    pub shard_count: Option<u64>,
    pub allow_cursor: bool,
}

#[derive(Debug)]
pub(crate) struct QueryLegOutput {
    pub request: QueryRequest,
    pub results: Vec<QueryResult>,
    pub next_cursor: Option<String>,
    pub warn_vector_dropped: bool,
}

/// True when the caller explicitly listed `vector` in `include_attributes`.
/// The boolean form (`include_attributes: true`) silently drops the vector
/// without warning — only the explicit-list form triggers the header.
pub fn include_attributes_requests_vector(include: Option<&IncludeAttributes>) -> bool {
    matches!(include, Some(IncludeAttributes::Fields(fields)) if fields.iter().any(|f| f == "vector"))
}

/// POST /v2/namespaces/{namespace}/query
///
/// Vector similarity search. The gateway forces `consistency=eventual`
/// upstream. When the consistency watcher's latest observation for this
/// namespace is `Updating`, the gateway injects an `_hevlayer_upserted_at <= watermark`
/// predicate alongside the caller's filter so the read never sees
/// partially-indexed data. When the index is `Stable` or `Unknown`, the
/// filter is skipped (the index should be caught up — no need to pay for the
/// extra predicate). If turbopuffer 429s the unfiltered attempt, we retry
/// once with the watermark filter forced on.
///
/// The watermark used in the response is reported as `stable_as_of`
/// regardless of whether the request itself was filtered — it tells the
/// caller "up to this moment, the upstream index is known caught up."
pub async fn query(
    State(state): State<Arc<AppState>>,
    Path(namespace): Path<String>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Response, AppError> {
    let started = std::time::Instant::now();
    let disable_cache = body.get("disable_cache").and_then(Value::as_bool) == Some(true);
    // archive:begin
    #[cfg(feature = "archive")]
    {
        if let Some(response) = crate::archive::serve_cold(&state, &namespace, &body).await? {
            return ensure_performance(&state, &namespace, disable_cache, started, response).await;
        }
        crate::archive::hydrate_if_cold(&state, &namespace).await?;
    }
    // archive:end
    let response =
        query_dispatch(Arc::clone(&state), namespace.clone(), uri, headers, body).await?;
    ensure_performance(&state, &namespace, disable_cache, started, response).await
}

/// Make sure a successful JSON query response carries `performance` with
/// `server_total_ms`, `cache_hit_ratio` and `cache_temperature`, keeping any
/// values the store already supplied.
async fn ensure_performance(
    state: &AppState,
    namespace: &str,
    disable_cache: bool,
    started: std::time::Instant,
    response: Response,
) -> Result<Response, AppError> {
    if !response.status().is_success() {
        return Ok(response);
    }
    let tracked = state.cache_debug_state.get(namespace).map(|s| *s);
    let (parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX)
        .await
        .map_err(|error| AppError::Upstream(format!("read query response body: {error}")))?;
    let Ok(mut value) = serde_json::from_slice::<Value>(&bytes) else {
        return Ok(Response::from_parts(parts, Body::from(bytes)));
    };
    let Some(object) = value.as_object_mut() else {
        return Ok(Response::from_parts(parts, Body::from(bytes)));
    };
    let performance = object.entry("performance").or_insert_with(|| json!({}));
    if !performance.is_object() {
        return Ok(Response::from_parts(parts, Body::from(bytes)));
    }
    let performance = performance.as_object_mut().expect("checked object");
    if !performance.contains_key("server_total_ms") {
        performance.insert(
            "server_total_ms".into(),
            json!(started.elapsed().as_millis() as u64),
        );
    }
    let hot = if disable_cache { Some(false) } else { tracked };
    if let Some(hot) = hot {
        if !performance.contains_key("cache_hit_ratio") {
            performance.insert("cache_hit_ratio".into(), json!(if hot { 1.0 } else { 0.0 }));
        }
        if !performance.contains_key("cache_temperature") {
            performance.insert(
                "cache_temperature".into(),
                json!(if hot { "hot" } else { "cold" }),
            );
        }
    }
    let encoded = serde_json::to_vec(&value)
        .map_err(|error| AppError::Upstream(format!("encode query response: {error}")))?;
    let mut parts = parts;
    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    Ok(Response::from_parts(parts, Body::from(encoded)))
}

async fn query_dispatch(
    state: Arc<AppState>,
    namespace: String,
    uri: axum::http::Uri,
    headers: HeaderMap,
    mut body: Value,
) -> Result<Response, AppError> {
    crate::routes::latest_relation::reject_nested(&body)?;
    if body.get("latest_by").is_some() {
        return crate::routes::latest_relation::run(state, namespace, body).await;
    }
    if let Some(spec) = crate::routes::collapse::extract(&mut body)? {
        return crate::routes::collapse::run(state, namespace, uri, headers, body, spec).await;
    }
    query_ungrouped(state, namespace, uri, headers, body).await
}

/// The query path without `collapse`. Collapse reaches it with the widened
/// `top_k` and groups what comes back.
pub(crate) async fn query_ungrouped(
    state: Arc<AppState>,
    namespace: String,
    uri: axum::http::Uri,
    headers: HeaderMap,
    mut body: Value,
) -> Result<Response, AppError> {
    if state.turbopuffer().requires_native_wire(&namespace)
        && matches!(
            crate::routes::hybrid_text::rank_by_operator(&body),
            Some("HybridText" | "Auto")
        )
    {
        // Native-wire adapters need not implement the Postgres hybrid route.
        state
            .turbopuffer()
            .capabilities_for_namespace(&namespace)
            .require(vectorstore_core::capabilities::WireFeature::Hybrid)
            .map_err(|error| {
                AppError::from_store_support_error(
                    error,
                    Some(
                        state
                            .turbopuffer()
                            .capabilities_for_namespace(&namespace)
                            .kind
                            .into(),
                    ),
                    Some("query".into()),
                )
            })?;
    }
    if state.turbopuffer().requires_native_wire(&namespace)
        && !matches!(
            crate::routes::hybrid_text::rank_by_operator(&body),
            Some("HybridText" | "Auto")
        )
    {
        return native_wire_query(state, &namespace, uri.path(), uri.query(), body).await;
    }
    if state.turbopuffer().requires_native_wire(&namespace) {
        fold_limit_alias(&mut body)?;
        if let Some(body) = body.as_object() {
            for key in body.keys() {
                if ![
                    "rank_by",
                    "top_k",
                    "filters",
                    "include_attributes",
                    "include_leg_breakdown",
                ]
                .contains(&key.as_str())
                {
                    // Same rule as the adapter's key allow-list: a key an
                    // inventoried feature owns reports that feature's id.
                    let (feature, detail) =
                        match vectorstore_core::capabilities::WireFeature::for_wire_key(key) {
                            Some(feature) if feature.id() != key => {
                                (feature.id(), format!("wire key: {key}"))
                            }
                            _ => (key.as_str(), String::new()),
                        };
                    return Err(AppError::unsupported_feature(
                        state
                            .turbopuffer()
                            .capabilities_for_namespace(&namespace)
                            .kind,
                        Some(uri.path().into()),
                        feature,
                        detail,
                    ));
                }
            }
        }
    }
    let embed = crate::routes::embed_wire::prepare_query(
        state.as_ref(),
        &namespace,
        &mut body,
        crate::routes::embed_wire::EmbedStore::for_namespace(&state, &namespace),
    )
    .await?;
    if embed.found && embed.passthrough {
        return crate::routes::turbopuffer::passthrough(
            state,
            "POST",
            uri.path(),
            uri.query(),
            Some(body),
        )
        .await;
    }
    if embed.found {
        normalize_autoscaler_query(&mut body);
    }
    let passthrough_uri =
        (!embed.found).then(|| (uri.path().to_string(), uri.query().map(str::to_string)));
    let response = query_prepared(state, namespace, headers, body, passthrough_uri).await?;
    merge_embedding_performance(response, &embed.performance).await
}

/// Fold the documented `limit` alias into `top_k` for a gateway-expanded
/// HybridText/Auto body. Both keys must agree; an object `limit`
/// (per-attribute limit) is not an alias and stays for the key check.
fn fold_limit_alias(body: &mut Value) -> Result<(), AppError> {
    let Some(map) = body.as_object_mut() else {
        return Ok(());
    };
    if map.get("limit").is_none_or(|limit| limit.is_object()) {
        return Ok(());
    }
    let limit = map.remove("limit").unwrap_or(Value::Null);
    match map.get("top_k").filter(|top_k| !top_k.is_null()) {
        Some(top_k) if !limit.is_null() && *top_k != limit => Err(AppError::Validation(
            "limit and top_k conflict; send one".to_string(),
        )),
        Some(_) => Ok(()),
        None if limit.is_null() => Ok(()),
        None => {
            map.insert("top_k".to_string(), limit);
            Ok(())
        }
    }
}

/// Forward a query to a native-wire store. Resolve a single ANN `rank_by`
/// over `["Embed", text]` before forwarding and leave multi-query bodies to
/// the adapter. Consume the SDK's multi-query overload marker here.
pub(crate) async fn native_wire_query(
    state: Arc<AppState>,
    namespace: &str,
    path: &str,
    query: Option<&str>,
    mut body: Value,
) -> Result<Response, AppError> {
    let mut performance = json!({});
    if body.get("queries").is_none() {
        let embed = crate::routes::embed_wire::prepare_query(
            state.as_ref(),
            namespace,
            &mut body,
            crate::routes::embed_wire::EmbedStore::NativeWire,
        )
        .await?;
        performance = embed.performance;
    }
    let query = query.map(|query| {
        query
            .split('&')
            .filter(|param| *param != "stainless_overload=multiQuery")
            .collect::<Vec<_>>()
            .join("&")
    });
    let response = crate::routes::turbopuffer::passthrough(
        state,
        "POST",
        path,
        query.as_deref().filter(|query| !query.is_empty()),
        Some(body),
    )
    .await?;
    merge_embedding_performance(response, &performance).await
}

pub(crate) async fn query_prepared(
    state: Arc<AppState>,
    namespace: String,
    headers: HeaderMap,
    body: Value,
    passthrough_uri: Option<(String, Option<String>)>,
) -> Result<Response, AppError> {
    crate::routes::latest_relation::reject_nested(&body)?;
    if body.get("latest_by").is_some() {
        return crate::routes::latest_relation::run(state, namespace, body).await;
    }
    // Layer-only rank expressions are intercepted ahead of passthrough:
    // `HybridText` (RFC 0022) and `Auto` (RFC 0044) are gateway-expanded
    // spellings inside the upstream `rank_by` vocabulary. Everything else —
    // including native multi-query + `rerank_by` bodies — keeps today's
    // behavior byte-for-byte.
    let layer_operator = crate::routes::hybrid_text::rank_by_operator(&body)
        .filter(|op| *op == "HybridText" || *op == "Auto")
        .map(str::to_string);
    if let Some(op) = layer_operator {
        let map = body
            .as_object()
            .cloned()
            .expect("rank_by_operator only matches JSON objects");
        return match op.as_str() {
            "HybridText" => {
                crate::routes::hybrid_text::hybrid_text_query(state, namespace, headers, map).await
            }
            _ => crate::routes::query_router::auto_query(state, namespace, headers, map).await,
        };
    }
    if state.turbopuffer().requires_native_wire(&namespace) {
        return crate::routes::turbopuffer::passthrough(
            state,
            "POST",
            &format!("/v2/namespaces/{namespace}/query"),
            None,
            Some(body),
        )
        .await;
    }
    if crate::routes::hybrid_text::queries_contain_layer_operator(&body) {
        return Err(AppError::Validation(
            "HybridText/Auto are not valid inside a `queries` body; the expansion is one multi-query deep by construction".to_string(),
        ));
    }

    if is_multi_query_request(&body) && !contains_rerank_by(&body) {
        return crate::routes::multi_query::multi_query(state, namespace, headers, body).await;
    }

    if should_passthrough_query(&body) {
        let (path, query) = passthrough_uri.ok_or_else(|| {
            AppError::Validation(
                "gateway-resolved `Embed` request contains unsupported native query fields"
                    .to_string(),
            )
        })?;
        if native_metadata_order(&body) {
            let response = state
                .turbopuffer()
                .passthrough("POST", &path, query.as_deref(), Some(body))
                .await
                .map_err(|error| AppError::from_turbopuffer(error, "Turbopuffer query failed"))?;
            // Preserve ranked-query errors: origin 4xx/body/content type stay
            // intact, origin 5xx and transport errors remain gateway 502.
            if !(200..300).contains(&response.status) {
                return Err(AppError::from_turbopuffer(
                    TurbopufferError::Response(response),
                    "Turbopuffer query failed",
                ));
            }
            return crate::routes::turbopuffer::passthrough_response(response);
        }
        return crate::routes::turbopuffer::passthrough(
            state,
            "POST",
            &path,
            query.as_deref(),
            Some(body),
        )
        .await;
    }

    let request: QueryRequest = serde_json::from_value(body)
        .map_err(|e| AppError::Validation(format!("invalid query request: {}", e)))?;
    query_hevlayer(state, namespace, headers, request).await
}

pub(crate) fn normalize_autoscaler_query(body: &mut Value) {
    let Some(body) = body.as_object_mut() else {
        return;
    };
    if let Some(limit) = body.remove("limit") {
        body.entry("top_k").or_insert(limit);
    }
    body.remove("consistency");
}

pub(crate) async fn merge_embedding_performance(
    response: Response,
    embedding: &Value,
) -> Result<Response, AppError> {
    if embedding.as_object().is_none_or(serde_json::Map::is_empty) {
        return Ok(response);
    }
    let (parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX)
        .await
        .map_err(|error| AppError::Upstream(format!("read query response body: {error}")))?;
    let mut bytes = bytes.to_vec();
    crate::routes::embed_wire::merge_response_performance(&mut bytes, embedding);
    Ok(Response::from_parts(parts, Body::from(bytes)))
}

fn is_multi_query_request(body: &Value) -> bool {
    body.get("queries").is_some()
}

fn contains_rerank_by(body: &Value) -> bool {
    if body.get("rerank_by").is_some() {
        return true;
    }
    body.get("queries")
        .and_then(Value::as_array)
        .is_some_and(|queries| queries.iter().any(|leg| leg.get("rerank_by").is_some()))
}

async fn query_hevlayer(
    state: Arc<AppState>,
    namespace: String,
    headers: HeaderMap,
    request: QueryRequest,
) -> Result<Response, AppError> {
    let (watermark, inject_filter) = state.query_consistency(&namespace);
    let temporal_filter = temporal_filter(request.as_of, request.between)?;
    let (traceparent, trace_id) = traceparent_for_query(&headers);
    let tags = tags_from_headers(&headers).map_err(AppError::Validation)?;
    let shard_count = active_shard_count(&state, &namespace).await;
    let output = run_query_leg(
        &state,
        &namespace,
        request,
        QueryRunConfig {
            watermark,
            inject_filter,
            temporal_filter,
            shard_count,
            allow_cursor: true,
        },
    )
    .await?;

    let (timestamp, timestamp_nanos) = now_timestamp();
    let top_result_ids = output
        .results
        .iter()
        .take(10)
        .map(|result| result.id.clone())
        .collect();
    let entry = SearchHistoryEntry {
        timestamp,
        timestamp_nanos,
        namespace: namespace.clone(),
        trace_id: Some(trace_id),
        raw_query: header_to_string(&headers, "x-hevlayer-search-query"),
        stable_as_of: watermark,
        query: search_history_query_summary(&output.request),
        top_result_ids,
        tags,
    };
    let aerospike = Arc::clone(&state.aerospike);
    let s3 = Arc::clone(&state.s3);
    tokio::spawn(async move {
        log_search_history(aerospike, s3, entry).await;
    });

    let mut response_headers = HeaderMap::new();
    if let Ok(value) = HeaderValue::from_str(&traceparent) {
        response_headers.insert(TRACEPARENT_HEADER, value);
    }
    insert_optional_u64_header(&mut response_headers, LAYER_STABLE_AS_OF_HEADER, watermark);
    if let Some(next_cursor) = output.next_cursor.as_ref() {
        if let Ok(value) = HeaderValue::from_str(next_cursor) {
            response_headers.insert(LAYER_NEXT_CURSOR_HEADER, value);
        }
    }
    if output.warn_vector_dropped {
        response_headers.insert(
            LAYER_WARNING_HEADER,
            HeaderValue::from_static(VECTOR_ATTRIBUTE_DROPPED_WARNING),
        );
    }

    Ok((response_headers, Json(query_response_body(&output.results))).into_response())
}

pub(crate) async fn run_query_leg(
    state: &AppState,
    namespace: &str,
    request: QueryRequest,
    config: QueryRunConfig,
) -> Result<QueryLegOutput, AppError> {
    let total_start = Instant::now();
    let mut tpuf_seconds = 0.0;
    let has_filter = request.filters.is_some() || config.temporal_filter.is_some();

    let query_vector = resolve_query_vector(state, namespace, &request).await?;
    let mut request = request;
    request.vector = Some(query_vector);

    let warn_vector_dropped =
        include_attributes_requests_vector(request.include_attributes.as_ref());

    if request.cursor.is_some() {
        return Err(AppError::Validation(if config.allow_cursor {
            "query cursor pagination is unavailable: the origin cannot filter on $dist".to_string()
        } else {
            "multi-query legs must not include cursor; pagination is single-query only".to_string()
        }));
    }
    let base_filter = request.filters.clone();
    let first_filter = compose_read_filter(
        base_filter.as_ref(),
        config.temporal_filter.as_ref(),
        config.inject_filter.then_some(config.watermark).flatten(),
    );

    let tpuf_start = Instant::now();
    let first = query_turbopuffer(
        state,
        namespace,
        &request,
        first_filter.as_ref(),
        config.shard_count,
    )
    .await;
    tpuf_seconds += tpuf_start.elapsed().as_secs_f64();

    let results = match first {
        Ok(rows) => rows,
        Err(error) if error.is_rate_limited() && !config.inject_filter => {
            warn!(
                namespace = %namespace,
                %error,
                "turbopuffer 429 on unfiltered query; retrying with watermark filter",
            );
            let retry_filter = compose_read_filter(
                base_filter.as_ref(),
                config.temporal_filter.as_ref(),
                config.watermark,
            );
            let tpuf_start = Instant::now();
            let retry = query_turbopuffer(
                state,
                namespace,
                &request,
                retry_filter.as_ref(),
                config.shard_count,
            )
            .await;
            tpuf_seconds += tpuf_start.elapsed().as_secs_f64();
            match retry {
                Ok(rows) => rows,
                Err(e) => {
                    state.metrics.observe_query(
                        DIRECT_PIPELINE_ID,
                        namespace,
                        STATUS_TPUF_ERROR,
                        total_start.elapsed().as_secs_f64(),
                        tpuf_seconds,
                        has_filter,
                        true,
                    );
                    if AppError::is_store_support_error(&e) {
                        return Err(AppError::from_store_support_error(
                            e,
                            Some(
                                state
                                    .turbopuffer()
                                    .capabilities_for_namespace(namespace)
                                    .kind
                                    .to_owned(),
                            ),
                            Some("queryNamespace".to_string()),
                        ));
                    }
                    return Err(AppError::from_turbopuffer(
                        e,
                        "Turbopuffer query failed (retry)",
                    ));
                }
            }
        }
        Err(e) => {
            state.metrics.observe_query(
                DIRECT_PIPELINE_ID,
                namespace,
                STATUS_TPUF_ERROR,
                total_start.elapsed().as_secs_f64(),
                tpuf_seconds,
                has_filter,
                true,
            );
            if AppError::is_store_support_error(&e) {
                return Err(AppError::from_store_support_error(
                    e,
                    Some(
                        state
                            .turbopuffer()
                            .capabilities_for_namespace(namespace)
                            .kind
                            .to_owned(),
                    ),
                    Some("queryNamespace".to_string()),
                ));
            }
            return Err(AppError::from_turbopuffer(e, "Turbopuffer query failed"));
        }
    };

    // Zero-cost when `LAYER_RECALL_SAMPLE_RATE` is 0; otherwise one atomic
    // plus a non-blocking `try_send` for sampled queries. Sharded namespaces
    // and `rank_by` queries have no single exact scan to compare against.
    if config.shard_count.is_none() && request.rank_by.is_none() {
        if let Some(vector) = request.vector.as_deref() {
            let top_k = request.top_k as usize;
            state.recall.maybe_sample(
                namespace,
                vector,
                top_k,
                || {
                    // Verify against the stable cut so writes landing after
                    // the live query do not read as lost recall.
                    compose_read_filter(
                        base_filter.as_ref(),
                        config.temporal_filter.as_ref(),
                        config.watermark,
                    )
                },
                || results.iter().take(top_k).map(|r| r.id.clone()).collect(),
            );
        }
    }

    state.metrics.observe_query(
        DIRECT_PIPELINE_ID,
        namespace,
        STATUS_OK,
        total_start.elapsed().as_secs_f64(),
        tpuf_seconds,
        has_filter,
        true,
    );

    let mut results = results;
    // The origin owns rank_by ordering, including ties. Shard fan-out merges
    // its ANN results before returning here; there is no cache/origin row mix.
    let top_k = request.top_k as usize;
    if results.len() > top_k {
        results.truncate(top_k);
    }

    // The old $dist/id band cannot be applied by Turbopuffer, even for ANN.
    // Do not advertise a continuation that the origin cannot execute.
    let next_cursor = None;

    Ok(QueryLegOutput {
        request,
        results,
        next_cursor,
        warn_vector_dropped,
    })
}

pub(crate) fn query_response_body(results: &[QueryResult]) -> Value {
    json!({ "rows": query_results_to_rows(results) })
}

pub(crate) fn query_results_to_rows(results: &[QueryResult]) -> Vec<Value> {
    results
        .iter()
        .map(|result| {
            let mut row = serde_json::Map::new();
            row.insert("id".to_string(), result.wire_id());
            if let Some(dist) = result.dist {
                row.insert("$dist".to_string(), Value::from(dist));
            }
            for (key, value) in &result.attributes {
                row.insert(key.clone(), value.clone());
            }
            Value::Object(row)
        })
        .collect()
}

pub(crate) fn insert_optional_u64_header(headers: &mut HeaderMap, name: &str, value: Option<u64>) {
    if let Some(value) = value {
        if let Ok(header_value) = HeaderValue::from_str(&value.to_string()) {
            if let Ok(header_name) = axum::http::header::HeaderName::from_bytes(name.as_bytes()) {
                headers.insert(header_name, header_value);
            }
        }
    }
}

/// Resolve the vector the gateway will forward to Turbopuffer. Validates
/// the spec's exactly-one-of contract on `vector` / `nearest_to_id` (422 on
/// both/neither, or an empty `nearest_to_id`) and runs the search-by-id
/// pull-through for every id, then averages the resolved vectors into a
/// single centroid. 404 if any id has no vector in either layer.
pub(crate) async fn resolve_query_vector(
    state: &AppState,
    namespace: &str,
    request: &QueryRequest,
) -> Result<Vec<f64>, AppError> {
    if request.rank_by.is_some() {
        if request.vector.is_some() || request.nearest_to_id.is_some() {
            return Err(AppError::Validation(
                "`rank_by` is mutually exclusive with `vector` and `nearest_to_id`".to_string(),
            ));
        }
        return Ok(Vec::new());
    }

    match (request.vector.as_ref(), request.nearest_to_id.as_deref()) {
        (Some(_), Some(_)) => Err(AppError::Validation(
            "query request must specify exactly one of `vector` or `nearest_to_id`, not both"
                .to_string(),
        )),
        (None, None) => Err(AppError::Validation(
            "query request must specify either `vector` or `nearest_to_id`".to_string(),
        )),
        (Some(vector), None) => {
            if vector.is_empty() {
                return Err(AppError::Validation(
                    "query `vector` must not be empty".to_string(),
                ));
            }
            Ok(vector.clone())
        }
        (None, Some(ids)) => {
            if ids.is_empty() {
                return Err(AppError::Validation(
                    "query `nearest_to_id` must not be empty".to_string(),
                ));
            }

            // Resolve every seed before pooling so a single miss fails the
            // whole query with a 404 naming the gaps, rather than silently
            // ranking against a partial centroid.
            let mut vectors = Vec::with_capacity(ids.len());
            let mut missing = Vec::new();
            for id in ids {
                match resolve_vector_for_id(state, namespace, id).await? {
                    Some(v) => vectors.push(v),
                    None => missing.push(id.as_str()),
                }
            }
            if !missing.is_empty() {
                return Err(AppError::NotFound(format!(
                    "no stored vector found for nearest_to_id {:?} in namespace '{}'",
                    missing, namespace
                )));
            }

            centroid(&vectors)
        }
    }
}

/// Pull-through resolution for one document's stored vector: Aerospike
/// first, Turbopuffer + best-effort cache backfill on miss. `Ok(None)` means
/// neither layer has a vector for the id (the caller turns that into a 404).
/// Cache errors are non-fatal — we degrade to Turbopuffer like the fetch
/// routes do.
async fn resolve_vector_for_id(
    state: &AppState,
    namespace: &str,
    id: &str,
) -> Result<Option<Vec<f64>>, AppError> {
    match state.aerospike.get_vector(namespace, id).await {
        Ok(Some(v)) => return Ok(Some(v)),
        Ok(None) => {}
        Err(e) => warn!(
            namespace = %namespace,
            id = %id,
            error = %e,
            "Aerospike vector lookup failed; falling over to turbopuffer"
        ),
    }

    let vector = state
        .turbopuffer()
        .fetch_vector(namespace, id)
        .await
        .map_err(|e| AppError::Upstream(format!("Turbopuffer vector fetch failed: {}", e)))?;
    let Some(vector) = vector else {
        return Ok(None);
    };

    // Backfill the cache so the next search-by-id avoids the round trip.
    // Best-effort — a backfill failure does not fail the query.
    if let Err(e) = state.aerospike.put_vector(namespace, id, &vector).await {
        warn!(
            namespace = %namespace,
            id = %id,
            error = %e,
            "Aerospike vector backfill failed (best-effort)"
        );
    }

    Ok(Some(vector))
}

/// Component-wise mean of one or more equal-length vectors — the centroid the
/// gateway ranks against for a `nearest_to_id` query. Each seed contributes
/// equally (weight `1/n`). Returns a Validation error if the inputs disagree
/// on dimensionality; within a namespace they never should, so this only
/// trips on a malformed stored row that would otherwise truncate silently.
fn centroid(vectors: &[Vec<f64>]) -> Result<Vec<f64>, AppError> {
    let dim = vectors[0].len();
    let mut sum = vec![0.0_f64; dim];
    for v in vectors {
        if v.len() != dim {
            return Err(AppError::Validation(format!(
                "nearest_to_id vectors disagree on dimensionality: expected {}, found {}",
                dim,
                v.len()
            )));
        }
        for (acc, x) in sum.iter_mut().zip(v.iter()) {
            *acc += x;
        }
    }
    let n = vectors.len() as f64;
    for acc in sum.iter_mut() {
        *acc /= n;
    }
    Ok(sum)
}

fn native_metadata_order(body: &Value) -> bool {
    let Some(obj) = body.as_object() else {
        return false;
    };
    // Metadata ordering is native wire, even with top_k. Routing it through
    // QueryRequest drops the caller's consistency and can inject a watermark,
    // while Count already passes through. A census must use the same contract.
    obj.get("rank_by")
        .and_then(Value::as_array)
        .is_some_and(|rank| {
            rank.len() == 2
                && rank[0].is_string()
                && matches!(rank[1].as_str(), Some("asc" | "desc"))
        })
        && !["as_of", "between", "cursor", "vector", "nearest_to_id"]
            .iter()
            .any(|field| obj.contains_key(*field))
}

fn should_passthrough_query(body: &Value) -> bool {
    let Some(obj) = body.as_object() else {
        return false;
    };
    native_metadata_order(body)
        || (obj.contains_key("rank_by") && !obj.contains_key("top_k"))
        || obj.contains_key("queries")
        || obj.contains_key("aggregate_by")
        || obj.contains_key("group_by")
        || obj.contains_key("limit")
        || obj.contains_key("exclude_attributes")
        || obj.contains_key("distance_metric")
        || obj.contains_key("vector_encoding")
}

async fn query_turbopuffer(
    state: &AppState,
    namespace: &str,
    request: &QueryRequest,
    filters: Option<&Value>,
    shard_count: Option<u64>,
) -> Result<Vec<QueryResult>, TurbopufferError> {
    if let Some(rank_by) = request.rank_by.as_ref() {
        if shard_count.is_some() {
            return Err(TurbopufferError::Other(
                "rank_by queries do not support shard scatter/gather".to_string(),
            ));
        }
        return state
            .turbopuffer()
            .ranked_query(
                namespace,
                rank_by,
                request.top_k,
                filters,
                request.include_attributes.as_ref(),
            )
            .await
            .map(|outcome| outcome.rows);
    }

    // `resolve_query_vector` populates this field before we get here.
    let vector = request
        .vector
        .as_deref()
        .expect("query vector must be resolved before calling query_turbopuffer");

    if let Some(shard_count) = shard_count {
        return scatter_gather_query(
            state.turbopuffer(),
            namespace,
            shard_count,
            vector,
            request.top_k,
            filters,
            request.include_attributes.as_ref(),
        )
        .await;
    }

    state
        .turbopuffer()
        .query(
            namespace,
            vector,
            request.top_k,
            filters,
            request.include_attributes.as_ref(),
        )
        .await
        .map(|outcome| outcome.rows)
}

fn search_history_query_summary(request: &QueryRequest) -> Value {
    json!({
        "vector_len": request.vector.as_ref().map(|v| v.len()).unwrap_or(0),
        "nearest_to_id": request.nearest_to_id.clone(),
        "top_k": request.top_k,
        "filters": request.filters.clone(),
        "as_of": request.as_of,
        "between": request.between,
        "include_attributes": request
            .include_attributes
            .as_ref()
            .map(|include| include.to_turbopuffer_value()),
    })
}

/// AND two optional filters into one.
pub(crate) fn combine_optional(a: Option<&Value>, b: Option<&Value>) -> Option<Value> {
    match (a, b) {
        (Some(a), Some(b)) => Some(json!(["And", [a.clone(), b.clone()]])),
        (Some(v), None) | (None, Some(v)) => Some(v.clone()),
        (None, None) => None,
    }
}

pub(crate) fn temporal_filter(
    as_of: Option<u64>,
    between: Option<[u64; 2]>,
) -> Result<Option<TemporalFilter>, AppError> {
    match (as_of, between) {
        (Some(_), Some(_)) => Err(AppError::Validation(
            "`as_of` and `between` are mutually exclusive".to_string(),
        )),
        (Some(ts), None) => Ok(Some(TemporalFilter {
            filter: json!([UPSERTED_AT_ATTR, "Lte", ts]),
            upper_bound: ts,
        })),
        (None, Some([lo, hi])) => {
            if lo >= hi {
                return Err(AppError::Validation(
                    "`between` must be [lo, hi] with lo < hi".to_string(),
                ));
            }
            Ok(Some(TemporalFilter {
                filter: json!([
                    "And",
                    [[UPSERTED_AT_ATTR, "Gt", lo], [UPSERTED_AT_ATTR, "Lte", hi]]
                ]),
                upper_bound: hi,
            }))
        }
        (None, None) => Ok(None),
    }
}

pub(crate) fn temporal_filter_from_body(body: &Value) -> Result<Option<TemporalFilter>, AppError> {
    let as_of = match body.get("as_of") {
        Some(Value::Null) | None => None,
        Some(value) => Some(value.as_u64().ok_or_else(|| {
            AppError::Validation("`as_of` must be an epoch-ms integer".to_string())
        })?),
    };
    let between = match body.get("between") {
        Some(Value::Null) | None => None,
        Some(Value::Array(values)) if values.len() == 2 => {
            let lo = values[0].as_u64().ok_or_else(|| {
                AppError::Validation("`between[0]` must be an epoch-ms integer".to_string())
            })?;
            let hi = values[1].as_u64().ok_or_else(|| {
                AppError::Validation("`between[1]` must be an epoch-ms integer".to_string())
            })?;
            Some([lo, hi])
        }
        Some(_) => {
            return Err(AppError::Validation(
                "`between` must be a two-element epoch-ms array".to_string(),
            ))
        }
    };
    temporal_filter(as_of, between)
}

pub(crate) fn compose_read_filter(
    user: Option<&Value>,
    temporal: Option<&TemporalFilter>,
    watermark: Option<u64>,
) -> Option<Value> {
    let temporal = temporal.map(|cut| &cut.filter);
    let scoped = combine_optional(user, temporal);
    combined_filter(scoped.as_ref(), watermark)
}

/// Combine the caller's filter with the consistency watermark filter.
///
/// Shape matches `scan_page`'s cursor combiner: a 2-element `And` whose second
/// element is a list of children. Returns `None` if neither side contributes.
pub(crate) fn combined_filter(user: Option<&Value>, watermark: Option<u64>) -> Option<Value> {
    let watermark_filter = watermark.map(|ts| json!([UPSERTED_AT_ATTR, "Lte", ts]));
    match (user, watermark_filter) {
        (Some(u), Some(w)) => Some(json!(["And", [u.clone(), w]])),
        (Some(u), None) => Some(u.clone()),
        (None, Some(w)) => Some(w),
        (None, None) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limit_alias_folds_into_top_k_for_routed_bodies() {
        let mut body = json!({"rank_by": ["t", "Auto", "q"], "limit": 7});
        fold_limit_alias(&mut body).unwrap();
        assert_eq!(body["top_k"], 7);
        assert!(body.get("limit").is_none());

        let mut same = json!({"limit": 7, "top_k": 7});
        fold_limit_alias(&mut same).unwrap();
        assert_eq!(same, json!({"top_k": 7}));

        let mut conflict = json!({"limit": 7, "top_k": 8});
        assert!(fold_limit_alias(&mut conflict).is_err());

        let mut per = json!({"limit": {"per": {"attributes": ["a"], "limit": 1}, "total": 2}});
        fold_limit_alias(&mut per).unwrap();
        assert!(per.get("limit").is_some() && per.get("top_k").is_none());
    }

    #[test]
    fn metadata_order_passthrough_keeps_layer_temporal_requests_typed() {
        for direction in ["asc", "desc"] {
            let native = json!({"rank_by": ["id", direction], "top_k": 1000,
                                "consistency": {"level": "strong"}});
            assert!(should_passthrough_query(&native));
            for (field, value) in [
                ("as_of", json!(123)),
                ("between", json!([1, 123])),
                ("cursor", json!("old-cursor")),
                ("vector", json!([1.0])),
                ("nearest_to_id", json!(["a"])),
            ] {
                let mut layered = native.clone();
                layered[field] = value;
                assert!(!should_passthrough_query(&layered));
            }
        }
        assert!(!should_passthrough_query(
            &json!({"rank_by": ["vector", "ANN", [1.0]], "top_k": 10})
        ));
    }

    #[test]
    fn no_filter_no_watermark_yields_none() {
        assert!(combined_filter(None, None).is_none());
    }

    #[test]
    fn watermark_only_returns_lte_predicate() {
        let got = combined_filter(None, Some(1000)).unwrap();
        assert_eq!(got, json!([UPSERTED_AT_ATTR, "Lte", 1000]));
    }

    #[test]
    fn temporal_as_of_returns_lte_predicate() {
        let got = temporal_filter(Some(1000), None).unwrap().unwrap();
        assert_eq!(got.upper_bound, 1000);
        assert_eq!(got.filter, json!([UPSERTED_AT_ATTR, "Lte", 1000]));
    }

    #[test]
    fn temporal_between_returns_open_closed_window() {
        let got = temporal_filter(None, Some([1000, 2000])).unwrap().unwrap();
        assert_eq!(got.upper_bound, 2000);
        assert_eq!(
            got.filter,
            json!([
                "And",
                [
                    [UPSERTED_AT_ATTR, "Gt", 1000],
                    [UPSERTED_AT_ATTR, "Lte", 2000]
                ]
            ])
        );
    }

    #[test]
    fn temporal_rejects_ambiguous_or_empty_windows() {
        assert!(temporal_filter(Some(1000), Some([1000, 2000])).is_err());
        assert!(temporal_filter(None, Some([2000, 2000])).is_err());
        assert!(temporal_filter(None, Some([3000, 2000])).is_err());
    }

    #[test]
    fn compose_read_filter_conjoins_user_temporal_and_watermark() {
        let user = json!(["color", "Eq", "red"]);
        let temporal = temporal_filter(None, Some([1000, 2000])).unwrap().unwrap();
        let got = compose_read_filter(Some(&user), Some(&temporal), Some(1500)).unwrap();
        assert_eq!(
            got,
            json!([
                "And",
                [
                    [
                        "And",
                        [
                            ["color", "Eq", "red"],
                            [
                                "And",
                                [
                                    [UPSERTED_AT_ATTR, "Gt", 1000],
                                    [UPSERTED_AT_ATTR, "Lte", 2000]
                                ]
                            ]
                        ]
                    ],
                    [UPSERTED_AT_ATTR, "Lte", 1500]
                ]
            ])
        );
    }

    #[test]
    fn user_only_passes_through() {
        let user = json!(["color", "Eq", "red"]);
        assert_eq!(combined_filter(Some(&user), None).unwrap(), user);
    }

    #[test]
    fn combine_optional_ands_when_both_present() {
        let a = json!(["color", "Eq", "red"]);
        let b = json!(["$dist", "Gt", 0.5]);
        assert_eq!(
            combine_optional(Some(&a), Some(&b)).unwrap(),
            json!(["And", [a, b]])
        );
    }

    #[test]
    fn combine_optional_passes_through_single_side() {
        let a = json!(["color", "Eq", "red"]);
        assert_eq!(combine_optional(Some(&a), None).unwrap(), a);
        assert_eq!(combine_optional(None, Some(&a)).unwrap(), a);
        assert!(combine_optional(None, None).is_none());
    }

    #[test]
    fn centroid_of_one_is_identity() {
        let v = vec![1.0, 2.0, 3.0];
        assert_eq!(centroid(std::slice::from_ref(&v)).unwrap(), v);
    }

    #[test]
    fn centroid_averages_component_wise() {
        let got = centroid(&[vec![0.0, 2.0, 4.0], vec![2.0, 0.0, 8.0]]).unwrap();
        assert_eq!(got, vec![1.0, 1.0, 6.0]);
    }

    #[test]
    fn centroid_rejects_mismatched_dims() {
        let err = centroid(&[vec![1.0, 2.0], vec![3.0]]).unwrap_err();
        assert!(matches!(err, AppError::Validation(_)));
    }

    #[test]
    fn ands_user_filter_with_watermark() {
        let user = json!(["color", "Eq", "red"]);
        let got = combined_filter(Some(&user), Some(2500)).unwrap();
        assert_eq!(
            got,
            json!([
                "And",
                [["color", "Eq", "red"], [UPSERTED_AT_ATTR, "Lte", 2500]]
            ])
        );
    }
}
