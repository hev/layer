use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use axum::body::{Body, Bytes};
use axum::extract::{OriginalUri, Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use serde_json::{Map, Value};
use tracing::warn;

use crate::auth::CallerGrant;
use crate::clients::turbopuffer::{
    PatchDoc, TurbopufferPassthroughResponse, UpsertDoc, UPSERTED_AT_ATTR, WRITE_REVISION_ATTR,
};
use crate::consistency::now_ms;
use crate::error::AppError;
use crate::metrics::{DIRECT_PIPELINE_ID, STATUS_OK, STATUS_TPUF_ERROR};
use crate::models::StatusResponse;
use crate::shards::{read_namespace_marker, shard_for_id, SHARD_ATTR};
use vectorstore_core::capabilities::{Support, WireFeature};

use crate::AppState;

#[derive(Debug, Clone)]
struct UpsertEffect {
    id: String,
    numeric_id: Option<serde_json::Number>,
    attributes: HashMap<String, Value>,
    vector: Option<Vec<f64>>,
    vectors: Option<Vec<Vec<f64>>>,
}

#[derive(Debug, Clone)]
struct PatchEffect {
    id: String,
    attributes: HashMap<String, Value>,
}

#[derive(Debug, Default)]
struct NativeWritePlan {
    upserts: Vec<UpsertEffect>,
    patches: Vec<PatchEffect>,
    deletes: Vec<String>,
    filter_delete: Option<Value>,
    filter_patch_attrs: Option<HashMap<String, Value>>,
    has_filter_delete: bool,
    has_filter_patch: bool,
    has_condition: bool,
    distance_metric: Option<Value>,
}

impl NativeWritePlan {
    fn is_managed(&self) -> bool {
        !self.upserts.is_empty()
            || !self.patches.is_empty()
            || !self.deletes.is_empty()
            || self.has_filter_delete
            || self.has_filter_patch
    }

    fn response_driven(&self) -> bool {
        self.has_condition || self.has_filter_delete || self.has_filter_patch
    }

    fn portable_without_affected_ids(&self) -> bool {
        !self.has_condition
            && self.has_filter_delete
            && !self.has_filter_patch
            && self.upserts.is_empty()
            && self.patches.is_empty()
            && self.deletes.is_empty()
    }

    fn metric_batch_size(&self) -> usize {
        self.upserts.len()
            + self.patches.len()
            + usize::from(self.has_filter_patch)
            + usize::from(self.has_filter_delete)
    }
}

#[derive(Debug, Default)]
struct AffectedIds {
    upserted: HashSet<String>,
    patched: HashSet<String>,
    deleted: HashSet<String>,
}

/// The attributes a patch-only write sets: a body of `patch_columns` and/or
/// `patch_rows` (plus `distance_metric`) and nothing else. Any other write
/// returns `None`, and the write path observes as for a full write.
#[cfg_attr(not(feature = "pro"), allow(dead_code))]
fn patch_only_attributes(body: &Value) -> Option<HashSet<String>> {
    let object = body.as_object()?;
    if object.keys().any(|key| {
        !matches!(
            key.as_str(),
            "patch_columns" | "patch_rows" | "distance_metric"
        )
    }) {
        return None;
    }
    let mut attributes = HashSet::new();
    if let Some(columns) = object.get("patch_columns") {
        attributes.extend(columns.as_object()?.keys().cloned());
    }
    if let Some(rows) = object.get("patch_rows") {
        for row in rows.as_array()? {
            attributes.extend(row.as_object()?.keys().cloned());
        }
    }
    attributes.remove("id");
    (!attributes.is_empty()).then_some(attributes)
}

fn named_write_ids(body: &Value) -> Vec<String> {
    let mut ids = Vec::new();
    for key in ["upsert_rows", "patch_rows"] {
        if let Some(rows) = body.get(key).and_then(Value::as_array) {
            ids.extend(
                rows.iter()
                    .filter_map(|row| row.get("id").and_then(Value::as_str))
                    .map(str::to_owned),
            );
        }
    }
    for key in ["upsert_columns", "patch_columns"] {
        if let Some(values) = body
            .get(key)
            .and_then(|c| c.get("id"))
            .and_then(Value::as_array)
        {
            ids.extend(values.iter().filter_map(Value::as_str).map(str::to_owned));
        }
    }
    ids.sort();
    ids.dedup();
    ids
}

/// Says WHY the store refused a write, so a throttling or failing store can be told apart
/// (rate limit, unindexed-data backpressure, overload, timeout, a request the store thinks
/// is too large, an attribute conflict) without logging any rows. Only the store's own
/// error text for 429, 5xx and request-size/conflict statuses (400, 409, 413, 422), capped
/// at 160 characters with control characters removed, plus the row count of the request and
/// how long the store took. Sampled to a few lines a minute so a burst cannot flood the log.
fn log_store_pushback(
    namespace: &str,
    status: StatusCode,
    body: &[u8],
    rows: usize,
    request_bytes: usize,
    store_seconds: f64,
) {
    use std::sync::Mutex;
    static WINDOW: Mutex<Option<(Instant, u32)>> = Mutex::new(None);
    let worth_logging = status == StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
        || matches!(status.as_u16(), 400 | 409 | 413 | 422);
    if !worth_logging {
        return;
    }
    {
        let mut window = WINDOW.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        match window.as_mut() {
            Some((start, count)) if now.duration_since(*start).as_secs() < 60 => {
                if *count >= 5 {
                    return;
                }
                *count += 1;
            }
            _ => *window = Some((now, 1)),
        }
    }
    let (class, message) = describe_store_error(body);
    warn!(
        namespace,
        status = status.as_u16(),
        class,
        message = %message,
        rows,
        request_bytes,
        store_seconds = format!("{store_seconds:.2}"),
        "store refused a namespace write"
    );
}

fn describe_store_error(body: &[u8]) -> (&'static str, String) {
    let text = String::from_utf8_lossy(body);
    let extracted = serde_json::from_str::<Value>(&text).ok().and_then(|json| {
        json["error"]
            .as_str()
            .or_else(|| json["error"]["message"].as_str())
            .or_else(|| json["message"].as_str())
            .map(str::to_owned)
    });
    let message: String = extracted
        .unwrap_or_else(|| text.into_owned())
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(160)
        .collect();
    let lower = message.to_lowercase();
    let class = if lower.contains("unindexed")
        || lower.contains("backpressure")
        || lower.contains("wal")
    {
        "backpressure"
    } else if lower.contains("too large") || lower.contains("exceeds") || lower.contains("max size")
    {
        "too_large"
    } else if lower.contains("rate") || lower.contains("too many") || lower.contains("throttl") {
        "rate_limit"
    } else if lower.contains("overload") || lower.contains("capacity") || lower.contains("busy") {
        "overloaded"
    } else if lower.contains("timeout") || lower.contains("timed out") {
        "timeout"
    } else if lower.contains("schema") || lower.contains("attribute") || lower.contains("type") {
        "schema"
    } else if message.is_empty() {
        "empty"
    } else {
        "other"
    };
    (class, message)
}

/// Records how one namespace write spent the namespace write mutex.
struct WriteLockPhases {
    metrics: Arc<crate::metrics::LayerMetrics>,
    namespace: String,
    wait: f64,
    held: Instant,
    prewrite: Option<f64>,
}

impl Drop for WriteLockPhases {
    fn drop(&mut self) {
        self.metrics.observe_write_lock(
            &self.namespace,
            self.wait,
            self.held.elapsed().as_secs_f64(),
            self.prewrite,
        );
    }
}

/// POST /v2/namespaces/{namespace}
///
/// Shared entry point for native Turbopuffer write bodies. The
/// gateway enriches row-producing native shapes in place, applies Layer cache
/// and UDF side effects, and returns the upstream Turbopuffer response body.
pub async fn upsert_or_delete(
    State(state): State<Arc<AppState>>,
    Path(namespace): Path<String>,
    OriginalUri(uri): OriginalUri,
    grant: Option<Extension<CallerGrant>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Response, AppError> {
    // Held until this handler returns, so it bounds the whole write.
    let _write_permit = state.write_admission.try_admit()?;
    #[cfg(feature = "cdc-capture")]
    if let Some(binding) = state
        .cdc_capture
        .as_ref()
        .and_then(|r| r.observation(&namespace))
    {
        return binding
            .write(Arc::clone(&state), &namespace, &uri, &headers, body)
            .await;
    }
    #[cfg(feature = "cdc-capture")]
    if let Some(runtime) = state
        .cdc_capture
        .as_ref()
        .filter(|r| r.captures(&namespace))
    {
        if state.write_trigger.is_some() || state.shard_count != 1 {
            return Ok((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({"error":{"code":"cdc_writer_configuration_unsupported"}})),
            )
                .into_response());
        }
        return Ok(runtime
            .write(
                &namespace,
                grant.as_ref().map(|Extension(g)| g),
                &headers,
                body,
            )
            .await);
    }
    let respond_async = crate::routes::branch::wants_respond_async(&headers);
    Box::pin(write_namespace(
        state,
        namespace,
        uri,
        grant,
        body,
        false,
        respond_async,
    ))
    .await
}

/// Pipeline rows are already staged by the gateway and may carry parent metadata.
/// Only internal callers can enable this; the public route always passes false.
pub(crate) async fn write_namespace(
    state: Arc<AppState>,
    namespace: String,
    uri: axum::http::Uri,
    grant: Option<Extension<CallerGrant>>,
    body: Value,
    staged_rows: bool,
    respond_async: bool,
) -> Result<Response, AppError> {
    let mut lock = lock_namespace(&state, &namespace).await;
    write_locked(
        &mut lock,
        state,
        uri,
        grant,
        body,
        staged_rows,
        respond_async,
    )
    .await
}

pub(super) struct NamespaceWrite {
    phases: WriteLockPhases,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

pub(super) async fn lock_namespace(state: &AppState, namespace: &str) -> NamespaceWrite {
    let reconcile_lock = state
        .reconcile_locks
        .entry(namespace.to_owned())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone();
    let waiting = Instant::now();
    let _reconcile_guard = reconcile_lock.lock_owned().await;
    // Dropped before the mutex guard: records wait, hold and the pre-write phase
    // whichever way the write returns.
    let phases = WriteLockPhases {
        metrics: Arc::clone(&state.metrics),
        namespace: namespace.to_owned(),
        wait: waiting.elapsed().as_secs_f64(),
        held: Instant::now(),
        prewrite: None,
    };

    NamespaceWrite {
        phases,
        _guard: _reconcile_guard,
    }
}

pub(super) async fn write_locked(
    lock: &mut NamespaceWrite,
    state: Arc<AppState>,
    uri: axum::http::Uri,
    grant: Option<Extension<CallerGrant>>,
    mut body: Value,
    staged_rows: bool,
    respond_async: bool,
) -> Result<Response, AppError> {
    let namespace = lock.phases.namespace.clone();
    let phases = &mut lock.phases;
    #[cfg(feature = "cdc-capture")]
    if state
        .cdc_capture
        .as_ref()
        .is_some_and(|r| r.captures(&namespace))
    {
        return Ok((
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error":{"code":"cdc_internal_write_fenced"}})),
        )
            .into_response());
    }
    state.refuse_captured_write(&namespace)?;
    if body.get("_hevlayer").is_some() {
        return Err(crate::routes::record_versions::unsupported(
            &state, &namespace,
        ));
    }
    // Branch and copy bodies are classified before anything can rewrite
    // them, and forwarded byte-for-byte on their own path (RFC 0124).
    if let Some(classified) = crate::routes::branch::classify(&body) {
        return Box::pin(crate::routes::branch::branch_or_copy(
            state,
            &namespace,
            &uri,
            grant.as_ref().map(|Extension(grant)| grant),
            classified,
            body,
            respond_async,
        ))
        .await;
    }
    let source_ids = named_write_ids(&body);
    // A patch tells the write path which attributes it sets, so Functions it
    // cannot concern make it read nothing. Staged pipeline writes may expand.
    #[cfg(feature = "pro")]
    let patch_attributes = (!staged_rows)
        .then(|| patch_only_attributes(&body))
        .flatten();
    let _function_guard = if let Some(trigger) = state.write_trigger.as_ref() {
        #[cfg(feature = "pro")]
        let guard = crate::routes::udf::scope_write_patch(
            patch_attributes.clone(),
            trigger.prepare_write(Arc::clone(&state), &namespace, &source_ids),
        )
        .await?;
        #[cfg(not(feature = "pro"))]
        let guard = trigger
            .prepare_write(Arc::clone(&state), &namespace, &source_ids)
            .await?;
        Some(guard)
    } else {
        None
    };
    let work = crate::run_guarded_write(_function_guard.as_deref(), async {
        #[cfg(feature = "pro")]
        let page_patch = staged_rows && body.get("patch_rows").is_some();
        #[cfg(not(feature = "pro"))]
        let page_patch = false;
        #[cfg(feature = "pro")]
        if page_patch
            && !crate::routes::pipeline::expand_page_patch(&state, &namespace, &mut body).await?
        {
            return Ok((
                StatusCode::OK,
                axum::Json(serde_json::json!({"rows_affected":0,"rows_patched":0})),
            )
                .into_response());
        }

        // Gateway-level condition evaluation for native-wire stores that
        // lack native conditional write support. Runs under the reconcile
        // lock so the fetch-evaluate-write is serialized.
        if body.as_object().is_some_and(has_write_condition)
            && state.turbopuffer().requires_native_wire(&namespace)
            && state
                .turbopuffer()
                .capabilities_for_namespace(&namespace)
                .get(WireFeature::ConditionalWrites)
                .support
                == Support::Unsupported
        {
            evaluate_gateway_conditions(&state, &namespace, &mut body).await?;
        }

        if state.turbopuffer().requires_native_wire(&namespace) {
            // archive:begin
            #[cfg(feature = "archive")]
            let live_archive = match state.archive.as_ref() {
                Some(archive) => {
                    if let Some((target, engine)) = archive.live_engine(&namespace) {
                        archive.hydrate_locked(&namespace, &target, &engine).await?;
                        Some(archive)
                    } else {
                        None
                    }
                }
                None => None,
            };
            // archive:end
            // RFC 0118: the gateway serves schema `embed` for a store that cannot
            // embed. Vectors are computed before the store's transaction, so a
            // provider failure writes nothing; the store receives plain vectors.
            let embed = crate::routes::embed_wire::prepare_write(
                state.as_ref(),
                &namespace,
                &mut body,
                crate::routes::embed_wire::EmbedStore::NativeWire,
            )
            .await?;
            let mut ids = Vec::new();
            for key in ["upsert_rows", "patch_rows", "deletes"] {
                if let Some(rows) = body.get(key).and_then(Value::as_array) {
                    ids.extend(
                        rows.iter()
                            .filter_map(|row| {
                                if key == "deletes" {
                                    Some(row)
                                } else {
                                    row.get("id")
                                }
                            })
                            .filter_map(Value::as_str)
                            .map(str::to_owned),
                    );
                }
            }
            for key in ["upsert_columns", "patch_columns"] {
                if let Some(values) = body
                    .get(key)
                    .and_then(|c| c.get("id"))
                    .and_then(Value::as_array)
                {
                    ids.extend(values.iter().filter_map(Value::as_str).map(str::to_owned));
                }
            }
            // A filtered write touches rows the gateway cannot name.
            let filtered = ["delete_by_filter", "patch_by_filter"]
                .iter()
                .any(|key| body.get(*key).is_some_and(|v| !v.is_null()));
            // archive:begin
            #[cfg(feature = "archive")]
            if let Some(archive) = live_archive {
                archive.append(&namespace, &body).await?;
            }
            // archive:end
            let response = crate::routes::turbopuffer::passthrough(
                Arc::clone(&state),
                "POST",
                uri.path(),
                uri.query(),
                Some(body),
            )
            .await?;
            if response.status().is_success() {
                crate::routes::embed_wire::commit_profiles(&state, &namespace, &embed).await?;
                if state.aerospike_runtime.generation() > 0 {
                    if filtered {
                        if let Err(e) = state.aerospike.delete_set(&namespace).await {
                            warn!(namespace = %namespace, error = %e, "Aerospike namespace cache purge failed after filtered write (best-effort)");
                        }
                    } else {
                        delete_cache_ids(&state, &namespace, &ids).await;
                    }
                }
                state.namespace_list_cache.clear();
                if let Some(trigger) = state.write_trigger.as_ref() {
                    let rows = source_ids
                        .iter()
                        .map(|id| HashMap::from([("id".into(), Value::String(id.clone()))]))
                        .collect();
                    trigger
                        .enqueue_write_rows(Arc::clone(&state), &namespace, rows, true)
                        .await?;
                }
            }
            return crate::routes::query::merge_embedding_performance(response, &embed.performance)
                .await;
        }
        crate::routes::collapse::capture_document_schema(state.as_ref(), &namespace, &mut body)
            .await?;
        let search_store = state.namespace_uses_search_store(&namespace);
        let embed = crate::routes::embed_wire::prepare_write(
            state.as_ref(),
            &namespace,
            &mut body,
            crate::routes::embed_wire::EmbedStore::for_namespace(&state, &namespace),
        )
        .await?;
        if crate::routes::embed_wire::write_needs_distance_metric(
            &body,
            embed.requires_distance_check,
        ) {
            let has_existing_embed_schema =
                match state.turbopuffer().head_namespace(&namespace).await {
                    Ok(metadata) => {
                        crate::routes::embed_wire::metadata_has_embed_schema(&metadata.raw)
                    }
                    Err(error) if error.is_not_found() => false,
                    Err(error) => {
                        return Err(AppError::from_turbopuffer(error, "turbopuffer metadata"))
                    }
                };
            if !has_existing_embed_schema {
                return Err(AppError::Validation(
                "`distance_metric` is required on the first write to a namespace with an `embed` schema attribute".to_string(),
            ));
            }
        }
        let object_schema_attributes = object_schema_attributes(&body);
        if !object_schema_attributes.is_empty() && search_store {
            return Err(unsupported_object_schema_error(
                "search",
                &object_schema_attributes,
            ));
        }
        let effective_shard_count = read_namespace_marker(state.turbopuffer(), &namespace)
            .await
            .map_err(|e| AppError::from_turbopuffer(e, "namespace marker read failed"))?
            .unwrap_or(state.shard_count);
        let mut plan = if page_patch {
            native_write_plan_with_trusted_attrs(&mut body, effective_shard_count, true, true)?
        } else {
            native_write_plan(
                &mut body,
                effective_shard_count,
                embed.generated_chunk_attributes || staged_rows,
            )?
        };
        // Search fixes the ID type on the first write. Wait for its
        // acknowledgement before mirroring upserts into the string-keyed cache
        // so a rejected number/string mismatch cannot overwrite a cached row.
        let search_upsert = !plan.upserts.is_empty()
            && state
                .turbopuffer()
                .capabilities_for_namespace(&namespace)
                .kind
                == "search";
        if search_upsert {
            reject_search_placeholder_for_indexed_fields(&body, &plan)?;
        }
        if !plan.is_managed() {
            let response = crate::routes::turbopuffer::passthrough(
                Arc::clone(&state),
                "POST",
                uri.path(),
                uri.query(),
                Some(body),
            )
            .await?;
            if response.status().is_success() {
                crate::routes::embed_wire::commit_profiles(&state, &namespace, &embed).await?;
            }
            return Ok(response);
        }

        phases.prewrite = Some(phases.held.elapsed().as_secs_f64());
        let total_start = Instant::now();
        let mut tpuf_seconds = 0.0;
        let metric_batch_size = plan.metric_batch_size();
        state.observe_cache_demand(&namespace);

        // Field stats need the old values of the rows this write replaces, and the
        // document cache is about to be overwritten. Cache only: no store query.
        #[cfg(feature = "pro")]
        let field_stats_tracked = crate::field_stats::tracked_fields(&state, &namespace);
        #[cfg(feature = "pro")]
        let field_stats_pre = {
            let ids: Vec<String> = plan
                .upserts
                .iter()
                .map(|u| u.id.clone())
                .chain(plan.patches.iter().map(|p| p.id.clone()))
                .chain(plan.deletes.iter().cloned())
                .collect();
            crate::field_stats::capture_pre_images(&state, &namespace, &field_stats_tracked, &ids)
                .await
        };
        #[cfg(feature = "pro")]
        let mut field_stats_filter_removed = 0u64;

        if plan.response_driven() {
            force_return_affected_ids(&mut body);
        } else if !search_upsert {
            apply_prewrite_cache(&state, &namespace, &plan).await;
        }

        // The store's embedding step refuses on size, not just rows, so the refusal log
        // says how big the request was (a count; the rows themselves are never logged).
        let request_bytes = body.to_string().len();
        let tpuf_start = Instant::now();
        let mut upstream = match state
            .turbopuffer()
            .passthrough("POST", uri.path(), uri.query(), Some(body))
            .await
        {
            Ok(response) => response,
            Err(e)
                if is_unsupported_by_store(&e)
                    && (!plan.response_driven() || plan.portable_without_affected_ids()) =>
            {
                match portable_write(&state, &namespace, &plan).await {
                    Ok(response) => response,
                    Err(e) => {
                        tpuf_seconds += tpuf_start.elapsed().as_secs_f64();
                        observe_write_metric(
                            &state,
                            &namespace,
                            STATUS_TPUF_ERROR,
                            total_start.elapsed().as_secs_f64(),
                            tpuf_seconds,
                            metric_batch_size,
                        );
                        if is_unsupported_by_store(&e) {
                            return Err(AppError::from_store_support_error(
                                e,
                                Some(
                                    state
                                        .turbopuffer()
                                        .capabilities_for_namespace(&namespace)
                                        .kind
                                        .to_string(),
                                ),
                                Some("writeNamespace".to_string()),
                            ));
                        }
                        return Err(AppError::Upstream(format!("VectorStore write failed: {e}")));
                    }
                }
            }
            Err(e) => {
                tpuf_seconds += tpuf_start.elapsed().as_secs_f64();
                observe_write_metric(
                    &state,
                    &namespace,
                    STATUS_TPUF_ERROR,
                    total_start.elapsed().as_secs_f64(),
                    tpuf_seconds,
                    metric_batch_size,
                );
                return Err(AppError::Upstream(format!(
                    "Turbopuffer write failed: {}",
                    e
                )));
            }
        };
        tpuf_seconds += tpuf_start.elapsed().as_secs_f64();

        let mut status = StatusCode::from_u16(upstream.status)
            .map_err(|e| AppError::Upstream(format!("invalid Turbopuffer status: {}", e)))?;
        if !status.is_success()
            && !object_schema_attributes.is_empty()
            && upstream_rejected_object_schema(&upstream)
        {
            observe_write_metric(
                &state,
                &namespace,
                STATUS_TPUF_ERROR,
                total_start.elapsed().as_secs_f64(),
                tpuf_seconds,
                metric_batch_size,
            );
            return Err(unsupported_object_schema_error(
                "turbopuffer",
                &object_schema_attributes,
            ));
        }
        if !status.is_success()
            && (!plan.response_driven() || plan.portable_without_affected_ids())
            && String::from_utf8_lossy(&upstream.body).contains("UnsupportedByStore")
        {
            let portable_start = Instant::now();
            upstream = match portable_write(&state, &namespace, &plan).await {
                Ok(response) => response,
                Err(e) => {
                    tpuf_seconds += portable_start.elapsed().as_secs_f64();
                    observe_write_metric(
                        &state,
                        &namespace,
                        STATUS_TPUF_ERROR,
                        total_start.elapsed().as_secs_f64(),
                        tpuf_seconds,
                        metric_batch_size,
                    );
                    if is_unsupported_by_store(&e) {
                        return Err(AppError::from_store_support_error(
                            e,
                            Some(
                                state
                                    .turbopuffer()
                                    .capabilities_for_namespace(&namespace)
                                    .kind
                                    .to_string(),
                            ),
                            Some("writeNamespace".to_string()),
                        ));
                    }
                    return Err(AppError::Upstream(format!("VectorStore write failed: {e}")));
                }
            };
            tpuf_seconds += portable_start.elapsed().as_secs_f64();
            status = StatusCode::from_u16(upstream.status)
                .map_err(|e| AppError::Upstream(format!("invalid VectorStore status: {}", e)))?;
        }
        if !status.is_success() {
            observe_write_metric(
                &state,
                &namespace,
                STATUS_TPUF_ERROR,
                total_start.elapsed().as_secs_f64(),
                tpuf_seconds,
                metric_batch_size,
            );
            log_store_pushback(
                &namespace,
                status,
                &upstream.body,
                metric_batch_size,
                request_bytes,
                tpuf_seconds,
            );
            return passthrough_response(upstream);
        }

        crate::routes::embed_wire::merge_response_performance(
            &mut upstream.body,
            &embed.performance,
        );
        crate::routes::embed_wire::commit_profiles(&state, &namespace, &embed).await?;

        if search_upsert && !plan.response_driven() {
            apply_prewrite_cache(&state, &namespace, &plan).await;
        }
        if plan.response_driven() && !plan.portable_without_affected_ids() {
            let affected = affected_ids_from_response(&upstream.body);
            apply_response_driven_effects(&state, &namespace, &mut plan, &affected).await;
            #[cfg(feature = "pro")]
            if plan.has_filter_delete {
                field_stats_filter_removed =
                    (affected.deleted.len() as u64).saturating_sub(plan.deletes.len() as u64);
            }
        }

        #[cfg(feature = "pro")]
        crate::field_stats::apply_write(
            &state,
            &namespace,
            &field_stats_tracked,
            &crate::field_stats::WriteDelta {
                upserts: plan
                    .upserts
                    .iter()
                    .map(|u| (u.id.as_str(), &u.attributes))
                    .collect(),
                patches: plan
                    .patches
                    .iter()
                    .map(|p| (p.id.as_str(), &p.attributes))
                    .collect(),
                deletes: plan.deletes.iter().map(String::as_str).collect(),
                opaque: plan.has_filter_delete || plan.has_filter_patch,
                opaque_rows_removed: field_stats_filter_removed,
            },
            &field_stats_pre,
        )
        .await;

        state.consistency.register_due(&namespace);
        enqueue_write_udfs(Arc::clone(&state), &namespace, &plan).await?;
        observe_write_metric(
            &state,
            &namespace,
            STATUS_OK,
            total_start.elapsed().as_secs_f64(),
            tpuf_seconds,
            metric_batch_size,
        );

        if page_patch {
            let mut response: Value = serde_json::from_slice(&upstream.body)
                .map_err(|_| AppError::Upstream("invalid page replay write response".into()))?;
            let count = response
                .get("rows_upserted")
                .cloned()
                .unwrap_or(Value::from(0));
            response.as_object_mut().unwrap().remove("rows_upserted");
            response["rows_patched"] = count;
            upstream.body = serde_json::to_vec(&response)
                .map_err(|_| AppError::Upstream("page replay response encoding failed".into()))?;
        }
        passthrough_response(upstream)
    });
    #[cfg(feature = "pro")]
    {
        crate::routes::udf::scope_write_patch(
            patch_attributes,
            crate::routes::udf::budget_source_write(&state, &namespace, &source_ids, work),
        )
        .await?
    }
    #[cfg(not(feature = "pro"))]
    {
        work.await
    }
}

// The Search placeholder vector represents an attribute-only row. Preserve
// the rejection for rows that ask Search to index some other column.
fn reject_search_placeholder_for_indexed_fields(
    body: &Value,
    plan: &NativeWritePlan,
) -> Result<(), AppError> {
    use vectorstore_core::capabilities::WireFeature;

    let Some(schema) = body["schema"].as_object() else {
        return Ok(());
    };
    for row in plan.upserts.iter().filter(|row| {
        row.vector.is_none()
            && row.vectors.is_none()
            && row.attributes.get("text").and_then(Value::as_str).is_none()
    }) {
        for (field, config) in schema {
            if !row.attributes.contains_key(field) {
                continue;
            }
            let enabled = |key| {
                config
                    .get(key)
                    .is_some_and(|value| value == true || value.is_object())
            };
            let vector_type = config
                .as_str()
                .or_else(|| config["type"].as_str())
                .and_then(|kind| kind.strip_prefix('[')?.rsplit_once(']'))
                .is_some_and(|(dimensions, kind)| {
                    !dimensions.is_empty() && matches!(kind, "f16" | "f32")
                });
            let feature = if enabled("ann") || vector_type {
                Some(WireFeature::MultipleFields)
            } else if enabled("full_text_search") || enabled("fuzzy") || enabled("glob") {
                Some(WireFeature::Fts)
            } else {
                None
            };
            if let Some(feature) = feature {
                return Err(AppError::unsupported_feature(
                    "search",
                    Some("writeNamespace".into()),
                    feature.id(),
                    format!("Search cannot index the attribute {field:?}"),
                ));
            }
        }
    }
    Ok(())
}

fn object_schema_attributes(body: &Value) -> Vec<String> {
    let Some(schema) = body.get("schema").and_then(Value::as_object) else {
        return Vec::new();
    };

    let mut attributes = schema
        .iter()
        .filter_map(|(attribute, config)| {
            let attribute_type = config
                .as_str()
                .or_else(|| config.get("type").and_then(Value::as_str));
            (attribute_type == Some("object")).then(|| attribute.clone())
        })
        .collect::<Vec<_>>();
    attributes.sort_unstable();
    attributes
}

fn upstream_rejected_object_schema(upstream: &TurbopufferPassthroughResponse) -> bool {
    matches!(upstream.status, 400 | 422)
        && String::from_utf8_lossy(&upstream.body).contains("AttributeSchemaInput")
}

fn unsupported_object_schema_error(store: &str, attributes: &[String]) -> AppError {
    AppError::unsupported_by_store(
        format!(
            "schema type `object` is not supported by the {store} store for attributes: {}; use a supported scalar, array, vector, or sparse-vector type",
            attributes.join(", ")
        ),
        Some(store.to_string()),
        Some("writeNamespace".to_string()),
    )
}

/// POST /v2/namespaces/{namespace}/import
///
/// Binary bulk import for backends that expose a native Arrow IPC stream path.
/// Search maps this to `POST /ns/{namespace}/import`; other backends return
/// `UnsupportedByStore`.
pub async fn import_arrow(
    State(state): State<Arc<AppState>>,
    Path(namespace): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AppError> {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("application/octet-stream");
    let upstream = state
        .turbopuffer()
        .import_arrow(&namespace, content_type, body.to_vec())
        .await
        .map_err(|e| {
            if is_unsupported_by_store(&e) {
                AppError::from_store_support_error(
                    e,
                    Some(
                        state
                            .turbopuffer()
                            .capabilities_for_namespace(&namespace)
                            .kind
                            .to_string(),
                    ),
                    Some("importNamespace".to_string()),
                )
            } else {
                AppError::Upstream(e.to_string())
            }
        })?;

    let status = StatusCode::from_u16(upstream.status).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut response = Response::builder().status(status);
    if let Some(content_type) = upstream.content_type {
        response = response.header(header::CONTENT_TYPE, content_type);
    }
    response
        .body(Body::from(upstream.body))
        .map_err(|e| AppError::Upstream(e.to_string()))
}

async fn portable_write(
    state: &Arc<AppState>,
    namespace: &str,
    plan: &NativeWritePlan,
) -> Result<TurbopufferPassthroughResponse, crate::clients::turbopuffer::TurbopufferError> {
    if !plan.upserts.is_empty() {
        let search = state
            .turbopuffer()
            .capabilities_for_namespace(namespace)
            .kind
            == "search";
        let docs = plan
            .upserts
            .iter()
            .map(|doc| UpsertDoc {
                id: doc.id.clone(),
                vector: doc.vector.clone(),
                vectors: doc.vectors.clone(),
                attributes: {
                    let mut attrs = portable_attributes(&doc.attributes);
                    if search {
                        attrs.remove(vectorstore_core::search::WIRE_ID_ATTR);
                        if let Some(id) = &doc.numeric_id {
                            attrs.insert(
                                vectorstore_core::search::WIRE_ID_ATTR.to_owned(),
                                Value::Number(id.clone()),
                            );
                        }
                    }
                    attrs
                },
            })
            .collect::<Vec<_>>();
        state
            .turbopuffer()
            .upsert_with_distance_metric(namespace, &docs, plan.distance_metric.as_ref())
            .await?;
    }
    if !plan.patches.is_empty() {
        let docs = plan
            .patches
            .iter()
            .map(|doc| PatchDoc {
                id: doc.id.clone(),
                attributes: portable_attributes(&doc.attributes),
            })
            .collect::<Vec<_>>();
        state.turbopuffer().patch(namespace, &docs).await?;
    }
    if !plan.deletes.is_empty() {
        state.turbopuffer().delete(namespace, &plan.deletes).await?;
    }
    if let Some(filter) = plan.filter_delete.as_ref() {
        state
            .turbopuffer()
            .delete_by_filter(namespace, filter)
            .await?;
        if let Err(e) = state.aerospike.delete_set(namespace).await {
            warn!(namespace = %namespace, error = %e, "Aerospike namespace cache purge failed after filter delete (best-effort)");
        }
    }
    let body = StatusResponse::write_result(
        plan.upserts.len() as u64,
        plan.patches.len() as u64,
        plan.deletes.len() as u64,
    );
    Ok(TurbopufferPassthroughResponse {
        status: 200,
        content_type: Some("application/json".to_string()),
        body: serde_json::to_vec(&body).unwrap_or_else(|_| br#"{"status":"OK"}"#.to_vec()),
    })
}

fn portable_attributes(attributes: &HashMap<String, Value>) -> HashMap<String, Value> {
    let mut attributes = attributes.clone();
    attributes.remove(SHARD_ATTR);
    attributes
}

fn is_unsupported_by_store(error: &crate::clients::turbopuffer::TurbopufferError) -> bool {
    AppError::is_store_support_error(error)
}

fn native_write_plan(
    body: &mut Value,
    shard_count: u64,
    allow_chunk_attributes: bool,
) -> Result<NativeWritePlan, AppError> {
    native_write_plan_with_trusted_attrs(body, shard_count, allow_chunk_attributes, false)
}

fn native_write_plan_with_trusted_attrs(
    body: &mut Value,
    shard_count: u64,
    allow_chunk_attributes: bool,
    trusted_attrs: bool,
) -> Result<NativeWritePlan, AppError> {
    let Some(obj) = body.as_object_mut() else {
        return Ok(NativeWritePlan::default());
    };

    reject_removed_dialect(obj)?;
    if obj.is_empty() {
        return Err(AppError::Validation(
            "Request must include a native Turbopuffer write operation".to_string(),
        ));
    }

    let stamp_ms = now_ms();
    let stamp_value = Value::from(stamp_ms);
    let mut plan = NativeWritePlan {
        has_condition: has_write_condition(obj),
        distance_metric: obj
            .get("distance_metric")
            .filter(|value| !value.is_null())
            .cloned(),
        ..NativeWritePlan::default()
    };

    if let Some(rows) = obj.get_mut("upsert_rows") {
        enrich_upsert_rows(
            rows,
            &stamp_value,
            shard_count,
            allow_chunk_attributes,
            trusted_attrs,
            &mut plan,
        )?;
    }
    if let Some(columns) = obj.get_mut("upsert_columns") {
        enrich_upsert_columns(columns, &stamp_value, shard_count, &mut plan)?;
    }
    if let Some(rows) = obj.get_mut("patch_rows") {
        enrich_patch_rows(rows, &stamp_value, shard_count, &mut plan)?;
    }
    if let Some(columns) = obj.get_mut("patch_columns") {
        enrich_patch_columns(columns, &stamp_value, shard_count, &mut plan)?;
    }
    if let Some(deletes) = obj.get("deletes") {
        plan.deletes = ids_from_value_array(deletes, "deletes")?;
    }
    if let Some(filter) = obj.get("delete_by_filter") {
        plan.has_filter_delete = true;
        plan.filter_delete = Some(filter.clone());
    }
    if let Some(patch_by_filter) = obj.get_mut("patch_by_filter") {
        plan.has_filter_patch = true;
        plan.filter_patch_attrs = enrich_patch_by_filter(patch_by_filter, &stamp_value)?;
    }

    Ok(plan)
}

fn reject_removed_dialect(obj: &Map<String, Value>) -> Result<(), AppError> {
    if obj.contains_key("upserts") || obj.contains_key("patches") {
        return Err(AppError::Validation(
            "custom write bodies were removed; use native Turbopuffer write keys such as upsert_rows, patch_rows, patch_columns, and deletes".to_string(),
        ));
    }
    Ok(())
}

fn has_write_condition(obj: &Map<String, Value>) -> bool {
    obj.contains_key("upsert_condition")
        || obj.contains_key("patch_condition")
        || obj.contains_key("delete_condition")
}

fn enrich_upsert_rows(
    rows: &mut Value,
    stamp_value: &Value,
    shard_count: u64,
    allow_chunk_attributes: bool,
    trusted_attrs: bool,
    plan: &mut NativeWritePlan,
) -> Result<(), AppError> {
    let rows = rows.as_array_mut().ok_or_else(|| {
        AppError::Validation("upsert_rows must be an array of row objects".to_string())
    })?;
    for row_value in rows {
        let row = row_value.as_object_mut().ok_or_else(|| {
            AppError::Validation("upsert_rows entries must be objects".to_string())
        })?;
        reject_removed_blob_write(row)?;
        reject_reserved_attribute_names(row.keys().filter(|name| {
            !trusted_attrs
                && (!allow_chunk_attributes
                    || !matches!(
                        name.as_str(),
                        "_hevlayer_parent_id" | "_hevlayer_chunk_index"
                    ))
        }))?;
        let id = row_id(row, "upsert_rows")?;
        stamp_row(row, &id, stamp_value, shard_count);
        let vector = optional_vector(row.get("vector"), "upsert_rows vector")?;
        let vectors = optional_vectors(row.get("vectors"), "upsert_rows vectors")?;
        plan.upserts.push(UpsertEffect {
            id,
            numeric_id: row.get("id").and_then(Value::as_number).cloned(),
            attributes: row_attributes(row),
            vector,
            vectors,
        });
    }
    Ok(())
}

fn enrich_patch_rows(
    rows: &mut Value,
    stamp_value: &Value,
    shard_count: u64,
    plan: &mut NativeWritePlan,
) -> Result<(), AppError> {
    let rows = rows.as_array_mut().ok_or_else(|| {
        AppError::Validation("patch_rows must be an array of row objects".to_string())
    })?;
    for row_value in rows {
        let row = row_value.as_object_mut().ok_or_else(|| {
            AppError::Validation("patch_rows entries must be objects".to_string())
        })?;
        reject_vector_patch(row, "patch_rows")?;
        reject_reserved_attribute_names(row.keys())?;
        let id = row_id(row, "patch_rows")?;
        stamp_row(row, &id, stamp_value, shard_count);
        plan.patches.push(PatchEffect {
            id,
            attributes: row_attributes(row),
        });
    }
    Ok(())
}

fn enrich_upsert_columns(
    columns: &mut Value,
    stamp_value: &Value,
    shard_count: u64,
    plan: &mut NativeWritePlan,
) -> Result<(), AppError> {
    let columns = columns.as_object_mut().ok_or_else(|| {
        AppError::Validation("upsert_columns must be an object of column arrays".to_string())
    })?;
    if columns.contains_key("blobs") {
        return Err(removed_blob_write_error());
    }
    reject_reserved_attribute_names(columns.keys())?;
    let ids = column_ids(columns, "upsert_columns")?;
    validate_column_lengths(columns, ids.len(), "upsert_columns")?;
    columns.insert(
        UPSERTED_AT_ATTR.to_string(),
        Value::Array(vec![stamp_value.clone(); ids.len()]),
    );
    columns.insert(
        WRITE_REVISION_ATTR.to_string(),
        Value::Array(
            ids.iter()
                .map(|_| Value::String(uuid::Uuid::new_v4().to_string()))
                .collect(),
        ),
    );
    columns.insert(
        SHARD_ATTR.to_string(),
        Value::Array(
            ids.iter()
                .map(|id| Value::from(shard_for_id(id, shard_count)))
                .collect(),
        ),
    );

    let snapshot = columns.clone();
    for (idx, id) in ids.into_iter().enumerate() {
        let vector = snapshot
            .get("vector")
            .and_then(Value::as_array)
            .and_then(|values| values.get(idx));
        let vectors = snapshot
            .get("vectors")
            .and_then(Value::as_array)
            .and_then(|values| values.get(idx));
        plan.upserts.push(UpsertEffect {
            id,
            numeric_id: snapshot["id"][idx].as_number().cloned(),
            attributes: column_attributes(&snapshot, idx),
            vector: optional_vector(vector, "upsert_columns vector")?,
            vectors: optional_vectors(vectors, "upsert_columns vectors")?,
        });
    }
    Ok(())
}

fn enrich_patch_columns(
    columns: &mut Value,
    stamp_value: &Value,
    shard_count: u64,
    plan: &mut NativeWritePlan,
) -> Result<(), AppError> {
    let columns = columns.as_object_mut().ok_or_else(|| {
        AppError::Validation("patch_columns must be an object of column arrays".to_string())
    })?;
    reject_vector_patch(columns, "patch_columns")?;
    reject_reserved_attribute_names(columns.keys())?;
    let ids = column_ids(columns, "patch_columns")?;
    validate_column_lengths(columns, ids.len(), "patch_columns")?;
    columns.insert(
        UPSERTED_AT_ATTR.to_string(),
        Value::Array(vec![stamp_value.clone(); ids.len()]),
    );
    columns.insert(
        WRITE_REVISION_ATTR.to_string(),
        Value::Array(
            ids.iter()
                .map(|_| Value::String(uuid::Uuid::new_v4().to_string()))
                .collect(),
        ),
    );
    columns.insert(
        SHARD_ATTR.to_string(),
        Value::Array(
            ids.iter()
                .map(|id| Value::from(shard_for_id(id, shard_count)))
                .collect(),
        ),
    );

    let snapshot = columns.clone();
    for (idx, id) in ids.into_iter().enumerate() {
        plan.patches.push(PatchEffect {
            id,
            attributes: column_attributes(&snapshot, idx),
        });
    }
    Ok(())
}

fn enrich_patch_by_filter(
    patch_by_filter: &mut Value,
    stamp_value: &Value,
) -> Result<Option<HashMap<String, Value>>, AppError> {
    let Some(obj) = patch_by_filter.as_object_mut() else {
        return Ok(None);
    };
    let Some(patch) = obj.get_mut("patch").and_then(Value::as_object_mut) else {
        return Ok(None);
    };
    if patch.contains_key("vector") || patch.contains_key("vectors") {
        return Err(AppError::Validation(
            "patch_by_filter cannot patch vector or vectors values; upsert full rows instead"
                .to_string(),
        ));
    }
    reject_reserved_attribute_names(patch.keys())?;
    patch.insert(UPSERTED_AT_ATTR.to_string(), stamp_value.clone());
    patch.insert(
        WRITE_REVISION_ATTR.to_string(),
        Value::String(uuid::Uuid::new_v4().to_string()),
    );
    Ok(Some(row_attributes(patch)))
}

fn stamp_row(row: &mut Map<String, Value>, id: &str, stamp_value: &Value, shard_count: u64) {
    row.insert(UPSERTED_AT_ATTR.to_string(), stamp_value.clone());
    row.insert(
        WRITE_REVISION_ATTR.to_string(),
        Value::String(uuid::Uuid::new_v4().to_string()),
    );
    row.insert(
        SHARD_ATTR.to_string(),
        Value::from(shard_for_id(id, shard_count)),
    );
}

fn row_id(row: &Map<String, Value>, shape: &str) -> Result<String, AppError> {
    let value = row
        .get("id")
        .ok_or_else(|| AppError::Validation(format!("{shape} entries must include id")))?;
    id_to_string(value, &format!("{shape} id"))
}

fn column_ids(columns: &Map<String, Value>, shape: &str) -> Result<Vec<String>, AppError> {
    let ids = columns
        .get("id")
        .ok_or_else(|| AppError::Validation(format!("{shape} must include an id column")))?;
    let ids = ids
        .as_array()
        .ok_or_else(|| AppError::Validation(format!("{shape} id column must be an array")))?;
    if ids.is_empty() {
        return Err(AppError::Validation(format!(
            "{shape} id column must not be empty"
        )));
    }
    ids.iter()
        .map(|value| id_to_string(value, &format!("{shape} id")))
        .collect()
}

fn ids_from_value_array(value: &Value, field: &str) -> Result<Vec<String>, AppError> {
    let ids = value
        .as_array()
        .ok_or_else(|| AppError::Validation(format!("{field} must be an array")))?;
    ids.iter().map(|value| id_to_string(value, field)).collect()
}

fn id_to_string(value: &Value, field: &str) -> Result<String, AppError> {
    match value {
        Value::String(value) => Ok(value.clone()),
        Value::Number(value) => Ok(value.to_string()),
        _ => Err(AppError::Validation(format!(
            "{field} values must be strings or numbers"
        ))),
    }
}

fn validate_column_lengths(
    columns: &Map<String, Value>,
    expected: usize,
    shape: &str,
) -> Result<(), AppError> {
    for (name, values) in columns {
        let values = values.as_array().ok_or_else(|| {
            AppError::Validation(format!("{shape} column '{name}' must be an array"))
        })?;
        if values.len() != expected {
            return Err(AppError::Validation(format!(
                "{shape} column '{name}' has {} values for {expected} ids",
                values.len()
            )));
        }
    }
    Ok(())
}

fn row_attributes(row: &Map<String, Value>) -> HashMap<String, Value> {
    row.iter()
        .filter(|(name, _)| !is_system_column(name))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

fn column_attributes(columns: &Map<String, Value>, idx: usize) -> HashMap<String, Value> {
    columns
        .iter()
        .filter(|(name, _)| !is_system_column(name))
        .filter_map(|(name, values)| {
            values
                .as_array()
                .and_then(|values| values.get(idx))
                .map(|value| (name.clone(), value.clone()))
        })
        .collect()
}

fn is_system_column(name: &str) -> bool {
    matches!(name, "id" | "vector" | "vectors")
}

fn reject_vector_patch(values: &Map<String, Value>, shape: &str) -> Result<(), AppError> {
    if values.contains_key("vector") || values.contains_key("vectors") {
        return Err(AppError::Validation(format!(
            "{shape} cannot patch vector or vectors values; upsert full rows instead"
        )));
    }
    Ok(())
}

fn vector_from_value(value: &Value) -> Option<Vec<f64>> {
    match value {
        Value::Array(values) => values.iter().map(Value::as_f64).collect::<Option<Vec<_>>>(),
        Value::String(encoded) => vector_from_base64(encoded),
        _ => None,
    }
}

fn vector_from_base64(encoded: &str) -> Option<Vec<f64>> {
    let bytes = BASE64_STANDARD.decode(encoded).ok()?;
    if bytes.is_empty() || bytes.len() % std::mem::size_of::<f32>() != 0 {
        return None;
    }
    #[allow(clippy::chunks_exact_to_as_chunks)]
    bytes
        .chunks_exact(std::mem::size_of::<f32>())
        .map(|chunk| {
            let value = f32::from_le_bytes(chunk.try_into().expect("f32-sized chunk"));
            value.is_finite().then_some(value as f64)
        })
        .collect()
}

fn vectors_from_value(value: &Value) -> Option<Vec<Vec<f64>>> {
    let vectors = value
        .as_array()?
        .iter()
        .map(vector_from_value)
        .collect::<Option<Vec<_>>>()?;
    (!vectors.is_empty()).then_some(vectors)
}

fn optional_vector(value: Option<&Value>, field: &str) -> Result<Option<Vec<f64>>, AppError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let Some(vector) = vector_from_value(value) else {
        return Err(AppError::Validation(format!(
            "{field} must be an array of numbers or a base64-encoded f32 vector"
        )));
    };
    if vector.is_empty() {
        return Err(AppError::Validation(format!("{field} must not be empty")));
    }
    Ok(Some(vector))
}

fn optional_vectors(value: Option<&Value>, field: &str) -> Result<Option<Vec<Vec<f64>>>, AppError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let Some(vectors) = vectors_from_value(value) else {
        return Err(AppError::Validation(format!(
            "{field} must be a non-empty array of non-empty numeric vectors"
        )));
    };
    if vectors.iter().any(Vec::is_empty) {
        return Err(AppError::Validation(format!(
            "{field} must be a non-empty array of non-empty numeric vectors"
        )));
    }
    Ok(Some(vectors))
}

fn reject_reserved_attribute_names<'a>(
    names: impl IntoIterator<Item = &'a String>,
) -> Result<(), AppError> {
    for name in names {
        reject_reserved_attribute_name(name)?;
    }
    Ok(())
}

fn reject_reserved_attribute_name(name: &str) -> Result<(), AppError> {
    if name.starts_with("_hevlayer_") && name != UPSERTED_AT_ATTR && name != SHARD_ATTR {
        return Err(AppError::Validation(format!(
            "attribute '{}' uses the reserved _hevlayer_* prefix",
            name
        )));
    }
    Ok(())
}

fn reject_removed_blob_write(row: &Map<String, Value>) -> Result<(), AppError> {
    if row.contains_key("blobs") {
        return Err(removed_blob_write_error());
    }
    Ok(())
}

fn removed_blob_write_error() -> AppError {
    AppError::Validation(
        "document blob writes are no longer supported; store binary payloads externally and write an ordinary attribute with that location".to_string(),
    )
}

fn force_return_affected_ids(body: &mut Value) {
    if let Some(obj) = body.as_object_mut() {
        obj.insert("return_affected_ids".to_string(), Value::Bool(true));
    }
}

async fn apply_prewrite_cache(state: &Arc<AppState>, namespace: &str, plan: &NativeWritePlan) {
    mirror_upserts(state, namespace, &plan.upserts).await;
    mirror_patches(state, namespace, &plan.patches).await;
    delete_cache_ids(state, namespace, &plan.deletes).await;
}

async fn apply_response_driven_effects(
    state: &Arc<AppState>,
    namespace: &str,
    plan: &mut NativeWritePlan,
    affected: &AffectedIds,
) {
    plan.upserts
        .retain(|effect| affected.upserted.contains(&effect.id));
    plan.patches
        .retain(|effect| affected.patched.contains(&effect.id));
    plan.deletes.retain(|id| affected.deleted.contains(id));

    mirror_upserts(state, namespace, &plan.upserts).await;
    mirror_patches(state, namespace, &plan.patches).await;
    delete_cache_ids(state, namespace, &plan.deletes).await;

    let filter_patched: Vec<String> = affected.patched.iter().cloned().collect();
    if plan.has_filter_patch {
        delete_cache_ids(state, namespace, &filter_patched).await;
        if let Some(attrs) = plan.filter_patch_attrs.clone() {
            plan.patches.extend(filter_patched.into_iter().map(|id| {
                let mut attributes = attrs.clone();
                attributes.insert("id".to_string(), Value::String(id.clone()));
                PatchEffect { id, attributes }
            }));
        }
    }

    if plan.has_filter_delete {
        let filter_deleted: Vec<String> = affected.deleted.iter().cloned().collect();
        delete_cache_ids(state, namespace, &filter_deleted).await;
    }
}

async fn mirror_upserts(state: &Arc<AppState>, namespace: &str, upserts: &[UpsertEffect]) {
    if upserts.is_empty() {
        return;
    }

    let docs: HashMap<String, HashMap<String, Value>> = upserts
        .iter()
        .map(|doc| (doc.id.clone(), doc.attributes.clone()))
        .collect();
    if let Err(e) = state.aerospike.put_many(namespace, &docs).await {
        warn!(namespace = %namespace, error = %e, "Aerospike cache write failed (best-effort)");
    }

    for doc in upserts {
        if let Some(vector) = doc.vector.as_ref() {
            if let Err(e) = state.aerospike.put_vector(namespace, &doc.id, vector).await {
                warn!(
                    namespace = %namespace,
                    id = %doc.id,
                    error = %e,
                    "Aerospike cache vector write failed (best-effort)"
                );
            }
        }
    }
}

async fn mirror_patches(state: &Arc<AppState>, namespace: &str, patches: &[PatchEffect]) {
    if patches.is_empty() {
        return;
    }

    let ids: Vec<String> = patches.iter().map(|patch| patch.id.clone()).collect();
    match state.aerospike.get_many(namespace, &ids, None).await {
        Ok(existing) => {
            let mut merged: HashMap<String, HashMap<String, Value>> = HashMap::new();
            for patch in patches {
                let mut row = existing.get(&patch.id).cloned().unwrap_or_default();
                for (key, value) in &patch.attributes {
                    row.insert(key.clone(), value.clone());
                }
                merged.insert(patch.id.clone(), row);
            }
            if let Err(e) = state.aerospike.put_many(namespace, &merged).await {
                warn!(namespace = %namespace, error = %e, "Aerospike cache patch write failed (best-effort)");
            }
        }
        Err(e) => {
            warn!(namespace = %namespace, error = %e, "Aerospike cache patch read failed (best-effort)");
        }
    }
}

async fn delete_cache_ids(state: &Arc<AppState>, namespace: &str, ids: &[String]) {
    for id in ids {
        if let Err(e) = state.aerospike.delete(namespace, id).await {
            warn!(namespace = %namespace, id = %id, error = %e, "Aerospike cache delete failed (best-effort)");
        }
    }
}

async fn enqueue_write_udfs(
    state: Arc<AppState>,
    namespace: &str,
    plan: &NativeWritePlan,
) -> Result<(), AppError> {
    let mut ids: Vec<_> = plan
        .upserts
        .iter()
        .map(|doc| doc.id.clone())
        .chain(plan.patches.iter().map(|doc| doc.id.clone()))
        .chain(plan.deletes.iter().cloned())
        .collect();
    ids.sort();
    ids.dedup();
    if let Some(trigger) = state.write_trigger.clone() {
        if !ids.is_empty() {
            let rows = ids
                .into_iter()
                .map(|id| HashMap::from([("id".into(), Value::String(id))]))
                .collect();
            trigger
                .enqueue_write_rows(state, namespace, rows, true)
                .await?;
        }
    }
    Ok(())
}

fn affected_ids_from_response(body: &[u8]) -> AffectedIds {
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return AffectedIds::default();
    };
    AffectedIds {
        upserted: response_ids(&value, &["upserted_ids", "affected_ids"]),
        patched: response_ids(&value, &["patched_ids", "affected_ids"]),
        deleted: response_ids(&value, &["deleted_ids", "affected_ids"]),
    }
}

fn response_ids(value: &Value, keys: &[&str]) -> HashSet<String> {
    keys.iter()
        .filter_map(|key| value.get(*key).and_then(Value::as_array))
        .flat_map(|ids| ids.iter())
        .filter_map(|id| id_to_string(id, "affected id").ok())
        .collect()
}

fn observe_write_metric(
    state: &AppState,
    namespace: &str,
    status: &'static str,
    total_seconds: f64,
    tpuf_seconds: f64,
    batch_size: usize,
) {
    if batch_size == 0 {
        return;
    }
    state.metrics.observe_upsert(
        DIRECT_PIPELINE_ID,
        namespace,
        status,
        total_seconds,
        tpuf_seconds,
        Some(batch_size),
    );
}

/// Resolve `{"$ref_new": "field_name"}` references in a condition filter
/// by substituting the new row's attribute value.
fn resolve_ref_new(condition: &Value, new_row: Option<&Map<String, Value>>) -> Value {
    match condition {
        Value::Object(map) if map.len() == 1 && map.contains_key("$ref_new") => {
            let field = map["$ref_new"].as_str().unwrap_or("");
            new_row
                .and_then(|row| row.get(field))
                .cloned()
                .unwrap_or(Value::Null)
        }
        Value::Array(arr) => {
            Value::Array(arr.iter().map(|v| resolve_ref_new(v, new_row)).collect())
        }
        _ => condition.clone(),
    }
}

/// Build a JSON object from a `DocumentResponse` suitable for `matches_filter`.
fn doc_to_row(doc: &vectorstore_core::models::DocumentResponse) -> Value {
    let mut obj = Map::new();
    obj.insert("id".to_string(), Value::String(doc.id.clone()));
    for (key, value) in &doc.attributes {
        obj.insert(key.clone(), value.clone());
    }
    Value::Object(obj)
}

/// Evaluate write conditions locally for stores that do not support them
/// natively. Strips condition keys from the body and removes non-matching
/// rows. Called under the per-namespace reconcile lock.
async fn evaluate_gateway_conditions(
    state: &Arc<AppState>,
    namespace: &str,
    body: &mut Value,
) -> Result<(), AppError> {
    let obj = match body.as_object_mut() {
        Some(obj) => obj,
        None => return Ok(()),
    };
    let upsert_condition = obj.remove("upsert_condition");
    let patch_condition = obj.remove("patch_condition");
    let delete_condition = obj.remove("delete_condition");

    // Collect all IDs that need existing-row reads.
    let mut fetch_ids = Vec::new();
    for key in ["upsert_rows", "patch_rows"] {
        if let Some(rows) = obj.get(key).and_then(Value::as_array) {
            for row in rows {
                if let Some(id) = row.get("id") {
                    if let Ok(s) = id_to_string(id, key) {
                        fetch_ids.push(s);
                    }
                }
            }
        }
    }
    for key in ["upsert_columns", "patch_columns"] {
        if let Some(ids) = obj
            .get(key)
            .and_then(|c| c.get("id"))
            .and_then(Value::as_array)
        {
            for id in ids {
                if let Ok(s) = id_to_string(id, key) {
                    fetch_ids.push(s);
                }
            }
        }
    }
    if let Some(deletes) = obj.get("deletes").and_then(Value::as_array) {
        for id in deletes {
            if let Ok(s) = id_to_string(id, "deletes") {
                fetch_ids.push(s);
            }
        }
    }

    let existing = if !fetch_ids.is_empty() {
        state
            .turbopuffer()
            .fetch_many(namespace, &fetch_ids)
            .await
            .map_err(|e| AppError::Upstream(format!("condition evaluation fetch failed: {e}")))?
    } else {
        HashMap::new()
    };

    // Turbopuffer applies a write to a missing row unconditionally for
    // upserts and skips it unconditionally for patches and deletes.
    let eval = |stored: Option<&vectorstore_core::models::DocumentResponse>,
                new_row: Option<&Map<String, Value>>,
                condition: &Value,
                missing: bool|
     -> Result<bool, AppError> {
        let Some(doc) = stored else {
            return Ok(missing);
        };
        let resolved = resolve_ref_new(condition, new_row);
        vectorstore_core::latest_relation::matches_filter(&doc_to_row(doc), &resolved)
            .map_err(|e| AppError::Validation(format!("condition filter evaluation failed: {e}")))
    };
    let eval_upsert =
        |stored: Option<&vectorstore_core::models::DocumentResponse>,
         new_row: Option<&Map<String, Value>>,
         condition: &Value| eval(stored, new_row, condition, true);
    let eval_existing =
        |stored: Option<&vectorstore_core::models::DocumentResponse>,
         new_row: Option<&Map<String, Value>>,
         condition: &Value| eval(stored, new_row, condition, false);

    // Filter upsert_rows by upsert_condition.
    if let Some(condition) = &upsert_condition {
        if let Some(rows) = obj.get_mut("upsert_rows").and_then(Value::as_array_mut) {
            let mut keep = Vec::new();
            for row in rows.iter() {
                let id = row
                    .get("id")
                    .and_then(|v| id_to_string(v, "upsert_rows").ok());
                let stored = id.as_ref().and_then(|id| existing.get(id));
                let new_row = row.as_object();
                if eval_upsert(stored, new_row, condition)? {
                    keep.push(row.clone());
                }
            }
            *rows = keep;
        }
        if let Some(columns) = obj.get_mut("upsert_columns").and_then(Value::as_object_mut) {
            filter_columns_by_condition(columns, &existing, Some(condition), &eval_upsert)?;
        }
    }

    // Filter patch_rows by patch_condition.
    if let Some(condition) = &patch_condition {
        if let Some(rows) = obj.get_mut("patch_rows").and_then(Value::as_array_mut) {
            let mut keep = Vec::new();
            for row in rows.iter() {
                let id = row
                    .get("id")
                    .and_then(|v| id_to_string(v, "patch_rows").ok());
                let stored = id.as_ref().and_then(|id| existing.get(id));
                let new_row = row.as_object();
                if eval_existing(stored, new_row, condition)? {
                    keep.push(row.clone());
                }
            }
            *rows = keep;
        }
        if let Some(columns) = obj.get_mut("patch_columns").and_then(Value::as_object_mut) {
            filter_columns_by_condition(columns, &existing, Some(condition), &eval_existing)?;
        }
    }

    // Filter deletes by delete_condition.
    if let Some(condition) = &delete_condition {
        if let Some(deletes) = obj.get_mut("deletes").and_then(Value::as_array_mut) {
            let mut keep = Vec::new();
            for id_val in deletes.iter() {
                let id = id_to_string(id_val, "deletes").ok();
                let stored = id.as_ref().and_then(|id| existing.get(id));
                // For deletes, $ref_new resolves to null (no new row).
                if eval_existing(stored, None, condition)? {
                    keep.push(id_val.clone());
                }
            }
            *deletes = keep;
        }
    }

    Ok(())
}

/// Filter column-format writes by condition, removing columns for
/// non-matching rows. The column format has parallel arrays keyed by "id".
fn filter_columns_by_condition(
    columns: &mut Map<String, Value>,
    existing: &HashMap<String, vectorstore_core::models::DocumentResponse>,
    condition: Option<&Value>,
    eval: &impl Fn(
        Option<&vectorstore_core::models::DocumentResponse>,
        Option<&Map<String, Value>>,
        &Value,
    ) -> Result<bool, AppError>,
) -> Result<(), AppError> {
    let condition = match condition {
        Some(c) => c,
        None => return Ok(()),
    };
    let ids = match columns.get("id").and_then(Value::as_array) {
        Some(ids) => ids.clone(),
        None => return Ok(()),
    };
    let mut keep_indices = Vec::new();
    for (i, id_val) in ids.iter().enumerate() {
        let id = id_to_string(id_val, "columns").ok();
        let stored = id.as_ref().and_then(|id| existing.get(id));
        // Build new_row from column values at this index.
        let mut new_row = Map::new();
        if let Some(id_str) = &id {
            new_row.insert("id".to_string(), Value::String(id_str.clone()));
        }
        for (col_name, col_values) in columns.iter() {
            if col_name == "id" {
                continue;
            }
            if let Some(val) = col_values.as_array().and_then(|a| a.get(i)) {
                new_row.insert(col_name.clone(), val.clone());
            }
        }
        if eval(stored, Some(&new_row), condition)? {
            keep_indices.push(i);
        }
    }
    // Rebuild each column array keeping only matching indices.
    for (_col_name, col_values) in columns.iter_mut() {
        if let Some(arr) = col_values.as_array() {
            let filtered: Vec<Value> = keep_indices
                .iter()
                .filter_map(|&i| arr.get(i).cloned())
                .collect();
            *col_values = Value::Array(filtered);
        }
    }
    Ok(())
}

fn passthrough_response(response: TurbopufferPassthroughResponse) -> Result<Response, AppError> {
    let status = StatusCode::from_u16(response.status)
        .map_err(|e| AppError::Upstream(format!("invalid Turbopuffer status: {}", e)))?;
    let mut builder = Response::builder().status(status);
    if let Some(content_type) = response.content_type {
        builder = builder.header(header::CONTENT_TYPE, content_type);
    }
    builder
        .body(Body::from(response.body))
        .map(IntoResponse::into_response)
        .map_err(|e| AppError::Upstream(format!("failed to build passthrough response: {}", e)))
}

#[cfg(test)]
mod store_error_tests {
    use super::describe_store_error;

    #[test]
    fn a_store_refusal_is_classified_and_capped_without_echoing_rows() {
        let (class, message) = describe_store_error(
            br#"{"status":"error","error":"namespace has too much unindexed data"}"#,
        );
        assert_eq!(
            (class, message.as_str()),
            ("backpressure", "namespace has too much unindexed data")
        );
        assert_eq!(
            describe_store_error(br#"{"error":"rate limit exceeded"}"#).0,
            "rate_limit"
        );
        assert_eq!(
            describe_store_error(br#"{"error":"request body too large"}"#).0,
            "too_large"
        );
        assert_eq!(
            describe_store_error(br#"{"error":{"message":"server overloaded"}}"#).0,
            "overloaded"
        );
        assert_eq!(
            describe_store_error(br#"{"error":"attribute type mismatch"}"#).0,
            "schema"
        );
        assert_eq!(describe_store_error(b"").0, "empty");
        let (_, long) = describe_store_error(format!("x\n{}", "y".repeat(500)).as_bytes());
        assert!(long.chars().count() <= 160 && !long.contains('\n'));
    }
}

#[cfg(test)]
mod gateway_condition_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn resolve_ref_new_substitutes_field_value() {
        let condition = json!(["version", "Lt", {"$ref_new": "version"}]);
        let new_row = serde_json::Map::from_iter(vec![
            ("version".into(), json!(5)),
            ("title".into(), json!("hello")),
        ]);
        let resolved = resolve_ref_new(&condition, Some(&new_row));
        assert_eq!(resolved, json!(["version", "Lt", 5]));
    }

    #[test]
    fn resolve_ref_new_missing_field_becomes_null() {
        let condition = json!(["missing", "Eq", {"$ref_new": "gone"}]);
        let new_row = serde_json::Map::new();
        let resolved = resolve_ref_new(&condition, Some(&new_row));
        assert_eq!(resolved, json!(["missing", "Eq", null]));
    }

    #[test]
    fn resolve_ref_new_no_new_row_becomes_null() {
        let condition = json!(["title", "Eq", {"$ref_new": "title"}]);
        let resolved = resolve_ref_new(&condition, None);
        assert_eq!(resolved, json!(["title", "Eq", null]));
    }

    #[test]
    fn resolve_ref_new_in_nested_and() {
        let condition = json!(["And", [["a", "Lt", {"$ref_new": "a"}], ["b", "Eq", 1]]]);
        let new_row = serde_json::Map::from_iter(vec![("a".into(), json!(10))]);
        let resolved = resolve_ref_new(&condition, Some(&new_row));
        assert_eq!(resolved, json!(["And", [["a", "Lt", 10], ["b", "Eq", 1]]]));
    }

    #[test]
    fn doc_to_row_includes_id_and_attributes() {
        let doc = vectorstore_core::models::DocumentResponse {
            id: "r1".into(),
            attributes: HashMap::from([
                ("version".into(), json!(3)),
                ("title".into(), json!("hello")),
            ]),
        };
        let row = doc_to_row(&doc);
        assert_eq!(row["id"], "r1");
        assert_eq!(row["version"], 3);
        assert_eq!(row["title"], "hello");
    }

    #[test]
    fn condition_on_nonexistent_row_evaluates_all_null() {
        let row = Value::Object(Map::new());
        // "id" Eq null → true (row doesn't exist).
        assert!(vectorstore_core::latest_relation::matches_filter(
            &row,
            &json!(["id", "Eq", null])
        )
        .unwrap());
        // "version" Gt 1 → false (null not > 1).
        assert!(!vectorstore_core::latest_relation::matches_filter(
            &row,
            &json!(["version", "Gt", 1])
        )
        .unwrap());
    }
}
