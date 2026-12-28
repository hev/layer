use crate::{
    error::AppError,
    routes::{embed_wire, metadata, upsert},
    AppState,
};
use axum::{
    extract::{Path, Query, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, sync::Arc};
use vectorstore_core::{
    capabilities::{Support, WireFeature},
    models::id_from_wire,
    turbopuffer::WRITE_REVISION_ATTR,
};

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Consistency {
    #[default]
    Strong,
    Eventual,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Options {
    include: Option<String>,
    include_vectors: bool,
    consistency: Consistency,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MultiGet {
    ids: Vec<Value>,
    include: Option<Vec<String>>,
    #[serde(default)]
    include_vectors: bool,
    #[serde(default)]
    consistency: Consistency,
}

pub(super) fn key(id: &Value) -> Result<String, AppError> {
    id_from_wire(id)
        .map(|(key, _)| key)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::Validation("expected a nonempty string or integer id".into()))
}

fn path_id(id: &str, schema: &Value) -> Result<Value, AppError> {
    let ty = schema["id"]["type"]
        .as_str()
        .or_else(|| schema["id"].as_str());
    let invalid = |_| AppError::Validation("expected an integer id".into());
    match ty {
        Some("uint" | "uint64") => id.parse::<u64>().map(Value::from).map_err(invalid),
        Some("int" | "int64") => id.parse::<i64>().map(Value::from).map_err(invalid),
        None => Ok(serde_json::from_str::<Value>(id)
            .ok()
            .filter(|n| n.is_u64() || n.is_i64())
            .unwrap_or_else(|| json!(id))),
        _ => Ok(json!(id)),
    }
}

pub(super) fn dense(name: &str, field: &Value) -> bool {
    metadata::is_vector_field(name, field)
        || field
            .get("type")
            .unwrap_or(field)
            .as_str()
            .is_some_and(|ty| ty.starts_with('[') && (ty.ends_with("]f32") || ty.ends_with("]f16")))
}

fn project(mut row: Value, schema: &Value, include: Option<&[String]>, vectors: bool) -> Value {
    if let Some(fields) = row.as_object_mut() {
        fields.retain(|name, _| {
            name == "id"
                || (!name.starts_with("_hevlayer_")
                    && (vectors || !dense(name, &schema[name]))
                    && include.is_none_or(|names| names.contains(name)))
        });
    }
    row
}

fn etag(row: &Value) -> String {
    format!("\"{:x}\"", Sha256::digest(row.to_string().as_bytes()))
}

pub(super) async fn fields(state: &AppState, ns: &str) -> Result<Value, AppError> {
    match state.turbopuffer().head_namespace(ns).await {
        Ok(mut meta) => Ok(meta
            .raw
            .get_mut("schema")
            .map(Value::take)
            .unwrap_or_default()),
        Err(e) if e.is_not_found() => Ok(Value::Null),
        Err(e) => Err(AppError::from_turbopuffer(e, "read document schema")),
    }
}

// Read the unprojected row for a stable validator, bypassing the eventual
// attribute cache. An explicit list includes vector columns omitted by "all".
pub(super) async fn read(
    state: &AppState,
    ns: &str,
    schema: &Value,
    ids: &[Value],
    consistency: Consistency,
) -> Result<HashMap<String, Value>, AppError> {
    let mut rows = HashMap::new();
    let attrs = schema
        .as_object()
        .filter(|fields| fields.iter().any(|(k, v)| dense(k, v)))
        .map(|fields| json!(fields.keys().filter(|k| *k != "id").collect::<Vec<_>>()))
        .unwrap_or(json!(true));
    for chunk in ids.chunks(1000) {
        let query = json!({"rank_by":["id","asc"],"top_k":chunk.len(),"filters":["id","In",chunk],
            "include_attributes":attrs,"consistency":{"level":consistency}});
        let response = match state
            .turbopuffer()
            .passthrough(
                "POST",
                &format!("/v2/namespaces/{ns}/query"),
                None,
                Some(query),
            )
            .await
        {
            Ok(response) => response,
            Err(e) if e.is_not_found() => break,
            Err(e) if AppError::is_store_support_error(&e) => {
                return Err(AppError::from_store_support_error(e, None, None))
            }
            Err(e) => return Err(AppError::from_turbopuffer(e, "read documents")),
        };
        if response.status == 404 {
            break;
        }
        if !(200..300).contains(&response.status) {
            return Err(AppError::UpstreamResponse {
                status: response.status,
                content_type: response.content_type,
                body: response.body,
            });
        }
        #[derive(Deserialize)]
        struct Rows {
            rows: Vec<Value>,
        }
        let result: Rows = serde_json::from_slice(&response.body)
            .map_err(|_| AppError::Upstream("invalid document query response".into()))?;
        for mut row in result.rows {
            let id = key(&row["id"])?;
            if let Some(obj) = row.as_object_mut() {
                obj.remove("$dist");
                obj.remove("$score");
            }
            row.sort_all_objects();
            rows.insert(id, row);
        }
    }
    Ok(rows)
}

async fn one(
    state: &AppState,
    ns: &str,
    schema: &Value,
    id: &Value,
    consistency: Consistency,
) -> Result<Option<Value>, AppError> {
    Ok(
        read(state, ns, schema, std::slice::from_ref(id), consistency)
            .await?
            .remove(&key(id)?),
    )
}

pub(super) async fn get(
    State(state): State<Arc<AppState>>,
    Path((ns, id)): Path<(String, String)>,
    Query(opts): Query<Options>,
) -> Result<Response, AppError> {
    let schema = fields(&state, &ns).await?;
    let wire = path_id(&id, &schema)?;
    let row = one(&state, &ns, &schema, &wire, opts.consistency)
        .await?
        .ok_or(AppError::NotFound(id))?;
    let include = opts.include.map(|s| {
        s.split(',')
            .map(|s| s.trim().to_owned())
            .collect::<Vec<_>>()
    });
    Ok((
        [(header::ETAG, etag(&row))],
        Json(project(
            row,
            &schema,
            include.as_deref(),
            opts.include_vectors,
        )),
    )
        .into_response())
}

pub(super) async fn mget(
    State(state): State<Arc<AppState>>,
    Path(ns): Path<String>,
    Json(opts): Json<MultiGet>,
) -> Result<Json<Value>, AppError> {
    let keys = opts.ids.iter().map(key).collect::<Result<Vec<_>, _>>()?;
    let schema = fields(&state, &ns).await?;
    let rows = read(&state, &ns, &schema, &opts.ids, opts.consistency).await?;
    let mut docs = Vec::new();
    let mut missing = Vec::new();
    for (id, key) in opts.ids.into_iter().zip(keys) {
        if let Some(row) = rows.get(&key) {
            docs.push(project(
                row.clone(),
                &schema,
                opts.include.as_deref(),
                opts.include_vectors,
            ));
        } else {
            missing.push(id);
        }
    }
    Ok(Json(json!({"docs":docs,"missing":missing})))
}

pub(super) async fn mutate(
    State(state): State<Arc<AppState>>,
    Path((ns, id)): Path<(String, String)>,
    method: Method,
    headers: HeaderMap,
    body: Option<Json<Map<String, Value>>>,
) -> Result<Response, AppError> {
    let mut attrs = match body {
        Some(Json(attrs)) => attrs,
        None if method == Method::DELETE => Map::new(),
        None => return Err(AppError::Validation("expected a JSON document".into())),
    };
    if let Some(value) = attrs.get("id") {
        if key(value)? != id {
            return Err(AppError::Validation(
                "document id conflicts with path".into(),
            ));
        }
    }
    if headers.get_all(header::IF_MATCH).iter().count() > 1
        || headers.get_all(header::IF_NONE_MATCH).iter().count() > 1
    {
        return Err(AppError::Validation(
            "expected a single precondition".into(),
        ));
    }
    let expected = headers.get(header::IF_MATCH);
    let create = headers.get(header::IF_NONE_MATCH);
    if create.is_some_and(|v| v != "*" || method != Method::PUT || expected.is_some()) {
        return Err(AppError::Validation(
            "If-None-Match requires a create-only PUT".into(),
        ));
    }
    let _permit = state.write_admission.try_admit()?;
    let mut lock = upsert::lock_namespace(&state, &ns).await;
    let mut schema = fields(&state, &ns).await?;
    let wire = match attrs.get("id") {
        Some(value) if schema.get("id").is_none() => value.clone(),
        _ => path_id(&id, &schema)?,
    };
    let current = if method != Method::PUT || expected.is_some() || create.is_some() {
        one(&state, &ns, &schema, &wire, Consistency::Strong).await?
    } else {
        None
    };
    if (create.is_some() && current.is_some())
        || expected.is_some_and(|v| current.as_ref().is_none_or(|row| v != etag(row).as_str()))
    {
        return Ok((
            StatusCode::PRECONDITION_FAILED,
            "document precondition failed",
        )
            .into_response());
    }
    attrs.insert("id".into(), wire.clone());
    let existed = current.is_some();
    let revision = current
        .as_ref()
        .and_then(|row| row.get(WRITE_REVISION_ATTR))
        .cloned();
    let mut write = match method {
        Method::DELETE => json!({"deletes":[wire]}),
        Method::PATCH => {
            let row = current.ok_or_else(|| AppError::NotFound(id.clone()))?;
            if schema.is_null() {
                schema = json!({});
            }
            embed_wire::annotate_schema(&state, &ns, &mut schema).await?;
            if let Some(merged) = embedded_patch(row, &schema, &attrs) {
                json!({"upsert_rows":[merged]})
            } else {
                json!({"patch_rows":[attrs]})
            }
        }
        _ => json!({"upsert_rows":[attrs]}),
    };
    // Also fence competing gateway instances where the adapter supports
    // transactional conditions. Other stores use the shared namespace lock.
    let guarded = state
        .turbopuffer()
        .capabilities_for_namespace(&ns)
        .get(WireFeature::ConditionalWrites)
        .support
        == Support::Supported
        && (create.is_some() || (expected.is_some() && revision.is_some()));
    if guarded {
        let condition = if write.get("deletes").is_some() {
            "delete_condition"
        } else if write.get("patch_rows").is_some() {
            "patch_condition"
        } else {
            "upsert_condition"
        };
        write[condition] = if create.is_some() {
            json!(["id", "Eq", null])
        } else {
            json!([WRITE_REVISION_ATTR, "Eq", revision])
        };
    }
    let response = upsert::write_locked(
        &mut lock,
        state.clone(),
        super::write_uri(&ns)?,
        None,
        write,
        false,
        false,
    )
    .await?;
    if !response.status().is_success() {
        return Ok(response);
    }
    if guarded {
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .map_err(|_| AppError::Upstream("cannot read conditional write response".into()))?;
        let outcome: Value = serde_json::from_slice(&bytes)
            .map_err(|_| AppError::Upstream("invalid conditional write response".into()))?;
        if outcome["rows_affected"] == 0 {
            return Ok((
                StatusCode::PRECONDITION_FAILED,
                "document precondition failed",
            )
                .into_response());
        }
    }
    if method == Method::DELETE {
        return Ok(Json(json!({"id":wire,"deleted":existed})).into_response());
    }
    // Re-read the schema after a write that may have created vector columns.
    let schema = fields(&state, &ns).await?;
    let row = one(&state, &ns, &schema, &wire, Consistency::Strong)
        .await?
        .ok_or_else(|| AppError::Upstream("written document unavailable".into()))?;
    Ok((
        [(header::ETAG, etag(&row))],
        Json(json!({"id":row["id"],"status":"ok"})),
    )
        .into_response())
}

// The embedding pipeline requires a full source row and must not reuse
// precomputed vectors after a source changes.
fn embedded_patch(row: Value, schema: &Value, patch: &Map<String, Value>) -> Option<Value> {
    let fields = schema.as_object()?;
    let mut targets = Vec::new();
    for (name, field) in fields {
        let embed = &field["embed"];
        if !embed.is_null()
            && (patch.contains_key(name)
                || embed
                    .pointer("/chunk/fields")
                    .and_then(Value::as_array)
                    .is_some_and(|fields| {
                        fields
                            .iter()
                            .filter_map(Value::as_str)
                            .any(|k| patch.contains_key(k))
                    }))
        {
            targets.push(
                embed["attribute"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("embed_{name}")),
            );
        }
    }
    if targets.is_empty() {
        return None;
    }
    let mut merged = project(row, schema, None, true);
    let attrs = merged.as_object_mut()?;
    attrs.extend(patch.clone());
    for target in targets {
        attrs.remove(&target);
    }
    Some(merged)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_integer_and_numeric_looking_strings_are_distinct() {
        let text = i64::MIN.to_string();
        assert_eq!(key(&json!(i64::MIN)).unwrap(), text);
        assert_eq!(
            path_id(&text, &json!({"id":{"type":"int64"}})).unwrap(),
            json!(i64::MIN)
        );
        assert_eq!(
            path_id(&text, &json!({"id":"string"})).unwrap(),
            json!(text)
        );
        assert!(key(&json!(1.25)).is_err());
    }

    #[test]
    fn projection_suppresses_named_dense_fields_but_keeps_arrays() {
        let schema = json!({"embedding":{"type":"[2]f32"},"tags":{"type":"[]string"}});
        let row = json!({"id":"a","embedding":[1,2],"tags":["x"]});
        assert_eq!(
            project(row, &schema, None, false),
            json!({"id":"a","tags":["x"]})
        );
    }
}
