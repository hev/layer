//! Translate Layer requests into existing gateway executions. Pagination and
//! projection happen after fusion/reranking, before either wire encoding.
use super::{
    documents::{self, Consistency},
    RANK_OFFSET_EXCEEDED,
};
use crate::{
    auth::{AuthenticatedApiKey, CallerGrant},
    error::AppError,
    routes::{federated_query, query, search},
    AppState,
};
use axum::{
    body::to_bytes,
    extract::{Extension, OriginalUri, Path, State},
    http::{HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
    Json,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Instant,
};

mod facets;
use facets::Facet;

fn invalid(msg: impl Into<String>) -> AppError {
    AppError::Validation(msg.into())
}
fn ten() -> u32 {
    10
}

#[derive(Default, Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Format {
    #[default]
    Rows,
    Columnar,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rerank {
    model: String,
    top_n: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    filters: Option<Value>,
    rank_by: Option<Value>,
    profile: Option<String>,
    query: Option<String>,
    rerank: Option<Rerank>,
    #[serde(default)]
    facets: BTreeMap<String, Facet>,
    include: Option<Vec<String>>,
    #[serde(default)]
    include_vectors: bool,
    consistency: Option<Consistency>,
    #[serde(default)]
    format: Format,
    #[serde(default = "ten")]
    limit: u32,
    #[serde(default)]
    offset: u64,
    after: Option<String>,
    namespaces: Option<Vec<String>>,
    strict: Option<bool>,
    fusion: Option<Value>,
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    ns: String,
    order: Value,
    key: Value,
    id: Value,
}

impl Cursor {
    fn filter(token: &str, ns: &str, rank: &Value) -> Result<Value, AppError> {
        let bad = || invalid("invalid after cursor for this namespace and order");
        let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| bad())?;
        let Self {
            ns: scope,
            order,
            key,
            id,
        } = serde_json::from_slice(&bytes).map_err(|_| bad())?;
        if scope != ns
            || order != *rank
            || vectorstore_core::models::id_from_wire(&id).is_none()
            || key.is_array()
            || key.is_object()
        {
            return Err(bad());
        }
        let field = &rank[0];
        let op = if rank[1] == "asc" { "Gt" } else { "Lt" };
        if field == "id" {
            return Ok(json!(["id", op, id]));
        }
        // Attribute order breaks ties by ascending id in both directions.
        Ok(json!([
            "Or",
            [
                [field, op, key],
                ["And", [[field, "Eq", key], ["id", "Gt", id]]]
            ]
        ]))
    }
}

struct Plan {
    req: Request,
    body: Value,
    browse: bool,
    search: bool,
}

impl Request {
    fn plan(self, ns: &str, window: u32, state: &AppState) -> Result<Plan, AppError> {
        if self.limit == 0 {
            return Err(invalid("limit must be positive"));
        }
        if self.facets.len() > 16
            || self.facets.iter().any(|(name, f)| {
                name.is_empty() || name.starts_with("_hevlayer_") || !(1..=1000).contains(&f.limit)
            })
        {
            return Err(invalid("expected up to 16 facets with limits in 1..=1000"));
        }
        if self.namespaces.is_none() && (self.strict.is_some() || self.fusion.is_some()) {
            return Err(invalid("strict and fusion require namespaces"));
        }
        if self.profile.is_some() && self.rank_by.is_some() {
            return Err(invalid("choose profile or rank_by"));
        }
        let search = self.rank_by.is_none() && (self.profile.is_some() || self.query.is_some());
        let mut rank = self.rank_by.clone().unwrap_or_else(|| json!(["id", "asc"]));
        if !rank.as_array().is_some_and(|parts| parts.len() >= 2) {
            return Err(invalid("rank_by must be an expression array"));
        }
        let browse = !search
            && self.namespaces.is_none()
            && matches!(rank[1].as_str(), Some("asc" | "desc"))
            && rank[0].is_string();
        let end = self.offset as u32 + self.limit;
        // Ranked stores receive exactly the requested prefix. Browse can
        // look ahead to determine whether to issue a continuation token.
        let mut depth = if browse { end.saturating_add(1) } else { end };
        let mut body = json!({"include_attributes":true});
        if let Some(r) = &self.rerank {
            if r.model != state.search.rerank.model() || r.top_n == 0 || r.top_n > window {
                return Err(invalid(
                    "expected configured rerank model and top_n within max_window",
                ));
            }
            if browse || self.namespaces.is_some() {
                return Err(invalid("rerank requires a single ranked namespace"));
            }
            depth = r.top_n;
        }
        if search {
            let text = self
                .query
                .as_deref()
                .ok_or_else(|| invalid("profile requires query"))?;
            if self.namespaces.is_some() {
                return Err(invalid("federated queries require rank_by"));
            }
            body["query"] = json!(text);
            match self.profile.as_deref() {
                None | Some("default" | "hybrid" | "search" | "auto") => {}
                Some("") => return Err(invalid("profile cannot be empty")),
                Some(attr) => body["embed"] = json!({"attribute":attr}),
            }
            body["pool"] = json!(self
                .rerank
                .as_ref()
                .map_or(depth.max(50).min(window), |r| r.top_n));
            body["rerank"] = if self.rerank.is_some() {
                json!({"required":true})
            } else {
                json!(false)
            };
        } else {
            if self.query.is_some() && self.rerank.is_none() {
                return Err(invalid("query requires profile or rerank"));
            }
            if rank[1] == "Hybrid" {
                rank[1] = json!("HybridText")
            }
            if rank[1] == "HybridText"
                && rank[3]["per_leg_limit"]
                    .as_u64()
                    .is_some_and(|n| n > u64::from(window))
            {
                return Err(invalid("per_leg_limit exceeds max_window"));
            }
            if rank[1] == "HybridText" && depth > 200 {
                if rank.as_array().is_some_and(|a| a.len() == 3) {
                    rank.as_array_mut().unwrap().push(json!({}))
                }
                if let Some(opts) = rank[3].as_object_mut() {
                    opts.entry("per_leg_limit").or_insert(json!(depth));
                }
            }
            if let Some(names) = &self.namespaces {
                if !self.facets.is_empty() {
                    return Err(invalid("facets require a single namespace"));
                }
                if names.iter().any(|n| {
                    n.is_empty()
                        || n.contains(['/', '%', '\\', '?', '#'])
                        || matches!(n.as_str(), "." | "..")
                }) {
                    return Err(invalid("invalid federated namespace"));
                }
                body["namespaces"] = json!(names);
                if let Some(strict) = self.strict {
                    body["strict"] = json!(strict)
                }
                let mut fusion = self.fusion.clone().unwrap_or_else(|| json!({}));
                let options = fusion
                    .as_object_mut()
                    .ok_or_else(|| invalid("fusion must be an object"))?;
                if options
                    .get("per_namespace_limit")
                    .and_then(Value::as_u64)
                    .is_some_and(|n| n > u64::from(window))
                {
                    return Err(invalid("per_namespace_limit exceeds max_window"));
                }
                // The federation default caps each source at 100 hits.
                options.entry("per_namespace_limit").or_insert(json!(depth));
                body["fusion"] = fusion;
            }
            if let Some(level) = self
                .consistency
                .filter(|_| !matches!(rank[1].as_str(), Some("HybridText" | "Auto")))
            {
                body["consistency"] = json!({"level":level})
            }
            body["rank_by"] = rank.clone();
        }
        let boundary = match &self.after {
            None => None,
            Some(token) if browse && self.offset == 0 => Some(Cursor::filter(token, ns, &rank)?),
            _ => {
                return Err(invalid(
                    "after requires attribute or id order without offset",
                ))
            }
        };
        if let Some(filter) = query::combine_optional(self.filters.as_ref(), boundary.as_ref()) {
            body["filters"] = filter
        }
        body["top_k"] = json!(depth);
        Ok(Plan {
            req: self,
            body,
            browse,
            search,
        })
    }
}

pub(super) struct Context {
    state: Arc<AppState>,
    ns: String,
    uri: Uri,
    headers: HeaderMap,
    auth: Option<Extension<AuthenticatedApiKey>>,
    grant: Option<Extension<CallerGrant>>,
    window: u32,
}

async fn decode(response: Response) -> Result<(HeaderMap, Value), AppError> {
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, usize::MAX)
        .await
        .map_err(|e| AppError::Upstream(e.to_string()))?;
    if !parts.status.is_success() {
        return Err(AppError::UpstreamResponse {
            status: parts.status.as_u16(),
            content_type: parts
                .headers
                .get("content-type")
                .and_then(|s| s.to_str().ok())
                .map(String::from),
            body: bytes.to_vec(),
        });
    }
    let value = serde_json::from_slice(&bytes)
        .map_err(|_| AppError::Upstream("invalid query response".into()))?;
    Ok((parts.headers, value))
}

impl Context {
    pub(super) async fn execute(&self, body: Value) -> Result<(HeaderMap, Value), AppError> {
        let response = query::query(
            State(self.state.clone()),
            Path(self.ns.clone()),
            OriginalUri(self.uri.clone()),
            self.headers.clone(),
            Json(body),
        )
        .await?;
        decode(response).await
    }

    async fn single(&self, p: &Plan) -> Result<(HeaderMap, Value), AppError> {
        let state = self.state.clone();
        let body = p.body.clone();
        let response = if p.search {
            search::search_with_window(
                state,
                self.ns.clone(),
                self.headers.clone(),
                body,
                Some(self.window),
            )
            .await?
        } else if p.req.namespaces.is_some() {
            federated_query::query(
                State(state),
                self.auth.clone(),
                self.grant.clone(),
                self.headers.clone(),
                Json(body),
            )
            .await?
        } else {
            return self.execute(body).await;
        };
        decode(response).await
    }
}

pub(super) fn max_window() -> u32 {
    std::env::var("LAYER_QUERY_MAX_WINDOW")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .filter(|n| *n > 0)
        .unwrap_or(1000)
}
impl Context {
    pub(super) fn new(
        state: Arc<AppState>,
        ns: String,
        headers: HeaderMap,
        auth: Option<Extension<AuthenticatedApiKey>>,
        grant: Option<Extension<CallerGrant>>,
        window: u32,
    ) -> Result<Self, AppError> {
        let uri = format!("/v2/namespaces/{ns}/query")
            .parse()
            .map_err(|_| invalid("invalid namespace"))?;
        Ok(Context {
            state,
            ns,
            uri,
            headers,
            auth,
            grant,
            window,
        })
    }

    // SQL receives rows before wire encoding and applies its own projection.
    pub(super) async fn page(&self, input: Value, schema: &Value) -> Result<Page, AppError> {
        let req: Request = serde_json::from_value(input).map_err(|e| invalid(e.to_string()))?;
        let plan = req.plan(&self.ns, self.window, &self.state)?;
        let (_, mut raw) = self.single(&plan).await?;
        self.prepare_rows(&plan, &mut raw, Some(schema)).await
    }
}

pub(super) async fn run(
    State(state): State<Arc<AppState>>,
    Path(ns): Path<String>,
    auth: Option<Extension<AuthenticatedApiKey>>,
    grant: Option<Extension<CallerGrant>>,
    headers: HeaderMap,
    Json(mut input): Json<Value>,
) -> Result<Response, AppError> {
    let started = Instant::now();
    let window = max_window();
    let ctx = Context::new(state, ns, headers, auth, grant, window)?;
    let multi = input.get("queries").is_some();
    let inputs = if multi {
        let obj = input.as_object_mut().unwrap();
        let mut legs = obj
            .remove("queries")
            .and_then(|v| v.as_array().cloned())
            .filter(|v| (2..=16).contains(&v.len()))
            .ok_or_else(|| invalid("expected 2..=16 queries"))?;
        if obj.keys().any(|k| {
            !matches!(
                k.as_str(),
                "format" | "consistency" | "include" | "include_vectors"
            )
        }) {
            return Err(invalid("unexpected multi-query option"));
        }
        for leg in &mut legs {
            let fields = leg
                .as_object_mut()
                .ok_or_else(|| invalid("query must be an object"))?;
            for (key, val) in obj.iter() {
                fields.entry(key).or_insert_with(|| val.clone());
            }
        }
        legs
    } else {
        vec![input]
    };
    let mut plans = Vec::new();
    for input in inputs {
        let req: Request = serde_json::from_value(input).map_err(|e| invalid(e.to_string()))?;
        if req.offset.saturating_add(u64::from(req.limit)) > u64::from(window) {
            let error = json!({
                "error":format!("offset + limit exceeds max_window {window}"),
                "code":RANK_OFFSET_EXCEEDED
            });
            return Ok((StatusCode::UNPROCESSABLE_ENTITY, Json(error)).into_response());
        }
        plans.push(req.plan(&ctx.ns, window, &ctx.state)?);
    }
    let mut headers = HeaderMap::new();
    let mut batch = None;
    if multi
        && plans.iter().all(|p| {
            !p.search
                && !p.browse
                && p.req.namespaces.is_none()
                && p.req.consistency.is_none()
                && p.req.rerank.is_none()
                && !matches!(p.body["rank_by"][1].as_str(), Some("HybridText" | "Auto"))
        })
    {
        let (h, mut result) = ctx
            .execute(json!({"queries":plans.iter().map(|p|&p.body).collect::<Vec<_>>()}))
            .await?;
        headers = h;
        let legs = result["results"]
            .as_array_mut()
            .filter(|v| v.len() == plans.len())
            .ok_or_else(|| AppError::Upstream("invalid multi-query response".into()))?;
        batch = Some(std::mem::take(legs).into_iter());
    }
    let mut out = Vec::new();
    for plan in plans {
        let raw = if let Some(legs) = &mut batch {
            legs.next().unwrap()
        } else {
            let execution = ctx.single(&plan);
            let (h, result) = if matches!(plan.req.consistency, Some(Consistency::Strong)) {
                vectorstore_core::turbopuffer::scope_strong_ranked_reads(execution).await?
            } else {
                execution.await?
            };
            headers.extend(h);
            result
        };
        out.push(ctx.finish(plan, raw, started).await?);
    }
    headers.remove("content-length");
    headers.remove("x-layer-next-cursor");
    let result = if multi {
        json!({"results":out})
    } else {
        out.pop().unwrap()
    };
    Ok((headers, Json(result)).into_response())
}

pub(super) struct Page {
    pub rows: Vec<Value>,
    pub pagination: Value,
    schema: Option<Value>,
}

impl Context {
    async fn prepare_rows(
        &self,
        p: &Plan,
        raw: &mut Value,
        schema: Option<&Value>,
    ) -> Result<Page, AppError> {
        let req = &p.req;
        let mut rows = raw
            .get_mut("rows")
            .and_then(Value::as_array_mut)
            .map(std::mem::take)
            .ok_or_else(|| AppError::Upstream("missing query rows".into()))?;
        let mut schemas = BTreeMap::new();
        if let Some(schema) = schema {
            schemas.insert(self.ns.clone(), schema.clone());
        }
        let mut ids: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        for row in &mut rows {
            if p.search {
                let mut flat = row["attributes"].take();
                flat["id"] = row["id"].take();
                flat["$score"] = row["score"].take();
                *row = flat;
            }
            // Only the federated executor may select the source namespace.
            let source = if req.namespaces.is_some() {
                row["$namespace"]
                    .as_str()
                    .ok_or_else(|| AppError::Upstream("missing row namespace".into()))?
            } else {
                &self.ns
            };
            if !schemas.contains_key(source) {
                schemas.insert(
                    source.to_owned(),
                    documents::fields(&self.state, source).await?,
                );
            }
        }
        if !p.search && req.rerank.is_some() {
            self.rerank(p, &mut rows, schemas.get(&self.ns)).await?;
        }
        let end = req.offset as usize + req.limit as usize;
        // Ranked clients without a continuation signal only tell us whether
        // the prefix was saturated. Never advertise a page past the window.
        let more = if p.browse || req.rerank.is_some() {
            rows.len() > end
        } else {
            end < self.window as usize && raw["has_more"].as_bool().unwrap_or(rows.len() >= end)
        };
        let mut rows: Vec<_> = rows
            .into_iter()
            .skip(req.offset as usize)
            .take(req.limit as usize)
            .collect();
        let mut pagination =
            json!({"offset":req.offset,"limit":req.limit,"max_window":self.window,"has_more":more});
        if p.browse && more {
            let last = rows.last().unwrap();
            let order = &p.body["rank_by"];
            let cursor = Cursor {
                ns: self.ns.clone(),
                order: order.clone(),
                key: last[order[0].as_str().unwrap()].clone(),
                id: last["id"].clone(),
            };
            pagination["after"] =
                json!(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&cursor).unwrap()));
        }
        let source = |row: &Value| {
            if req.namespaces.is_some() {
                row["$namespace"].as_str().unwrap().to_owned()
            } else {
                self.ns.clone()
            }
        };
        let mut vectors = BTreeMap::new();
        if req.include_vectors {
            for row in &rows {
                ids.entry(source(row)).or_default().push(row["id"].clone())
            }
            for (ns, keys) in ids {
                let docs = documents::read(
                    &self.state,
                    &ns,
                    &schemas[&ns],
                    &keys,
                    req.consistency.unwrap_or_default(),
                )
                .await?;
                vectors.insert(ns, docs);
            }
        }
        for row in &mut rows {
            let ns = source(row);
            let schema = &schemas[&ns];
            if let Some(doc) = vectors
                .get(&ns)
                .and_then(|docs| docs.get(&documents::key(&row["id"]).ok()?))
                .and_then(Value::as_object)
            {
                for (name, v) in doc {
                    if documents::dense(name, &schema[name]) {
                        row[name] = v.clone()
                    }
                }
            }
            let fields = row
                .as_object_mut()
                .ok_or_else(|| AppError::Upstream("invalid query row".into()))?;
            fields.retain(|name, _| {
                name == "id"
                    || name.starts_with('$')
                    || (!name.starts_with("_hevlayer_")
                        && (req.include_vectors || !documents::dense(name, &schema[name]))
                        && req
                            .include
                            .as_ref()
                            .is_none_or(|names| names.contains(name)))
            });
        }
        Ok(Page {
            rows,
            pagination,
            schema: schemas.remove(&self.ns),
        })
    }

    async fn finish(&self, p: Plan, mut raw: Value, started: Instant) -> Result<Value, AppError> {
        let req = &p.req;
        let Page {
            rows,
            pagination,
            schema,
        } = self.prepare_rows(&p, &mut raw, None).await?;
        let mut result = encode(rows, req.format, schema.as_ref());
        result["pagination"] = pagination;
        if !req.facets.is_empty() {
            result["facets"] = self.facets(req).await?
        }
        for key in [
            "errors",
            "namespaces",
            "merge",
            "rerank",
            "hybrid",
            "routing",
        ] {
            if let Some(v) = raw.get_mut(key) {
                result[key] = v.take()
            }
        }
        let mut performance = raw["performance"].take();
        if !performance.is_object() {
            performance = json!({})
        }
        performance["server_total_ms"] = json!(started.elapsed().as_secs_f64() * 1000.);
        result["performance"] = performance;
        Ok(result)
    }

    async fn rerank(
        &self,
        p: &Plan,
        rows: &mut [Value],
        schema: Option<&Value>,
    ) -> Result<(), AppError> {
        let text = p
            .req
            .query
            .as_deref()
            .or_else(|| p.body["rank_by"][2].as_str())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| invalid("rerank requires query text"))?;
        self.rerank_rows(text, rows, schema).await
    }

    pub(super) async fn rerank_rows(
        &self,
        text: &str,
        rows: &mut [Value],
        schema: Option<&Value>,
    ) -> Result<(), AppError> {
        use crate::rerank::*;
        let runtime = &self.state.search.rerank;
        let missing = || invalid("rerank is not configured");
        let provider = runtime.provider().ok_or_else(missing)?;
        let key = runtime.rerank_key_for(&self.ns).ok_or_else(missing)?;
        if rows.is_empty() {
            return Ok(());
        }
        let schema = search::schema_from_metadata(
            &json!({"schema":schema}),
            self.state.namespace_uses_search_store(&self.ns),
        );
        let attrs = default_rerank_attributes(&schema.full_text_attributes);
        if attrs.is_empty() {
            return Err(invalid("rerank requires full-text attributes"));
        }
        let docs = rows
            .iter()
            .enumerate()
            .map(|(i, row)| {
                let fields = attrs.iter().map(|k| (k.clone(), row[k].clone())).collect();
                RerankDocument {
                    id: i.to_string(),
                    fields: reranker_fields(&attrs, &fields, DEFAULT_MAX_CHARS),
                }
            })
            .collect::<Vec<_>>();
        let outcome = rerank_pool(
            runtime,
            provider,
            &key,
            text,
            question(DEFAULT_QUESTION).unwrap(),
            &docs,
            DEFAULT_DOCS_PER_CALL,
        )
        .await
        .map_err(|_| AppError::RerankUnavailable("rerank failed".into()))?;
        for (i, row) in rows.iter_mut().enumerate() {
            row["$score"] = json!(outcome
                .scores
                .get(&i.to_string())
                .copied()
                .unwrap_or_default())
        }
        rows.sort_by(|a, b| {
            b["$score"]
                .as_f64()
                .unwrap()
                .total_cmp(&a["$score"].as_f64().unwrap())
        });
        Ok(())
    }
}

fn encode(mut rows: Vec<Value>, format: Format, schema: Option<&Value>) -> Value {
    let mut names = BTreeSet::new();
    for row in &rows {
        if let Some(obj) = row.as_object() {
            names.extend(obj.keys().cloned())
        }
    }
    names.remove("id");
    let mut columns = Vec::new();
    for name in std::iter::once("id".to_string()).chain(names) {
        let field = schema.map(|s| &s[&name]).unwrap_or(&Value::Null);
        let ty = column_type(field, &rows, &name);
        let mut col = json!({"name":name,"type":ty});
        if matches!(format, Format::Columnar) {
            col["values"] = Value::Array(
                rows.iter_mut()
                    .map(|r| r.get_mut(&name).map(Value::take).unwrap_or_default())
                    .collect(),
            );
        }
        columns.push(col);
    }
    let mut result = json!({"row_count":rows.len()});
    result["columns"] = Value::Array(columns);
    if matches!(format, Format::Rows) {
        result["rows"] = Value::Array(rows)
    }
    result
}

pub(super) fn column_type<'a>(field: &'a Value, rows: &[Value], name: &str) -> &'a str {
    let ty = field["type"]
        .as_str()
        .or_else(|| field.as_str())
        .unwrap_or_else(
            || match rows.iter().map(|r| &r[name]).find(|v| !v.is_null()) {
                Some(Value::String(_)) => "string",
                Some(Value::Bool(_)) => "bool",
                Some(Value::Number(n)) if n.is_u64() => "uint64",
                Some(Value::Number(n)) if n.is_i64() => "int64",
                Some(Value::Number(_)) => "float64",
                Some(Value::Array(_)) => "array",
                Some(Value::Object(_)) => "object",
                _ => "null",
            },
        );
    match ty {
        "uint" => "uint64",
        "int" => "int64",
        other => other,
    }
}
