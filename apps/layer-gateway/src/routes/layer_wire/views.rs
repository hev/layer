//! Read-only layer-ui hosts. Only server-authored fields and operators reach the store.
use super::{RANK_OFFSET_EXCEEDED, VIEW_FILTER_DENIED};
use crate::{
    auth::ApiScope,
    error::AppError,
    routes::{metadata, query::query_ungrouped},
    AppState,
};
use axum::{
    body::to_bytes,
    extract::{Path, State},
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

#[derive(Debug, Clone, Default)]
pub struct Views(HashMap<String, View>);

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct View {
    namespace: String,
    name: String,
    modes: BTreeMap<Mode, Binding>,
    default_mode: Mode,
    #[serde(default)]
    fixed_filters: Vec<Predicate>,
    #[serde(default)]
    allowed_filters: Vec<String>,
    #[serde(default = "default_limit")]
    max_limit: usize,
    #[serde(default = "default_window")]
    max_window: usize,
    result: Projection,
    #[serde(default)]
    ui: Ui,
}
fn default_limit() -> usize {
    100
}
fn default_window() -> usize {
    1000
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum Mode {
    #[serde(alias = "keyword")]
    Bm25,
    #[serde(alias = "semantic")]
    Ann,
    #[serde(alias = "hybrid")]
    Hybrid,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Binding {
    Field(String),
    Fields {
        field: String,
        embedding_field: Option<String>,
    },
}
impl Binding {
    fn field(&self) -> &str {
        match self {
            Self::Field(f) | Self::Fields { field: f, .. } => f,
        }
    }
    fn embedding(&self) -> &str {
        match self {
            Self::Fields {
                embedding_field: Some(f),
                ..
            } => f,
            _ => self.field(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Projection {
    fields: Vec<String>,
    title: Option<String>,
    image: Option<String>,
    source: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Ui {
    layout: Option<String>,
    palette: Option<String>,
    appearance: Option<String>,
    #[serde(alias = "controls")]
    fields: HashMap<String, serde_json::Map<String, Value>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Predicate {
    field: String,
    op: String,
    value: Value,
}

impl Predicate {
    fn valid(&self) -> bool {
        let scalar = |v: &Value| !v.is_array() && !v.is_object();
        match self.op.as_str() {
            "In" | "NotIn" => self
                .value
                .as_array()
                .is_some_and(|a| !a.is_empty() && a.iter().all(scalar)),
            "Eq" | "NotEq" | "Gt" | "Gte" | "Lt" | "Lte" => scalar(&self.value),
            _ => false,
        }
    }
}

impl Views {
    pub fn parse(input: &str) -> Result<Self, String> {
        let list: Vec<View> = serde_yaml::from_str(input).map_err(|e| e.to_string())?;
        let mut views = HashMap::new();
        for v in list {
            let key = format!("{}/{}", v.namespace, v.name);
            let valid = |s: &String| !s.trim().is_empty() && !s.starts_with("_hevlayer_");
            let result = &v.result;
            if ApiScope::parse_view(&format!("view:{key}")).is_none()
                || !v.modes.contains_key(&v.default_mode)
                || v.modes
                    .values()
                    .any(|b| b.field().trim().is_empty() || b.embedding().trim().is_empty())
                || !(1..=100).contains(&v.max_limit)
                || !(1..=10000).contains(&v.max_window)
                || result.fields.is_empty()
                || !result.fields.iter().chain(&v.allowed_filters).all(valid)
                || [&result.title, &result.image, &result.source]
                    .into_iter()
                    .flatten()
                    .any(|f| f != "id" && !result.fields.contains(f))
                || v.fixed_filters
                    .iter()
                    .any(|p| !valid(&p.field) || !p.valid())
                || v.ui.fields.keys().any(|f| !v.allowed_filters.contains(f))
                || views.insert(key.clone(), v).is_some()
            {
                return Err(format!("invalid or duplicate view {key}"));
            }
        }
        Ok(Self(views))
    }

    fn get(&self, (ns, name): &(String, String)) -> Result<&View, AppError> {
        self.0
            .get(&format!("{ns}/{name}"))
            .ok_or_else(|| AppError::NotFound("unknown view".into()))
    }
}

pub(super) async fn bootstrap(
    State(state): State<Arc<AppState>>,
    Path(path): Path<(String, String)>,
) -> Result<Json<Value>, AppError> {
    let v = state.views.get(&path)?;
    let Json(meta) = metadata::get_namespace_metadata(
        State(state.clone()),
        Path(path.0),
        axum::extract::Query(HashMap::from([("field_stats".into(), "true".into())])),
    )
    .await?;
    let mut modes = vec![v.default_mode];
    modes.extend(v.modes.keys().copied().filter(|m| *m != v.default_mode));
    let query_field = v.modes[&v.default_mode].field();
    let mut fields = vec![];
    for name in v
        .result
        .fields
        .iter()
        .chain(&v.allowed_filters)
        .map(String::as_str)
        .chain([query_field])
    {
        if fields.iter().any(|f: &Value| f["name"] == name) {
            continue;
        }
        let schema = &meta["schema"][name];
        let ty = schema["type"]
            .as_str()
            .or_else(|| schema.as_str())
            .unwrap_or("string");
        let mut field = json!({"name":name,"type":ty,"filterable":v.allowed_filters.iter().any(|f|f==name),"searchable":name==query_field});
        if let Some(ui) = v.ui.fields.get(name) {
            field["ui"] = json!(ui)
        }
        let stats = &meta["layer"]["field_stats"]["fields"][name];
        if stats["distinct"]["value"].is_number() {
            let mut cardinality = stats["distinct"].clone();
            if stats["state"] != "exact" && cardinality["quality"] == "exact" {
                cardinality["quality"] = json!("estimate")
            }
            field["profile"] = json!({"cardinality":cardinality,"missingCount":stats["missing"],"statsState":stats["state"]});
        }
        fields.push(field);
    }
    let ui = &v.ui;
    let app = json!({"queryField":query_field,"filterFields":v.allowed_filters,"fields":v.result.fields,
        "titleField":v.result.title,"sourceField":v.result.source,"imageField":v.result.image,
        "layout":ui.layout.as_deref().unwrap_or("list"),"palette":ui.palette.as_deref().unwrap_or("turbopuffer"),
        "appearance":ui.appearance.as_deref().unwrap_or("dark"),"limit":v.max_limit.min(25),
        "modes":modes,"maxWindow":v.max_window});
    Ok(Json(
        json!({"protocol":1,"namespace":v.namespace,"fields":fields,"app":app,
        "capabilities":{"valueSearch":true,"valuePagination":true,"rankedPagination":true,
        "nativeEmbedding":modes.iter().any(|m|*m!=Mode::Bm25),"hybrid":modes.contains(&Mode::Hybrid)}}),
    ))
}

#[derive(Debug)]
pub(super) enum ViewError {
    FilterDenied,
    WindowExceeded,
    Gateway(AppError),
}
impl From<AppError> for ViewError {
    fn from(err: AppError) -> Self {
        Self::Gateway(err)
    }
}

impl IntoResponse for ViewError {
    fn into_response(self) -> Response {
        let (status, code, message) = match self {
            Self::Gateway(error) => return error.into_response(),
            Self::FilterDenied => (
                StatusCode::FORBIDDEN,
                VIEW_FILTER_DENIED,
                "filter is not allowed by this view",
            ),
            Self::WindowExceeded => (
                StatusCode::UNPROCESSABLE_ENTITY,
                RANK_OFFSET_EXCEEDED,
                "ranked page exceeds view window",
            ),
        };
        (status, Json(json!({"error":message,"code":code}))).into_response()
    }
}

type Reply<T> = Result<T, ViewError>;
fn invalid(message: &str) -> ViewError {
    AppError::Validation(message.into()).into()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Search {
    #[serde(default)]
    query: String,
    #[serde(default)]
    field: String,
    limit: usize,
    #[serde(default)]
    filters: Vec<Predicate>,
    mode: Option<Mode>,
    #[serde(default)]
    offset: usize,
    after: Option<Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Options {
    #[serde(default, rename = "query")]
    _query: String,
    #[serde(default, rename = "field")]
    _field: String,
    limit: usize,
    #[serde(default)]
    filters: Vec<Predicate>,
    facet: String,
    #[serde(default, rename = "valueQuery")]
    value_query: String,
    #[serde(default)]
    offset: usize,
}

fn typed(value: &Value, ty: &str) -> Reply<Value> {
    if value.is_null() {
        return Ok(Value::Null);
    }
    let text = value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string());
    match ty {
        "uint" | "uint64" => text.parse::<u64>().ok().map(Value::from),
        "int" | "int64" => text.parse::<i64>().ok().map(Value::from),
        "float" | "float64" => text
            .parse::<f64>()
            .ok()
            .filter(|n| n.is_finite())
            .map(Value::from),
        "bool" | "boolean" => value.as_bool().map(Value::from),
        "string" | "datetime" | "uuid" => value.as_str().map(Value::from),
        _ => None,
    }
    .ok_or_else(|| invalid("invalid filter value or field type"))
}

impl View {
    async fn filters(
        &self,
        state: &AppState,
        limit: usize,
        filters: &[Predicate],
        exclude: Option<&str>,
    ) -> Reply<Vec<Value>> {
        let allowed = |f: &str| self.allowed_filters.iter().any(|name| name == f);
        if exclude.is_some_and(|f| !allowed(f)) || filters.iter().any(|p| !allowed(&p.field)) {
            return Err(ViewError::FilterDenied);
        }
        if !(1..=self.max_limit).contains(&limit) {
            return Err(invalid("limit outside view bounds"));
        }
        let mut terms: Vec<_> = self
            .fixed_filters
            .iter()
            .map(|p| json!([p.field, p.op, p.value]))
            .collect();
        if filters.is_empty() {
            return Ok(terms);
        }
        let meta = state
            .turbopuffer()
            .head_namespace(&self.namespace)
            .await
            .map_err(|_| AppError::Upstream("cannot read filter schema".into()))?;
        for p in filters {
            if !p.valid() {
                return Err(invalid("invalid filter"));
            }
            if Some(p.field.as_str()) == exclude {
                continue;
            }
            let field = &meta.raw["schema"][&p.field];
            let ty = field["type"]
                .as_str()
                .or_else(|| field.as_str())
                .ok_or_else(|| invalid("unknown filter field"))?;
            let value = match p.value.as_array() {
                Some(items) => {
                    Value::Array(items.iter().map(|v| typed(v, ty)).collect::<Reply<_>>()?)
                }
                None => typed(&p.value, ty)?,
            };
            terms.push(json!([p.field, p.op, value]));
        }
        Ok(terms)
    }

    async fn execute(
        &self,
        state: &Arc<AppState>,
        mut body: Value,
        terms: &[Value],
    ) -> Reply<Value> {
        match terms {
            [] => {}
            [term] => body["filters"] = term.clone(),
            _ => body["filters"] = json!(["And", terms]),
        }
        let uri = format!("/v2/namespaces/{}/query", self.namespace)
            .parse()
            .map_err(|_| invalid("invalid namespace"))?;
        let response = query_ungrouped(
            state.clone(),
            self.namespace.clone(),
            uri,
            HeaderMap::new(),
            body,
        )
        .await?;
        if !response.status().is_success() {
            return Err(AppError::Upstream("view query failed".into()).into());
        }
        let bad = || AppError::Upstream("invalid view query response".into());
        let bytes = to_bytes(response.into_body(), 64 * 1024 * 1024)
            .await
            .map_err(|_| bad())?;
        serde_json::from_slice(&bytes).map_err(|_| bad().into())
    }
}

pub(super) async fn query(
    State(state): State<Arc<AppState>>,
    Path(path): Path<(String, String)>,
    Json(req): Json<Search>,
) -> Reply<Json<Value>> {
    let view = state.views.get(&path)?;
    let ranked = !req.query.trim().is_empty();
    let mode = req.mode.unwrap_or(view.default_mode);
    let binding = view
        .modes
        .get(&mode)
        .ok_or_else(|| invalid("unsupported view mode"))?;
    if !req.field.is_empty()
        && req.field != view.modes[&view.default_mode].field()
        && req.field != binding.field()
    {
        return Err(invalid("invalid query field"));
    }
    if ranked && req.offset.saturating_add(req.limit) > view.max_window {
        return Err(ViewError::WindowExceeded);
    }
    let mut terms = view.filters(&state, req.limit, &req.filters, None).await?;
    if let Some(id) = req.after {
        if ranked || vectorstore_core::models::id_from_wire(&id).is_none() {
            return Err(invalid("invalid browse cursor"));
        }
        terms.push(json!(["id", "Gt", id]));
    }
    if !ranked && req.offset != 0 {
        return Err(invalid("browse uses after"));
    }
    let end = req.offset + req.limit;
    // Keep the fusion pool stable across pages. A deeper second leg could otherwise
    // move a document across an already returned page boundary.
    let depth = if !ranked {
        end + 1
    } else if mode == Mode::Hybrid {
        view.max_window
    } else {
        (end + 1).min(view.max_window)
    };
    let leg = |rank: Value| {
        view.execute(
            &state,
            json!({"rank_by":rank,"include_attributes":view.result.fields,"top_k":depth}),
            &terms,
        )
    };
    let keyword = || leg(json!([binding.field(), "BM25", req.query]));
    let semantic = || leg(json!([binding.embedding(), "ANN", ["Embed", req.query]]));
    let mut result = match (ranked, mode) {
        (false, _) => leg(json!(["id", "asc"])).await?,
        (_, Mode::Bm25) => keyword().await?,
        (_, Mode::Ann) => semantic().await?,
        (_, Mode::Hybrid) => {
            let (a, b) = tokio::try_join!(keyword(), semantic())?;
            json!({"rows":vectorstore_core::turbopuffer::rrf_fuse(&[a,b],60.,&[1.,1.])})
        }
    };
    let rows = result["rows"]
        .as_array_mut()
        .ok_or_else(|| AppError::Upstream("missing view rows".into()))?;
    let more = rows.len() > end && (!ranked || end < view.max_window);
    rows.truncate(end);
    rows.drain(..req.offset.min(rows.len()));
    for row in rows.iter_mut() {
        let obj = row.as_object_mut().ok_or_else(|| invalid("invalid row"))?;
        obj.retain(|key, _| key == "id" || view.result.fields.contains(key));
    }
    let after = (!ranked && more).then(|| rows.last().unwrap()["id"].clone());
    let mut response = json!({"rows":rows,"after":after,"ranked":ranked,"limit":req.limit});
    if ranked {
        response["offset"] = json!(req.offset);
        response["hasMore"] = json!(more);
        response["maxWindow"] = json!(view.max_window);
    }
    Ok(Json(response))
}

pub(super) async fn values(
    State(state): State<Arc<AppState>>,
    Path(path): Path<(String, String)>,
    Json(req): Json<Options>,
) -> Reply<Json<Value>> {
    let view = state.views.get(&path)?;
    // The list picker requests 100 options even when the result page is smaller.
    let limit = req.limit.min(view.max_limit);
    let terms = view
        .filters(&state, limit, &req.filters, Some(&req.facet))
        .await?;
    let count = if req.facet == "n" { "count" } else { "n" };
    const GROUP_LIMIT: usize = 10000;
    let result = view
        .execute(
            &state,
            json!({"group_by":[req.facet],"aggregate_by":{(count):["Count"]},"top_k":GROUP_LIMIT}),
            &terms,
        )
        .await?;
    let groups = result["aggregation_groups"]
        .as_array()
        .ok_or_else(|| AppError::Upstream("missing groups".into()))?;
    let needle = req.value_query.to_lowercase();
    let mut matches = Vec::new();
    for group in groups {
        let v = &group[&req.facet];
        if v.is_null() {
            continue;
        }
        let label = v
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| v.to_string());
        if label.to_lowercase().contains(&needle) {
            matches.push((label, json!({"v":v,"n":group[count]})))
        }
    }
    matches.sort_by(|a, b| a.0.cmp(&b.0));
    let total = matches.len();
    // Truncation signals an incomplete group universe. The UI uses total for ordinary paging.
    let page: Vec<_> = matches
        .into_iter()
        .skip(req.offset)
        .take(limit)
        .map(|(_, item)| item)
        .collect();
    Ok(Json(
        json!({"values":page,"total":total,"truncated":groups.len()>=GROUP_LIMIT,"scope":"filters"}),
    ))
}

pub(crate) fn view_scope(method: &Method, path: &str) -> Option<ApiScope> {
    let segments = path.split('/').collect::<Vec<_>>();
    let ["", "layer", "v0", "namespaces", ns, "views", name, op] = segments.as_slice() else {
        return None;
    };
    match (method, *op) {
        (&Method::POST, "bootstrap" | "query" | "values") | (&Method::GET, "bootstrap") => {
            ApiScope::parse_view(&format!("view:{ns}/{name}"))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declarative_modes_defaults_and_validation() {
        let yaml="- name: shop\n  namespace: ns\n  modes: {keyword: title, semantic: description, hybrid: {field: title, embedding_field: description}}\n  default_mode: keyword\n  result: {fields: [title]}\n";
        let views = Views::parse(yaml).unwrap();
        let v = &views.0["ns/shop"];
        assert_eq!(v.max_window, 1000);
        assert_eq!(v.modes[&Mode::Hybrid].embedding(), "description");
        for bad in [
            yaml.repeat(2),
            yaml.replace("keyword: title, ", ""),
            yaml.replace("[title]", "[]"),
            format!("{yaml}  max_limit: 0"),
            format!("{yaml}  max_window: 0"),
            format!("{yaml}  fixed_filter: []"),
            format!("{yaml}  fixed_filters: [{{field: a, op: Or, value: true}}]"),
        ] {
            assert!(Views::parse(&bad).is_err(), "{bad}");
        }
    }
    #[test]
    fn numeric_strings_are_parsed_without_float_round_trip() {
        assert_eq!(
            typed(&json!(u64::MAX.to_string()), "uint").unwrap(),
            json!(u64::MAX)
        );
        assert!(typed(&json!("-1"), "uint").is_err());
    }
}
