//! SQL names its resource in the body. Resolve the original caller's grant
//! before accessing metadata, explaining a plan or executing any retrieval leg.
mod rank;
use super::{
    documents::{self, Consistency},
    query, schema, INVALID_REQUEST, RANK_OFFSET_EXCEEDED, UNSUPPORTED_SQL,
};
use crate::{
    auth::{authorize_namespace, ApiScope, CallerGrant},
    error::AppError,
    routes::namespaces,
    AppState,
};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Extension, Json,
};
use layer_sql::{
    Column, Filter, Op, Order, Params, ProjectionExpr as Expr, ResultFormat, SelectPlan, SqlError,
    Statement,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeSet, HashSet},
    sync::Arc,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    sql: String,
    #[serde(default)]
    params: Params,
    #[serde(default)]
    format: ResultFormat,
    consistency: Option<Consistency>,
}

pub(super) async fn run(
    State(state): State<Arc<AppState>>,
    grant: Option<Extension<CallerGrant>>,
    headers: HeaderMap,
    Json(req): Json<Request>,
) -> Result<Response, AppError> {
    let window = query::max_window();
    let stmt = match layer_sql::parse_with_options(
        &req.sql,
        &req.params,
        layer_sql::Options {
            max_window: window.into(),
        },
    ) {
        Ok(s) => s,
        Err(e) => {
            let (status, code) = match e {
                SqlError::InvalidParams(_) => (StatusCode::BAD_REQUEST, INVALID_REQUEST),
                SqlError::UnsupportedSql { .. } => {
                    (StatusCode::UNPROCESSABLE_ENTITY, UNSUPPORTED_SQL)
                }
                SqlError::RankOffsetExceeded { .. } => {
                    (StatusCode::UNPROCESSABLE_ENTITY, RANK_OFFSET_EXCEEDED)
                }
            };
            return Ok((status, Json(json!({"error":e.to_string(),"code":code}))).into_response());
        }
    };
    let caller = grant.as_ref().map(|g| &g.0);
    let ns = match &stmt {
        Statement::ShowTables => {
            return Ok(Json(show(&state, caller, &req.format).await?).into_response())
        }
        Statement::Describe { namespace } => namespace,
        Statement::Explain(p) | Statement::Select(p) => &p.namespace,
    };
    if ns.is_empty() || matches!(ns.as_str(), "." | "..") || ns.contains(['/', '%', '\\', '?', '#'])
    {
        return Err(AppError::Validation("invalid namespace".into()));
    }
    super::write_uri(ns)?;
    authorize_namespace(&state, caller, ApiScope::Read, ns)?;
    if let Statement::Select(plan) | Statement::Explain(plan) = &stmt {
        if let Err(message) = validate(plan) {
            return Ok((
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({
                    "error":message,"code":UNSUPPORTED_SQL
                })),
            )
                .into_response());
        }
    }
    let value = match &stmt {
        Statement::ShowTables => unreachable!(),
        Statement::Describe { .. } => {
            let Json(meta) = schema::get(State(state), Path(ns.clone())).await?;
            let rows=meta["fields"].as_object().into_iter().flatten().map(|(name,f)| {
                 json!({"name":name,"type":f["type"],"schema":f,"profile":f["profile"]})
             }).collect();
            table(&req.format, &["name", "type", "schema", "profile"], rows)?
        }
        Statement::Explain(p) => {
            let mut plan = json!(p.explain());
            plan["store"] = json!({"name":state.store_for_namespace(ns),"kind":state.turbopuffer().capabilities_for_namespace(ns).kind});
            let mut gateway = vec![];
            if let Order::Ranked(rank) = &p.order_by {
                rank::stages(rank, &mut gateway)
            }
            if local_sort(p) {
                gateway.push("sort")
            }
            gateway.extend(["slice", "project"]);
            plan["gateway_stages"] = json!(gateway);
            let mut store = Vec::new();
            if p.filter.is_some() {
                store.push("filter");
            }
            store.push(if grouped(p) {
                "aggregate"
            } else {
                match p.order_by {
                    Order::Ranked(_) => "retrieve",
                    Order::Attributes(_) => "attribute_order",
                    Order::Unordered => "scan",
                }
            });
            plan["store_stages"] = json!(store);
            let mut result = table(&req.format, &["plan"], vec![json!({"plan":plan})])?;
            result
                .as_object_mut()
                .unwrap()
                .extend(plan.as_object().unwrap().clone());
            result
        }
        Statement::Select(p) => {
            let ctx = query::Context::new(state.clone(), ns.clone(), headers, None, grant, window)?;
            let exec = select(&state, &ctx, p, &req, window);
            if matches!(req.consistency, Some(Consistency::Strong)) {
                vectorstore_core::turbopuffer::scope_strong_ranked_reads(exec).await?
            } else {
                exec.await?
            }
        }
    };
    Ok(Json(value).into_response())
}

async fn show(
    state: &AppState,
    grant: Option<&CallerGrant>,
    format: &ResultFormat,
) -> Result<Value, AppError> {
    let mut params = namespaces::ListNamespacesQuery {
        prefix: None,
        cursor: None,
        page_size: Some(1000),
    };
    let mut rows = vec![];
    let mut seen = HashSet::new();
    loop {
        let page = namespaces::authorized_namespace_page(state, &params, grant).await?;
        for item in page["namespaces"].as_array().into_iter().flatten() {
            let name = item.as_str().or_else(|| item["id"].as_str());
            rows.push(json!({"table_name":name}));
        }
        let Some(cursor) = page["next_cursor"].as_str().filter(|s| !s.is_empty()) else {
            break;
        };
        if !seen.insert(cursor.to_owned()) {
            return Err(AppError::Upstream("namespace cursor repeated".into()));
        }
        params.cursor = Some(cursor.to_owned());
    }
    table(format, &["table_name"], rows)
}

fn table(format: &ResultFormat, names: &[&str], rows: Vec<Value>) -> Result<Value, AppError> {
    let fields = names
        .iter()
        .map(|n| (n.to_string(), n.to_string()))
        .collect::<Vec<_>>();
    encode(format, &fields, &Value::Null, rows)
}

fn encode(
    format: &ResultFormat,
    fields: &[(String, String)],
    schema: &Value,
    rows: Vec<Value>,
) -> Result<Value, AppError> {
    let columns = fields
        .iter()
        .map(|(source, name)| Column {
            name: name.clone(),
            data_type: query::column_type(&schema[source], &rows, source).into(),
        })
        .collect::<Vec<_>>();
    let cells = rows
        .into_iter()
        .map(|r| fields.iter().map(|(key, _)| r[key].clone()).collect())
        .collect();
    format
        .serialize_rows(&columns, cells)
        .map_err(|e| AppError::Upstream(e.to_string()))
}

fn predicate(f: &Filter) -> Value {
    use Filter::*;
    match f {
        And(a, b) => json!(["And", [predicate(a), predicate(b)]]),
        Or(a, b) => json!(["Or", [predicate(a), predicate(b)]]),
        Not(a) => json!(["Not", predicate(a)]),
        IsNull(k) => json!([k, "Eq", null]),
        In(k, v) => json!([k, "In", v]),
        Between(k, a, b) => json!(["And", [[k, "Gte", a], [k, "Lte", b]]]),
        Compare(k, op, v) => {
            let op = match op {
                Op::Eq => "Eq",
                Op::Ne => "NotEq",
                Op::Lt => "Lt",
                Op::Le => "Lte",
                Op::Gt => "Gt",
                Op::Ge => "Gte",
                Op::Glob => "Glob",
                Op::Regex => "Regex",
                Op::Contains => "Contains",
                Op::Like => {
                    let mut glob = String::new();
                    for c in v.as_str().unwrap_or_default().chars() {
                        match c {
                            '%' => glob.push('*'),
                            '_' => glob.push('?'),
                            '*' | '?' | '[' | ']' | '\\' => {
                                glob.push('\\');
                                glob.push(c)
                            }
                            _ => glob.push(c),
                        }
                    }
                    return json!([k, "Glob", glob]);
                }
            };
            json!([k, op, v])
        }
    }
}

fn grouped(p: &SelectPlan) -> bool {
    !p.group_by.is_empty()
        || p.projection
            .iter()
            .any(|x| matches!(x.expr, Expr::CountAll | Expr::Aggregate(..)))
}

// A rank projection names the retrieval that produced the scores. Never
// silently substitute the final fused score for an unrelated expression.
fn validate(plan: &SelectPlan) -> Result<(), &'static str> {
    let aggregate = grouped(plan);
    if aggregate && matches!(plan.order_by, Order::Ranked(_)) {
        return Err("Cannot rank aggregate groups");
    }
    for item in &plan.projection {
        match &item.expr {
            Expr::Aggregate(..) | Expr::CountAll => {}
            Expr::Column(k) if !aggregate || plan.group_by.contains(k) => {}
            _ if aggregate => return Err("Expected grouped columns or aggregates"),
            Expr::Rank(rank) if !matches!(&plan.order_by,Order::Ranked(r) if r==rank) => {
                return Err("Order by the projected rank expression or its alias")
            }
            Expr::Score if !matches!(plan.order_by, Order::Ranked(_)) => {
                return Err("SCORE() requires ranked ordering")
            }
            _ => {}
        }
    }
    Ok(())
}

fn local_sort(p: &SelectPlan) -> bool {
    matches!(&p.order_by, Order::Attributes(keys) if grouped(p) || keys.len() > 1)
}
fn source(expr: &Expr) -> String {
    match expr {
        Expr::Column(k) => k.clone(),
        Expr::Score | Expr::Rank(_) => "$score".into(),
        Expr::CountAll => "count(*)".into(),
        Expr::Aggregate(op, k) => format!("{}({k})", format!("{op:?}").to_lowercase()),
        Expr::Star => unreachable!(),
    }
}
fn sort_field(p: &SelectPlan, key: &str) -> String {
    p.projection
        .iter()
        .find(|x| x.alias.as_deref() == Some(key))
        .map(|x| source(&x.expr))
        .unwrap_or_else(|| key.to_owned())
}

async fn aggregate(
    ctx: &query::Context,
    p: &SelectPlan,
    mut body: Value,
) -> Result<Vec<Value>, AppError> {
    let mut metrics = Params::new();
    for item in &p.projection {
        let spec = match &item.expr {
            Expr::CountAll => json!(["Count"]),
            Expr::Aggregate(op, k) => json!([format!("{op:?}"), k]),
            _ => continue,
        };
        metrics.insert(source(&item.expr), spec);
    }
    if metrics.is_empty() {
        metrics.insert("count(*)".into(), json!(["Count"]));
    }
    body["aggregate_by"] = json!(metrics);
    if !p.group_by.is_empty() {
        body["group_by"] = json!(p.group_by);
        body["top_k"] = json!(10000);
    }
    let (_, mut result) = ctx.execute(body).await?;
    if p.group_by.is_empty() {
        if !result["aggregations"].is_object() {
            return Err(AppError::Upstream("missing aggregations".into()));
        }
        return Ok(vec![result["aggregations"].take()]);
    }
    let rows = result["aggregation_groups"]
        .as_array_mut()
        .ok_or_else(|| AppError::Upstream("missing aggregation groups".into()))?;
    if rows.len() >= 10000 {
        return Err(AppError::Validation(
            "group cardinality exceeds aggregation budget".into(),
        ));
    }
    Ok(std::mem::take(rows))
}

async fn select(
    state: &AppState,
    ctx: &query::Context,
    p: &SelectPlan,
    req: &Request,
    window: u32,
) -> Result<Value, AppError> {
    let ranked = matches!(p.order_by, Order::Ranked(_));
    let limit = p.limit.unwrap_or_else(|| {
        if ranked {
            u64::from(window) - p.offset
        } else {
            u64::MAX
        }
    });
    let depth = p.offset.saturating_add(limit);
    let schema = documents::fields(state, &p.namespace).await?;
    let mut body = json!({});
    if let Some(filter) = &p.filter {
        body["filters"] = predicate(filter)
    }
    let mut rows = if grouped(p) {
        if let Some(level) = req.consistency {
            body["consistency"] = json!({"level":level})
        }
        aggregate(ctx, p, body).await?
    } else {
        if let Some(level) = req.consistency {
            body["consistency"] = json!(level)
        }
        body["include_vectors"] = json!(p
            .projection
            .iter()
            .any(|x| matches!(&x.expr,Expr::Column(k) if documents::dense(k,&schema[k]))));
        if limit == 0 {
            vec![]
        } else if let Order::Ranked(rank) = &p.order_by {
            rank::retrieve(ctx, state, &schema, &body, rank, depth as u32, window).await?
        } else {
            if let Order::Attributes(keys) = &p.order_by {
                let first = &keys[0];
                body["rank_by"] = json!([
                    sort_field(p, &first.column),
                    if first.descending { "desc" } else { "asc" }
                ]);
            }
            // A second sort key can change which rows fall on the page.
            // Collect the complete relation in that case, then sort stably.
            let target = if local_sort(p) { u64::MAX } else { depth };
            let mut rows = Vec::new();
            while (rows.len() as u64) < target {
                // Leave room for the query route's lookahead row.
                body["limit"] = json!((target - rows.len() as u64).min(9999));
                let page = ctx.page(body.clone(), &schema).await?;
                rows.extend(page.rows);
                let Some(after) = page.pagination.get("after") else {
                    break;
                };
                if after == &body["after"] {
                    return Err(AppError::Upstream("scan cursor did not advance".into()));
                }
                body["after"] = after.clone();
            }
            rows
        }
    };
    if local_sort(p) {
        if let Order::Attributes(keys) = &p.order_by {
            for key in keys.iter().rev() {
                let name = sort_field(p, &key.column);
                rows.sort_by(|a, b| {
                    let order = vectorstore_core::search::compare_scalar(&a[&name], &b[&name]);
                    if key.descending {
                        order.reverse()
                    } else {
                        order
                    }
                })
            }
        }
    }
    let mut fields = vec![];
    for item in &p.projection {
        if item.expr == Expr::Star {
            let mut names = BTreeSet::new();
            for row in std::iter::once(&schema).chain(&rows) {
                for name in row.as_object().into_iter().flat_map(|obj| obj.keys()) {
                    if name != "id"
                        && !name.starts_with('$')
                        && !name.starts_with("_hevlayer_")
                        && !documents::dense(name, &schema[name])
                    {
                        names.insert(name.clone());
                    }
                }
            }
            fields.push(("id".into(), "id".into()));
            fields.extend(names.into_iter().map(|n| (n.clone(), n)));
        } else {
            let key = source(&item.expr);
            fields.push((key.clone(), item.alias.clone().unwrap_or(key)));
        }
    }
    let rows = rows
        .into_iter()
        .skip(p.offset as usize)
        .take(limit as usize)
        .collect();
    encode(&req.format, &fields, &schema, rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn like_escapes_literal_globs_and_between_is_inclusive() {
        let Statement::Select(p) = layer_sql::parse(
            "select * from docs where name like 'a*_%' and n between 1 and 5",
            &Params::new(),
        )
        .unwrap() else {
            panic!()
        };
        assert_eq!(
            predicate(p.filter.as_ref().unwrap()),
            json!([
                "And",
                [
                    ["name", "Glob", "a\\*?*"],
                    ["And", [["n", "Gte", 1], ["n", "Lte", 5]]]
                ]
            ])
        );
    }
}
