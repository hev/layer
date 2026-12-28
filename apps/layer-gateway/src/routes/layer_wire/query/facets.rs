use super::*;
use vectorstore_core::{
    capabilities::{Support, WireFeature},
    grouped_aggregate as group,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Facet {
    #[serde(default = "ten")]
    pub limit: u32,
    #[serde(default)]
    exclude_self: bool,
}

// Remove predicates, pruning empty logical nodes. Never descend into a
// comparison's operand (an In list is data, even if it looks like an AST).
fn without(filter: &Value, field: &str) -> Option<Value> {
    match filter[0].as_str() {
        Some("And" | "Or") if filter[1].is_array() => {
            let mut children = filter[1]
                .as_array()?
                .iter()
                .filter_map(|v| without(v, field))
                .collect::<Vec<_>>();
            match children.len() {
                0 => None,
                1 => children.pop(),
                _ => Some(json!([filter[0], children])),
            }
        }
        Some("Not") => without(&filter[1], field).map(|v| json!(["Not", v])),
        Some(name) if name == field => None,
        _ => Some(filter.clone()),
    }
}

impl Context {
    pub(super) async fn facets(&self, req: &Request) -> Result<Value, AppError> {
        let mut result = Map::new();
        let native = self
            .state
            .turbopuffer()
            .capabilities_for_namespace(&self.ns)
            .get(WireFeature::Aggregate)
            .support
            != Support::Unsupported;
        for (field, facet) in &req.facets {
            let mut body = json!({"consistency":{"level":req.consistency.unwrap_or_default()}});
            let filter = if facet.exclude_self {
                req.filters.as_ref().and_then(|v| without(v, field))
            } else {
                req.filters.clone()
            };
            if let Some(f) = filter {
                body["filters"] = f
            }
            let mut buckets = if native {
                let count = if field == "count" { "n" } else { "count" };
                body["aggregate_by"] = json!({(count):["Count"]});
                body["group_by"] = json!([field]);
                body["top_k"] = json!(10000);
                let (_, raw) = self.execute(body).await?;
                let groups = raw["aggregation_groups"]
                    .as_array()
                    .ok_or_else(|| AppError::Upstream("missing aggregation groups".into()))?;
                if groups.len() >= 10000 {
                    return Err(invalid("facet cardinality exceeds aggregation budget"));
                }
                groups
                    .iter()
                    .map(|g| json!({"value":g[field],"count":g[count]}))
                    .collect()
            } else {
                self.local_counts(body, field).await?
            };
            buckets.sort_by(|a, b| {
                b["count"]
                    .as_u64()
                    .cmp(&a["count"].as_u64())
                    .then_with(|| a["value"].to_string().cmp(&b["value"].to_string()))
            });
            buckets.truncate(facet.limit as usize);
            result.insert(field.clone(), Value::Array(buckets));
        }
        Ok(Value::Object(result))
    }

    // On stores lacking grouped counts, certify a complete bounded relation
    // with a sentinel row. Never aggregate a truncated page of query hits.
    async fn local_counts(&self, mut body: Value, field: &str) -> Result<Vec<Value>, AppError> {
        body["rank_by"] = json!(["id", "asc"]);
        body["include_attributes"] = json!([field]);
        body["top_k"] = json!(10000);
        let scope = format!("{}:{body}", self.ns);
        let (_, raw) = self.execute(body).await?;
        let rows = raw["rows"]
            .as_array()
            .ok_or_else(|| AppError::Upstream("missing facet rows".into()))?;
        let request = group::GroupRequest {
            group_by: vec![group::Dimension::Field {
                field: field.into(),
            }],
            expand: None,
            metrics: BTreeMap::from([("count".into(), group::Metric::Count)]),
            page_size: 10000,
            cursor: None,
        };
        let relation = group::RelationBinding {
            scope,
            read_boundary: "observed".into(),
            complete: rows.len() < 10000,
            consistency: group::ReadConsistency::ObservedScan,
        };
        let page = group::execute(rows, &request, &relation, group::Limits::default())
            .map_err(|e| invalid(format!("facet aggregation: {e:?}")))?;
        Ok(page
            .groups
            .into_iter()
            .map(|g| {
                let value = match &g.key[0] {
                    group::Key::Null => Value::Null,
                    group::Key::Bool(b) => json!(b),
                    group::Key::String(s) => json!(s),
                    group::Key::Number(n) => serde_json::from_str(n).unwrap(),
                };
                json!({"value":value,"count":g.aggregates["count"]})
            })
            .collect())
    }
}

#[test]
fn excludes_predicates_only() {
    let tree = json!([
        "And",
        [
            ["brand", "Eq", "x"],
            [
                "Or",
                [
                    ["Not", ["brand", "Eq", "y"]],
                    ["tags", "In", ["brand", "x"]]
                ]
            ]
        ]
    ]);
    assert_eq!(
        without(&tree, "brand"),
        Some(json!(["tags", "In", ["brand", "x"]]))
    );
}
