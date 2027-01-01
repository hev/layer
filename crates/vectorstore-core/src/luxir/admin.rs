//! Namespace administration routes served by the adapter rather than
//! forwarded: metadata `PATCH` (pinning), `explain_query` and
//! `_debug/recall`.
use super::{
    invalid, is_not_found, keys, limit, names, wire, LuxirClient, Result, TurbopufferError,
};
use serde_json::{json, Map, Value};
use std::cell::RefCell;

/// Collection holding each namespace's metadata `pinning` configuration.
/// Like [`super::META_COLLECTION`], its name contains `__`, so it never maps
/// to a namespace.
pub const PINNING_COLLECTION: &str = "hevlayer__pinning";
/// Query vectors `_debug/recall` samples when the request omits `num`.
const DEFAULT_RECALL_QUERIES: u64 = 10;
const MAX_RECALL_QUERIES: u64 = 100;

tokio::task_local! {
    /// Native `_search` bodies issued while an `explain_query` runs.
    static EXPLAIN: RefCell<Vec<Value>>;
}

/// Record a native search body when an `explain_query` is in progress.
pub(super) fn record_search(body: &Value) {
    let _ = EXPLAIN.try_with(|plan| plan.borrow_mut().push(body.clone()));
}

/// Normalize a wire `pinning` value: `None` clears pinning.
fn pinning_config(value: &Value) -> Result<Option<Value>> {
    match value {
        Value::Null | Value::Bool(false) => Ok(None),
        Value::Bool(true) => Ok(Some(json!({"replicas": 1}))),
        Value::Object(object) => {
            keys(value, &["replicas"])?;
            let replicas = match object.get("replicas") {
                None | Some(Value::Null) => 1,
                Some(replicas) => replicas
                    .as_u64()
                    .filter(|n| *n >= 1)
                    .ok_or_else(|| invalid("pinning.replicas must be an integer >= 1"))?,
            };
            Ok(Some(json!({"replicas": replicas})))
        }
        _ => Err(invalid(
            "pinning must be null, a boolean or an object with replicas",
        )),
    }
}

/// Recursively require the exact top-k on every native kNN clause.
fn exact_knn(body: &mut Value) {
    match body {
        Value::Object(object) => {
            for (key, value) in object.iter_mut() {
                if key == "knn" {
                    if let Some(knn) = value.as_object_mut() {
                        knn.insert("exact".into(), json!(true));
                    }
                }
                exact_knn(value);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(exact_knn),
        _ => {}
    }
}

impl LuxirClient {
    async fn ensure_pinning_collection(&self) -> Result<()> {
        let create = json!({
            "name": PINNING_COLLECTION,
            "schema": {"fields": {"pinning": {"type": "string", "index": "none"}}},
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

    pub(super) async fn get_pinning(&self, namespace: &str) -> Result<Option<Value>> {
        let request = json!({
            "query": {"any_of": {"field": "id", "values": [namespace]}},
            "fields": ["pinning"],
            "limit": 1,
            "document_format": "rows",
        });
        match self
            .request(
                reqwest::Method::POST,
                self.url(Some(PINNING_COLLECTION), "_search")?,
                Some(&request),
            )
            .await
        {
            Ok(response) => response["docs"]
                .as_array()
                .and_then(|docs| docs.first())
                .and_then(|doc| doc["pinning"].as_str())
                .map(|text| {
                    serde_json::from_str(text)
                        .map_err(|_| TurbopufferError::Other("luxir stored invalid pinning".into()))
                })
                .transpose(),
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(super) async fn put_pinning(&self, namespace: &str, pinning: Option<&Value>) -> Result<()> {
        if pinning.is_none() && self.get_pinning(namespace).await?.is_none() {
            return Ok(());
        }
        self.ensure_pinning_collection().await?;
        let update = match pinning {
            None => json!({"delete_ids": [namespace], "all_or_none": true, "commit": {}}),
            Some(pinning) => json!({
                "docs": [{"id": namespace, "pinning": pinning.to_string()}],
                "all_or_none": true,
                "commit": {},
            }),
        };
        self.request(
            reqwest::Method::POST,
            self.url(Some(PINNING_COLLECTION), "_update")?,
            Some(&update),
        )
        .await
        .map(|_| ())
    }

    /// `GET .../metadata`: the stats-derived metadata plus `pinning` when set.
    /// A Luxir install serves every namespace from local storage, so the
    /// configured replicas are always reported ready.
    pub(super) async fn wire_metadata(&self, namespace: &str) -> Result<Value> {
        let mut metadata = self.metadata(namespace).await?;
        if let Some(stored) = self.get_pinning(namespace).await? {
            let replicas = stored["replicas"].as_u64().unwrap_or(1);
            metadata["pinning"] = json!({
                "replicas": replicas,
                "status": {
                    "updated_at": stored["updated_at"],
                    "ready_replicas": replicas,
                    "utilization": 0.0,
                },
            });
        }
        Ok(metadata)
    }

    /// `PATCH .../metadata`: turbopuffer's only patchable field is `pinning`.
    pub(super) async fn patch_metadata(&self, namespace: &str, body: &Value) -> Result<Value> {
        self.existing_schema(namespace).await?;
        let object = body
            .as_object()
            .ok_or_else(|| invalid("metadata patch must be a JSON object"))?;
        for key in object.keys() {
            if key != "pinning" {
                return Err(invalid(&format!("unknown metadata field '{key}'")));
            }
        }
        if let Some(value) = object.get("pinning") {
            let config = pinning_config(value)?.map(|mut config| {
                config["updated_at"] =
                    json!(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
                config
            });
            self.put_pinning(namespace, config.as_ref()).await?;
        }
        self.wire_metadata(namespace).await
    }

    /// `explain_query`: run the translated read and report, as
    /// `plan_text`, every native Luxir `_search` request it issued in order.
    pub(super) async fn explain_query(&self, namespace: &str, body: &Value) -> Result<Value> {
        let collection = names::collection(namespace)?;
        let (result, plan) = EXPLAIN
            .scope(RefCell::new(Vec::new()), async {
                let result = self.query_body(namespace, body).await;
                (result, EXPLAIN.with(|plan| plan.take()))
            })
            .await;
        result?;
        let mut text = format!(
            "hev layer luxir adapter: namespace {namespace:?} -> collection {collection:?}, {} native request(s)",
            plan.len()
        );
        for (index, request) in plan.iter().enumerate() {
            text.push_str(&format!(
                "\n{}. POST /collections/{collection}/_search {}",
                index + 1,
                request
            ));
        }
        Ok(json!({"plan_text": text}))
    }

    /// `_debug/recall`: compare each ANN top-k against the exact top-k
    /// (`knn.exact`) for the same query vector and filters.
    pub(super) async fn recall(&self, namespace: &str, body: &Value) -> Result<Value> {
        keys(
            body,
            &["num", "top_k", "filters", "include_ground_truth", "rank_by"],
        )?;
        let schema = self.existing_schema(namespace).await?;
        let top_k = limit(body, "top_k", 10)?;
        let include_ground_truth = match body.get("include_ground_truth") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(flag)) => *flag,
            Some(_) => return Err(invalid("include_ground_truth must be a boolean")),
        };
        let num = match body.get("num") {
            None | Some(Value::Null) => None,
            Some(value) => Some(
                value
                    .as_u64()
                    .filter(|n| (1..=MAX_RECALL_QUERIES).contains(n))
                    .ok_or_else(|| {
                        invalid(&format!(
                            "num must be an integer in 1..={MAX_RECALL_QUERIES}"
                        ))
                    })?,
            ),
        };
        let filters = body.get("filters").filter(|f| !f.is_null());
        let mut queries: Vec<(String, Value)> = Vec::new();
        if let Some(rank_by) = body.get("rank_by").filter(|r| !r.is_null()) {
            if num.is_some_and(|n| n != 1) {
                return Err(invalid("num must be null or 1 when rank_by is set"));
            }
            match rank_by.as_array().map(Vec::as_slice) {
                Some([Value::String(field), Value::String(op), vector])
                    if op == "ANN" && schema.metric(field).is_some() =>
                {
                    queries.push((field.clone(), vector.clone()));
                }
                _ => {
                    return Err(invalid(
                        "recall evaluates rank_by [vector_attribute, \"ANN\", vector] only",
                    ))
                }
            }
        } else {
            let field = schema
                .vector_fields()
                .map(|(name, _, _)| name.clone())
                .find(|name| name == "vector")
                .or_else(|| schema.vector_fields().next().map(|(n, _, _)| n.clone()))
                .ok_or_else(|| invalid("namespace has no vector attribute"))?;
            // Deterministic sample: the stored vectors of the first documents
            // in id order.
            let sample = json!({
                "query": {"all": true},
                "sort": "id",
                "fields": wire::all_fields(&schema),
                "limit": num.unwrap_or(DEFAULT_RECALL_QUERIES),
                "document_format": "rows",
            });
            let response = self.search(namespace, sample).await?;
            for doc in response["docs"].as_array().into_iter().flatten() {
                let doc = wire::decode_doc(doc.clone(), &schema);
                if let Some(vector) = doc.get(&field).filter(|v| v.is_array()) {
                    queries.push((field.clone(), vector.clone()));
                }
            }
        }
        let (mut recall_sum, mut exact_sum, mut ann_sum) = (0.0, 0usize, 0usize);
        let mut ground_truth = Vec::new();
        for (field, vector) in &queries {
            let mut query = json!({"rank_by": [field, "ANN", vector], "top_k": top_k});
            if let Some(filters) = filters {
                query["filters"] = filters.clone();
            }
            let ann = wire::top_docs(&query, &schema)?;
            let ann_rows =
                wire::rows(&self.search(namespace, ann.body).await?, &schema, ann.score)?;
            if include_ground_truth {
                query["include_attributes"] = json!([field]);
            }
            let mut exact = wire::top_docs(&query, &schema)?;
            exact_knn(&mut exact.body);
            let exact_rows = wire::rows(
                &self.search(namespace, exact.body).await?,
                &schema,
                exact.score,
            )?;
            let ann_ids: std::collections::HashSet<String> =
                ann_rows.iter().map(|row| row["id"].to_string()).collect();
            let found = exact_rows
                .iter()
                .filter(|row| ann_ids.contains(&row["id"].to_string()))
                .count();
            recall_sum += if exact_rows.is_empty() {
                1.0
            } else {
                found as f64 / exact_rows.len() as f64
            };
            exact_sum += exact_rows.len();
            ann_sum += ann_rows.len();
            if include_ground_truth {
                ground_truth.push(json!({"query_vector": vector, "nearest_neighbors": exact_rows}));
            }
        }
        let n = queries.len().max(1) as f64;
        let mut out = Map::new();
        out.insert(
            "avg_recall".into(),
            json!(if queries.is_empty() {
                1.0
            } else {
                recall_sum / n
            }),
        );
        out.insert("avg_exhaustive_count".into(), json!(exact_sum as f64 / n));
        out.insert("avg_ann_count".into(), json!(ann_sum as f64 / n));
        if include_ground_truth {
            out.insert("ground_truth".into(), Value::Array(ground_truth));
        }
        Ok(Value::Object(out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinning_config_follows_turbopuffer_patch_grammar() {
        assert_eq!(pinning_config(&Value::Null).unwrap(), None);
        assert_eq!(pinning_config(&json!(false)).unwrap(), None);
        assert_eq!(
            pinning_config(&json!(true)).unwrap(),
            Some(json!({"replicas": 1}))
        );
        assert_eq!(
            pinning_config(&json!({})).unwrap(),
            Some(json!({"replicas": 1}))
        );
        assert_eq!(
            pinning_config(&json!({"replicas": 3})).unwrap(),
            Some(json!({"replicas": 3}))
        );
        assert!(pinning_config(&json!({"replicas": 0})).is_err());
        assert!(pinning_config(&json!("yes")).is_err());
        assert!(pinning_config(&json!({"replicas": 1, "region": "x"})).is_err());
    }

    #[test]
    fn exact_knn_marks_nested_knn_clauses() {
        let mut body = json!({"query": {"boolean": {"must": [{"knn": {"field": "v", "k": 3}}]}}});
        exact_knn(&mut body);
        assert_eq!(body["query"]["boolean"]["must"][0]["knn"]["exact"], true);
    }

    #[tokio::test]
    async fn record_search_only_records_inside_explain_scope() {
        record_search(&json!({"outside": true}));
        let plan = EXPLAIN
            .scope(RefCell::new(Vec::new()), async {
                record_search(&json!({"inside": 1}));
                record_search(&json!({"inside": 2}));
                EXPLAIN.with(|plan| plan.take())
            })
            .await;
        assert_eq!(plan, vec![json!({"inside": 1}), json!({"inside": 2})]);
    }
}
