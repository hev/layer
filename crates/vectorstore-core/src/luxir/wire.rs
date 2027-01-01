//! Turbopuffer query/write bodies <-> Luxir `_search` / `_update` bodies.
use super::filter;
use super::schema::{FieldKind, Scalar, Schema};
use super::{invalid, keys, limit, names, unsupported, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Map, Value};

fn native(attribute: &str) -> String {
    names::field(attribute).unwrap_or_else(|_| attribute.to_owned())
}

/// How a Luxir `_score_` becomes the wire `$dist`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Score {
    /// Dense ANN: convert the similarity back to the metric's distance.
    Distance(Metric),
    /// BM25 and RRF: the relevance score, higher is better.
    Relevance,
    /// Ordered by an attribute: no `$dist`.
    None,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Metric {
    Cosine,
    Ip,
    L2,
}

pub(super) struct Request {
    pub body: Value,
    pub score: Score,
    /// Set when the query uses a single-clause field sort (the `soleColumn`
    /// fast path). The caller is responsible for tie-breaking and stripping
    /// the sort attribute when it was added to the projection.
    pub field_sort: Option<FieldSort>,
    /// Extra query vectors for multi-vector kNN MaxSim. The first query
    /// vector is in `body.query.knn.query`; these are the remaining ones.
    /// The caller runs one kNN per vector and merges by best distance.
    pub extra_query_vectors: Vec<Value>,
    /// Scalar weight applied to this leg's score before combining (default 1.0).
    pub weight: f64,
}

/// Metadata for a single-clause field sort (non-id `rank_by: [field, dir]`).
pub(super) struct FieldSort {
    pub attribute: String,
    pub direction: String,
    pub native_field: String,
    pub added_to_fields: bool,
}

/// Every stored attribute: `*` covers scalars, vectors are named.
pub(super) fn all_fields(schema: &Schema) -> Value {
    let mut fields = vec![json!("*")];
    fields.extend(
        schema
            .vector_fields()
            .map(|(name, _, _)| json!(native(name))),
    );
    Value::Array(fields)
}

/// Named attributes plus `id`; names the namespace never stored are
/// omitted from rows, as on turbopuffer.
pub(super) fn named_fields(names: &[String], schema: &Schema) -> Value {
    let mut fields = vec![json!("id")];
    for name in names {
        if name != "id" && schema.fields.contains_key(name) {
            fields.push(json!(native(name)));
        }
    }
    Value::Array(fields)
}

fn projection(body: &Value, schema: &Schema) -> Result<Value> {
    let include = body.get("include_attributes");
    let exclude = body.get("exclude_attributes");
    match (include, exclude) {
        (Some(i), Some(e)) if !i.is_null() && !e.is_null() => Err(invalid(
            "include_attributes and exclude_attributes are mutually exclusive",
        )),
        (_, Some(Value::Array(excluded))) => {
            let excluded: Vec<&str> = excluded.iter().filter_map(Value::as_str).collect();
            let names: Vec<String> = schema
                .fields
                .keys()
                .filter(|name| !excluded.contains(&name.as_str()))
                .cloned()
                .collect();
            Ok(named_fields(&names, schema))
        }
        (_, Some(e)) if !e.is_null() => Err(invalid("exclude_attributes must be an array")),
        (None | Some(Value::Null) | Some(Value::Bool(false)), _) => Ok(json!(["id"])),
        (Some(Value::Bool(true)), _) => Ok(all_fields(schema)),
        (Some(Value::Array(fields)), _) if fields.iter().all(Value::is_string) => {
            let names: Vec<String> = fields
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            Ok(named_fields(&names, schema))
        }
        _ => Err(invalid("invalid include_attributes")),
    }
}

pub(super) fn consistency(value: Option<&Value>) -> Result<()> {
    match value {
        None | Some(Value::Null) => Ok(()),
        Some(value) => {
            keys(value, &["level"])?;
            match value.get("level").and_then(Value::as_str) {
                // Luxir commits every write before acknowledging it, so
                // every read is strongly consistent.
                None | Some("strong") | Some("eventual") => Ok(()),
                Some(_) => Err(invalid("consistency.level must be strong or eventual")),
            }
        }
    }
}

fn vector(values: &Value) -> Result<Vec<Value>> {
    let vector = match values {
        Value::Array(vector) => vector,
        // A query vector may use the write encoding: base64 little-endian f32.
        Value::String(_) => return write_vector(values),
        _ => return Err(invalid("invalid vector")),
    };
    if vector.first().and_then(Value::as_str) == Some("Embed") {
        return Err(unsupported("embed"));
    }
    if vector.first().is_some_and(Value::is_array) {
        return Err(unsupported("multivector"));
    }
    if vector.is_empty()
        || !vector.iter().all(|v| {
            v.as_f64()
                .is_some_and(|f| f.is_finite() && (f as f32).is_finite())
        })
    {
        return Err(invalid("invalid vector"));
    }
    Ok(vector.clone())
}

/// Whether a query asks for `vector_encoding: "base64"` results. Query
/// vectors are accepted in either encoding regardless.
pub(super) fn vector_encoding(body: &Value) -> Result<bool> {
    match body.get("vector_encoding") {
        None | Some(Value::Null) => Ok(false),
        Some(Value::String(encoding)) if encoding == "float" => Ok(false),
        Some(Value::String(encoding)) if encoding == "base64" => Ok(true),
        Some(_) => Err(invalid("vector_encoding must be \"float\" or \"base64\"")),
    }
}

/// Re-encode the vector attributes of result rows as standard base64
/// little-endian float32, the same encoding writes accept. Luxir stores every
/// vector as float32, including `f16` declarations, so the bytes are float32.
pub(super) fn encode_row_vectors(rows: &mut [Value], schema: &Schema) {
    let encode = |value: &Value| -> Option<Value> {
        let mut bytes = Vec::new();
        for x in value.as_array()? {
            bytes.extend_from_slice(&(x.as_f64()? as f32).to_le_bytes());
        }
        Some(Value::String(STANDARD.encode(bytes)))
    };
    for row in rows {
        let Some(object) = row.as_object_mut() else {
            continue;
        };
        for (name, kind) in &schema.fields {
            let FieldKind::Vector { multi, .. } = kind else {
                continue;
            };
            let Some(value) = object.get_mut(name) else {
                continue;
            };
            let encoded = if *multi {
                value
                    .as_array()
                    .and_then(|vectors| vectors.iter().map(encode).collect::<Option<Vec<_>>>())
                    .map(Value::Array)
            } else {
                encode(value)
            };
            if let Some(encoded) = encoded {
                *value = encoded;
            }
        }
    }
}

/// The SDK serializes write vectors as little-endian float32 bytes.
pub(super) fn write_vector(value: &Value) -> Result<Vec<Value>> {
    let Some(encoded) = value.as_str() else {
        return vector(value);
    };
    let error = || invalid("invalid base64 float32 vector");
    let bytes = STANDARD.decode(encoded).map_err(|_| error())?;
    let (floats, remainder) = bytes.as_chunks::<4>();
    if floats.is_empty() || !remainder.is_empty() {
        return Err(error());
    }
    floats
        .iter()
        .map(|bytes| {
            let value = f32::from_le_bytes(*bytes);
            value
                .is_finite()
                .then(|| json!(value as f64))
                .ok_or_else(error)
        })
        .collect()
}

/// One ranked query: `rank_by` + `top_k` + `filters` + projection.
pub(super) struct PerGroupLimit {
    pub attributes: Vec<String>,
    pub total: usize,
    per_group: usize,
}

impl PerGroupLimit {
    pub fn parse(body: &Value, schema: &Schema) -> Result<Option<Self>> {
        let Some(spec) = body.get("limit").filter(|value| value.is_object()) else {
            return Ok(None);
        };
        keys(spec, &["per", "total"])?;
        let per = &spec["per"];
        keys(per, &["attributes", "limit"])?;
        let attributes = per["attributes"]
            .as_array()
            .filter(|array| !array.is_empty())
            .ok_or_else(|| invalid("limit.per.attributes must be a nonempty array"))?;
        let mut fields = Vec::new();
        for attribute in attributes {
            let name = attribute
                .as_str()
                .ok_or_else(|| invalid("limit.per.attributes must contain attribute names"))?;
            if fields.iter().any(|field| field == name) {
                return Err(invalid("limit.per.attributes repeats an attribute"));
            }
            if name != "id"
                && !matches!(
                    schema.fields.get(name),
                    Some(FieldKind::Scalar { multi: false, .. })
                )
            {
                return Err(invalid("limit.per.attributes must name scalar attributes"));
            }
            fields.push(name.to_owned());
        }
        if per["limit"].is_null() || spec["total"].is_null() {
            return Err(invalid("limit.per.limit and limit.total are required"));
        }
        Ok(Some(Self {
            attributes: fields,
            total: limit(spec, "total", 10)? as usize,
            per_group: limit(per, "limit", 10)? as usize,
        }))
    }

    pub fn select(&self, rows: Vec<Value>, added: &[&String]) -> Vec<Value> {
        let mut counts = std::collections::HashMap::new();
        rows.into_iter()
            .filter_map(|mut row| {
                let key = self
                    .attributes
                    .iter()
                    .map(|name| row[name].clone())
                    .collect::<Vec<_>>();
                let count = counts.entry(key).or_insert(0);
                if *count >= self.per_group {
                    return None;
                }
                *count += 1;
                for name in added {
                    row.as_object_mut().unwrap().remove(*name);
                }
                Some(row)
            })
            .take(self.total)
            .collect()
    }
}

pub(super) fn group_by(value: Option<&Value>) -> Result<Vec<(&str, &str, bool)>> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(Vec::new());
    };
    let groups = value
        .as_array()
        .filter(|groups| !groups.is_empty())
        .ok_or_else(|| {
            invalid("group_by must hold one or more attributes or grouping expressions")
        })?;
    if groups.len() > 16 {
        return Err(invalid("group_by holds at most 16 attributes"));
    }
    groups
        .iter()
        .map(|group| {
            if let Some(field) = group.as_str() {
                return Ok((field, field, false));
            }
            if let Some(aliases) = group.as_object().filter(|aliases| aliases.len() == 1) {
                let (alias, expr) = aliases.iter().next().unwrap();
                if let Some([op, field]) = expr.as_array().map(Vec::as_slice) {
                    if let ("ForEachUnique", Some(field)) =
                        (op.as_str().unwrap_or(""), field.as_str())
                    {
                        return Ok((alias.as_str(), field, true));
                    }
                }
            }
            Err(invalid("invalid group_by expression"))
        })
        .collect()
}

pub(super) fn filtered_patch(body: &Value) -> Result<Option<(&Value, &Value)>> {
    let Some(spec) = body.get("patch_by_filter").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    keys(spec, &["filters", "patch"])?;
    let filters = &spec["filters"];
    let patch = &spec["patch"];
    if !filters.is_array() {
        return Err(invalid(
            "patch_by_filter.filters must be a filter expression",
        ));
    }
    let fields = patch
        .as_object()
        .filter(|fields| !fields.is_empty())
        .ok_or_else(|| invalid("patch_by_filter.patch must be a nonempty object"))?;
    if fields.contains_key("id") {
        return Err(invalid("patch_by_filter cannot change ids"));
    }
    if fields.contains_key("vector") || fields.contains_key("vectors") {
        return Err(invalid("vectors cannot be patched"));
    }
    Ok(Some((filters, patch)))
}

pub(super) fn top_docs(body: &Value, schema: &Schema) -> Result<Request> {
    keys(
        body,
        &[
            "rank_by",
            "top_k",
            "limit",
            "filters",
            "include_attributes",
            "exclude_attributes",
            "consistency",
            "vector_encoding",
            "disable_cache",
            "facets",
        ],
    )?;
    super::optional_bool(body, "disable_cache")?;
    consistency(body.get("consistency"))?;
    vector_encoding(body)?;
    let limit = limit(body, super::limit_key(body)?, 10)?;
    let fields = projection(body, schema)?;
    let mut filters = Vec::new();
    if let Some(f) = body.get("filters").filter(|f| !f.is_null()) {
        filters.push(filter::translate(f, schema)?);
    }
    let (query, sort, score, mut field_sort, extra_query_vectors) = match body.get("rank_by") {
        None | Some(Value::Null) => (
            json!({"all":true}),
            Some(json!("id")),
            Score::None,
            None,
            Vec::new(),
        ),
        Some(rank) => rank_by(rank, schema, limit)?,
    };
    let mut request = json!({
        "query": query,
        "limit": limit,
        "fields": fields,
        "document_format": "rows",
    });
    if score != Score::None {
        request["get_scores"] = json!(true);
    }
    if let Some(sort) = sort {
        request["sort"] = sort;
    }
    if !filters.is_empty() {
        request["filter"] = Value::Array(filters);
    }
    // Ensure the sort field is in the projection for boundary tie detection.
    if let Some(ref mut fs) = field_sort {
        if let Some(fields) = request["fields"].as_array() {
            let has_field = fields.contains(&json!("*"))
                || fields.iter().any(|f| f.as_str() == Some(&fs.native_field));
            if !has_field {
                request["fields"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!(&fs.native_field));
                fs.added_to_fields = true;
            }
        }
    }
    if let Some(facets) = body.get("facets").filter(|f| !f.is_null()) {
        let ops = facet_ops(facets, schema)?;
        if !ops.is_empty() {
            request["ops"] = Value::Object(ops);
        }
    }
    Ok(Request {
        body: request,
        score,
        field_sort,
        extra_query_vectors,
        weight: 1.0,
    })
}

type RankByResult = (Value, Option<Value>, Score, Option<FieldSort>, Vec<Value>);

fn rank_by(rank: &Value, schema: &Schema, limit: u64) -> Result<RankByResult> {
    let rank = rank
        .as_array()
        .ok_or_else(|| invalid("rank_by must be an array"))?;
    match (
        rank.first().and_then(Value::as_str),
        rank.get(1).and_then(Value::as_str),
    ) {
        (Some(combo @ ("Sum" | "Max" | "Product")), _) => {
            return score_combination(combo, rank, schema, limit);
        }
        (Some(_), Some("asc" | "desc")) if rank.len() == 2 => {
            let field = rank[0].as_str().unwrap();
            let dir = rank[1].as_str().unwrap();
            if field != "id" && !schema.fields.contains_key(field) {
                return Err(invalid(&format!("unknown attribute '{field}' in rank_by")));
            }
            if matches!(schema.fields.get(field), Some(FieldKind::Vector { .. })) {
                return Err(invalid("cannot order by a vector attribute"));
            }
            if field == "id" {
                return Ok((
                    json!({"all":true}),
                    Some(json!(format!("id {dir}"))),
                    Score::None,
                    None,
                    Vec::new(),
                ));
            }
            // Single-clause sort activates Luxir's soleColumn fast path
            // (maskedKeyBlockPlan / fieldSortBestFirst). Deterministic id
            // tie-breaking is resolved in-memory and, when the boundary is
            // tied, with a targeted refinement query.
            let native_field = native(field);
            let sort = json!([format!("{native_field}__self {dir}")]);
            let field_sort = FieldSort {
                attribute: field.to_owned(),
                direction: dir.to_owned(),
                native_field,
                added_to_fields: false,
            };
            return Ok((
                json!({"all":true}),
                Some(sort),
                Score::None,
                Some(field_sort),
                Vec::new(),
            ));
        }
        _ => {}
    }
    if rank.len() != 3 && rank.len() != 4 {
        return Err(unsupported("advanced_text"));
    }
    if rank.len() == 4 && !matches!(rank.get(1).and_then(Value::as_str), Some("BM25" | "Fuzzy")) {
        return Err(unsupported("advanced_text"));
    }
    let field = rank[0]
        .as_str()
        .ok_or_else(|| invalid("rank_by attribute must be a string"))?;
    match rank[1].as_str() {
        // A filter-shaped rank scores 1 for a matching row, 0 otherwise.
        Some(op @ ("Regex" | "IRegex")) if rank.len() == 3 => Ok((
            json!({"constant_score":{
                "query": filter::translate(&json!([field, op, rank[2].clone()]), schema)?,
                "score": 1.0,
            }}),
            None,
            Score::Relevance,
            None,
            Vec::new(),
        )),
        Some("ANN" | "kNN") => {
            let (metric, is_multi) = match schema.fields.get(field) {
                Some(FieldKind::Vector { metric, multi, .. }) => {
                    let m = match metric.as_str() {
                        "cosine" => Metric::Cosine,
                        "ip" => Metric::Ip,
                        "l2" => Metric::L2,
                        _ => return Err(unsupported("distance_metric")),
                    };
                    (m, *multi)
                }
                _ => {
                    return Err(invalid(&format!(
                        "attribute '{field}' is not a vector attribute"
                    )))
                }
            };
            let (query_value, extra_query_vectors) = if is_multi {
                let arr = rank[2]
                    .as_array()
                    .ok_or_else(|| invalid("multi-vector query must be an array of vectors"))?;
                if arr.is_empty() {
                    return Err(invalid("invalid vector"));
                }
                let validated: Vec<Vec<Value>> = arr.iter().map(vector).collect::<Result<_>>()?;
                let first = Value::Array(validated[0].clone());
                let extras: Vec<Value> = validated[1..]
                    .iter()
                    .map(|v| Value::Array(v.clone()))
                    .collect();
                (first, extras)
            } else {
                if rank[2]
                    .as_array()
                    .and_then(|a| a.first())
                    .is_some_and(Value::is_array)
                {
                    return Err(unsupported("multivector"));
                }
                (Value::Array(vector(&rank[2])?), Vec::new())
            };
            let mut query = json!({"knn":{"field":native(field),"query":query_value,"k":limit}});
            if rank[1] == "kNN" {
                query["knn"]["exact"] = json!(true);
            }
            Ok((
                query,
                None,
                Score::Distance(metric),
                None,
                extra_query_vectors,
            ))
        }
        Some("BM25") => {
            let text = match &rank[2] {
                Value::String(text) => text.clone(),
                Value::Array(_) => return Err(unsupported("advanced_text")),
                _ => return Err(invalid("BM25 query must be a string")),
            };
            if !schema.is_fts(field) {
                return Err(invalid(&format!(
                    "attribute '{field}' is not full_text_search"
                )));
            }
            let prefix = bm25_last_as_prefix(rank)?;
            if prefix {
                let query = bm25_prefix_query(field, &text);
                Ok((query, None, Score::Relevance, None, Vec::new()))
            } else {
                Ok((
                    json!({"match":{"field":native(field),"val":text}}),
                    None,
                    Score::Relevance,
                    None,
                    Vec::new(),
                ))
            }
        }
        Some("HybridText" | "Auto") => Err(unsupported("hybrid")),
        Some("Fuzzy") => {
            if rank.len() != 4 {
                return Err(invalid("Fuzzy rank_by requires 4 elements"));
            }
            if !schema.is_fuzzy(field) {
                return Err(invalid(&format!(
                    "attribute '{field}' has no fuzzy variants"
                )));
            }
            let filter_expr = Value::Array(rank.to_vec());
            let fuzzy_query = filter::translate(&filter_expr, schema)?;
            Ok((
                json!({"constant_score":{"query":fuzzy_query,"score":1.0}}),
                None,
                Score::Relevance,
                None,
                Vec::new(),
            ))
        }
        Some("Glob" | "IGlob") => {
            let filter_expr = Value::Array(rank.to_vec());
            let glob_query = filter::translate(&filter_expr, schema)?;
            Ok((
                json!({"constant_score":{"query":glob_query,"score":1.0}}),
                None,
                Score::Relevance,
                None,
                Vec::new(),
            ))
        }
        Some("Sparse") => Err(unsupported("sparse")),
        _ => Err(unsupported("advanced_text")),
    }
}

fn bm25_last_as_prefix(rank: &[Value]) -> Result<bool> {
    if rank.len() <= 3 {
        return Ok(false);
    }
    if rank.len() != 4 || rank[1] != "BM25" {
        return Err(unsupported("advanced_text"));
    }
    let options = rank[3]
        .as_object()
        .ok_or_else(|| invalid("BM25 options must be an object"))?;
    for key in options.keys() {
        if key != "last_as_prefix" {
            return Err(unsupported("advanced_text"));
        }
    }
    match options.get("last_as_prefix") {
        None => Ok(false),
        Some(Value::Bool(value)) => Ok(*value),
        _ => Err(invalid("last_as_prefix must be boolean")),
    }
}

fn bm25_prefix_query(field: &str, text: &str) -> Value {
    let tokens: Vec<&str> = text.split_whitespace().collect();
    if tokens.is_empty() {
        return json!({"match":{"field":native(field),"val":""}});
    }
    if tokens.len() == 1 {
        let escaped = regex_escape(tokens[0]);
        return json!({"regex":{"field":format!("{}__{}", native(field), super::schema::FTS_VARIANT),"pattern":format!("{escaped}.*")}});
    }
    let exact_part: Vec<&str> = tokens[..tokens.len() - 1].to_vec();
    let last = tokens[tokens.len() - 1];
    let exact_text = exact_part.join(" ");
    let escaped = regex_escape(last);
    let exact = json!({"match":{"field":native(field),"val":exact_text,"operator":"and"}});
    let prefix = json!({"regex":{"field":format!("{}__{}", native(field), super::schema::FTS_VARIANT),"pattern":format!("{escaped}.*")}});
    json!({"boolean":{"filter":[exact, prefix]}})
}

fn regex_escape(token: &str) -> String {
    let mut escaped = String::new();
    for ch in token.chars() {
        if ".+*?()|[]{}^$\\".contains(ch) {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    escaped
}

/// Build a native fusion request and carry optional weights for the adapter.
pub(super) fn fusion(body: &Value, schema: &Schema) -> Result<(Value, Option<Vec<f64>>)> {
    let queries = body["queries"]
        .as_array()
        .ok_or_else(|| invalid("queries must be an array"))?;
    let rank = body["rerank_by"]
        .as_array()
        .ok_or_else(|| unsupported("rerank_by"))?;
    if rank.first().and_then(Value::as_str) != Some("RRF") || rank.len() > 2 {
        return Err(unsupported("rerank_by"));
    }
    let k = match rank.get(1) {
        None => 60,
        Some(options) => {
            keys(options, &["rank_constant", "weights"])?;
            limit(options, "rank_constant", 60)?
        }
    };
    let weights = rank.get(1).and_then(|o| o.get("weights")).map(|weights| {
        let error = || invalid("RRF weights must contain one nonnegative number per query and at least one positive number");
        let weights = weights.as_array().filter(|w| w.len() == queries.len()).ok_or_else(error)?;
        let weights = weights.iter().map(|weight| {
            weight.as_f64().filter(|weight| *weight >= 0.0).ok_or_else(error)
        }).collect::<Result<Vec<_>>>()?;
        if !matches!(weights.iter().sum::<f64>(), total if total.is_finite() && total > 0.0) {
            return Err(error());
        }
        Ok(weights)
    }).transpose()?;
    let mut sources = Map::new();
    let mut explicit_limits = Vec::new();
    for (i, query) in queries.iter().enumerate() {
        if query.get("rank_by").is_none() {
            return Err(invalid("every fused query needs rank_by"));
        }
        let leg = top_docs(query, schema)?;
        if leg.score == Score::None {
            return Err(unsupported("rerank_by"));
        }
        if !leg.extra_query_vectors.is_empty() {
            return Err(unsupported("multivector"));
        }
        let mut leg = leg.body;
        if query.get("limit").is_some_and(|v| !v.is_null())
            || query.get("top_k").is_some_and(|v| !v.is_null())
        {
            explicit_limits.extend(leg["limit"].as_u64());
        }
        leg["fields"] = json!(["id"]);
        leg.as_object_mut().unwrap().remove("document_format");
        sources.insert(format!("leg{i}"), leg);
    }
    let default_limit = explicit_limits.into_iter().max().unwrap_or(10);
    let result_limit = limit(body, super::limit_key(body)?, default_limit)?;
    let mut fused = json!({
        "sources": sources,
        "rrf": {"k": k},
        "limit": result_limit,
        "fields": projection(body, schema)?,
        "get_scores": true,
        "document_format": "rows",
    });
    if let Some(facets) = body.get("facets") {
        fused["ops"] = Value::Object(facet_ops(facets, schema)?);
    }
    Ok((json!({"ops":{"hybrid":{"fusion":fused}}}), weights))
}

/// Luxir stores a wire bool as the int 0 or 1.
pub(super) fn native_bool(value: Value) -> Value {
    match value.as_i64() {
        Some(0) => Value::Bool(false),
        Some(1) => Value::Bool(true),
        _ => value,
    }
}

/// An epoch-millisecond Luxir date as the wire's RFC 3339 string.
pub(super) fn native_date(value: Value) -> Value {
    value
        .as_i64()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|d| json!(d.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)))
        .unwrap_or(value)
}

/// Native `field_facet` operations for a wire `facets` object
/// (`{name: {field, top}}`); only scalar attributes facet.
pub(super) fn facet_ops(facets: &Value, schema: &Schema) -> Result<Map<String, Value>> {
    let mut ops = Map::new();
    for (name, facet) in facets
        .as_object()
        .ok_or_else(|| invalid("facets must be an object"))?
    {
        keys(facet, &["field", "top"])?;
        let field = facet["field"]
            .as_str()
            .ok_or_else(|| invalid("facet requires field"))?;
        if !matches!(schema.fields.get(field), Some(FieldKind::Scalar { .. })) {
            return Err(invalid(&format!("cannot facet on '{field}'")));
        }
        let top = super::limit(facet, "top", 10)?;
        ops.insert(
            name.clone(),
            json!({"field_facet":{"field":native(field),"limit":top}}),
        );
    }
    Ok(ops)
}

/// Luxir dates come back as epoch milliseconds; the wire carries RFC 3339.
fn wire_value(value: Value, kind: Option<&FieldKind>) -> Value {
    match kind {
        Some(FieldKind::Scalar {
            scalar: Scalar::Bool,
            ..
        }) => match value {
            // `[]bool` is a multi-valued int field holding 0/1.
            Value::Array(items) => Value::Array(items.into_iter().map(native_bool).collect()),
            other => native_bool(other),
        },
        Some(FieldKind::Scalar {
            scalar: Scalar::Date,
            multi,
            ..
        }) => {
            if *multi {
                match value {
                    Value::Array(items) => {
                        Value::Array(items.into_iter().map(native_date).collect())
                    }
                    other => other,
                }
            } else {
                native_date(value)
            }
        }
        _ => value,
    }
}

/// Decode the attributes of a Luxir row, retaining the physical id for lookups.
pub(super) fn decode_doc(doc: Value, schema: &Schema) -> Value {
    let Value::Object(object) = doc else {
        return doc;
    };
    let mut out = Map::new();
    for (field, value) in object {
        if field == "id" {
            out.insert(field, value);
        } else if let Some(attribute) = names::attribute(&field) {
            let value = wire_value(value, schema.fields.get(&attribute));
            out.insert(attribute, value);
        }
    }
    Value::Object(out)
}

pub(super) fn rows(response: &Value, schema: &Schema, score: Score) -> Result<Vec<Value>> {
    let mut rows = Vec::new();
    for doc in response["docs"]
        .as_array()
        .ok_or_else(|| super::TurbopufferError::Other("luxir response without docs".into()))?
    {
        let raw_score = doc.get("_score_").and_then(Value::as_f64);
        let mut row = decode_doc(doc.clone(), schema);
        if let Some(id) = row.get_mut("id") {
            *id = decode_id(std::mem::take(id));
        }
        let dist = match (score, raw_score) {
            (Score::None, _) | (_, None) => None,
            (Score::Relevance, Some(s)) => Some(s),
            (Score::Distance(Metric::Cosine), Some(s)) => Some(1.0 - s),
            (Score::Distance(Metric::Ip), Some(s)) => Some(-s),
            // Luxir reports l2 similarity as 1 / (1 + squared distance).
            (Score::Distance(Metric::L2), Some(s)) if s > 0.0 => Some(1.0 / s - 1.0),
            (Score::Distance(Metric::L2), Some(_)) => Some(f64::MAX),
        };
        if let Some(dist) = dist {
            row["$dist"] = json!(dist);
        }
        rows.push(row);
    }
    Ok(rows)
}

// Luxir coerces JSON numbers to string keys. Reserve a marker for typed
// keys and escape wire strings that use it. Ordinary existing string keys
// keep their physical spelling. The offset and width preserve numeric order.
const ID_ESCAPE: &str = "\0layer-id:";
const ID_OFFSET: i128 = -(i64::MIN as i128);

pub(super) fn row_id(id: &Value) -> Result<String> {
    match id {
        Value::String(id) if id.is_empty() || id.len() > 512 => {
            Err(invalid("ids must be 1..=512 bytes"))
        }
        Value::String(id) => Ok(if id.starts_with(ID_ESCAPE) {
            format!("{ID_ESCAPE}s{id}")
        } else {
            id.clone()
        }),
        Value::Number(n) => {
            let value = n
                .as_u64()
                .map(i128::from)
                .or_else(|| n.as_i64().map(i128::from))
                .ok_or_else(|| invalid("id must be an integer or a string"))?;
            Ok(format!("{ID_ESCAPE}n{:020}", value + ID_OFFSET))
        }
        _ => Err(invalid("invalid id")),
    }
}

/// A uuid in its canonical lowercase hyphenated form. Turbopuffer stores
/// uuids as 16 bytes, so the spelling's case never distinguishes values.
pub(super) fn canonical_uuid(value: &str) -> Option<String> {
    let bytes = value.as_bytes();
    let hyphenated = bytes.len() == 36
        && bytes.iter().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => *b == b'-',
            _ => b.is_ascii_hexdigit(),
        });
    hyphenated.then(|| value.to_ascii_lowercase())
}

/// Validate and canonicalize an id of a uuid-id namespace.
pub(super) fn uuid_id(id: &Value) -> Result<Value> {
    id.as_str()
        .and_then(canonical_uuid)
        .map(Value::String)
        .ok_or_else(|| invalid("ids must be uuids in this namespace"))
}

pub(super) fn decode_id(id: Value) -> Value {
    let Some(encoded) = id.as_str().and_then(|id| id.strip_prefix(ID_ESCAPE)) else {
        return id;
    };
    if let Some(value) = encoded
        .strip_prefix('s')
        .filter(|v| v.starts_with(ID_ESCAPE))
    {
        return json!(value);
    }
    if let Some(value) = encoded
        .strip_prefix('n')
        .filter(|v| v.len() == 20 && v.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|v| v.parse::<i128>().ok())
    {
        let value = value - ID_OFFSET;
        if let Ok(value) = u64::try_from(value) {
            return json!(value);
        }
        if let Ok(value) = i64::try_from(value) {
            return json!(value);
        }
    }
    id
}

/// Row-shaped writes (`upsert_rows`) and column-shaped writes
/// (`upsert_columns`) as one list of rows.
pub(super) fn rows_of(body: &Value, rows_key: &str, columns_key: &str) -> Result<Vec<Value>> {
    let mut rows = Vec::new();
    if let Some(value) = body.get(rows_key).filter(|v| !v.is_null()) {
        for row in value
            .as_array()
            .ok_or_else(|| invalid(&format!("{rows_key} must be an array")))?
        {
            if !row.is_object() {
                return Err(invalid(&format!("{rows_key} entries must be objects")));
            }
            row_id(&row["id"])?;
            rows.push(row.clone());
        }
    }
    if let Some(columns) = body.get(columns_key).filter(|v| !v.is_null()) {
        let columns = columns
            .as_object()
            .ok_or_else(|| invalid(&format!("{columns_key} must be an object")))?;
        let ids = columns
            .get("id")
            .and_then(Value::as_array)
            .ok_or_else(|| invalid(&format!("{columns_key} requires an id column")))?;
        for (name, column) in columns {
            if column.as_array().map(Vec::len) != Some(ids.len()) {
                return Err(invalid(&format!(
                    "{columns_key}.{name} must have one value per id"
                )));
            }
        }
        for i in 0..ids.len() {
            let mut row = Map::new();
            for (name, column) in columns {
                row.insert(name.clone(), column[i].clone());
            }
            row_id(&row["id"])?;
            rows.push(Value::Object(row));
        }
    }
    Ok(rows)
}

/// A wire row as a Luxir document: nulls are absent attributes.
pub(super) fn encode_doc(row: Value, schema: &Schema) -> Result<Value> {
    let Value::Object(object) = row else {
        return Err(invalid("rows must be objects"));
    };
    let mut doc = Map::new();
    for (name, mut value) in object {
        if value.is_null() {
            continue;
        }
        if name == "id" {
            let value = if schema.id_uuid {
                uuid_id(&value)?
            } else {
                value
            };
            doc.insert(name, json!(row_id(&value)?));
            continue;
        }
        let field = names::field(&name)?;
        match schema.fields.get(&name) {
            Some(FieldKind::Vector {
                dims, multi: true, ..
            }) => {
                let vectors = value.as_array().ok_or_else(|| {
                    invalid(&format!("attribute '{name}' must be an array of vectors"))
                })?;
                if vectors.is_empty() {
                    return Err(invalid(&format!("attribute '{name}' must not be empty")));
                }
                let mut encoded = Vec::new();
                for v in vectors {
                    let items = write_vector(v)?;
                    if items.len() != *dims as usize {
                        return Err(invalid(&format!(
                            "vector attribute '{name}' expects {dims} dimensions, got {}",
                            items.len()
                        )));
                    }
                    encoded.push(Value::Array(items));
                }
                value = Value::Array(encoded);
            }
            Some(FieldKind::Vector { dims, .. }) => {
                let values = write_vector(&value)?;
                if values.len() != *dims as usize {
                    return Err(invalid(&format!(
                        "vector attribute '{name}' expects {dims} dimensions, got {}",
                        values.len()
                    )));
                }
                value = Value::Array(values);
            }
            Some(FieldKind::Scalar { scalar, multi, .. }) => {
                let convert = |value: Value| {
                    if value.is_null() {
                        return Ok(value);
                    }
                    match scalar {
                        Scalar::Bool => value.as_bool().map(|b| json!(i64::from(b))),
                        Scalar::String if value.is_string() => Some(value),
                        Scalar::Int if value.as_i64().is_some() => Some(value),
                        Scalar::Uint if value.as_u64().is_some() => {
                            if value.as_i64().is_none() {
                                return Err(unsupported("schema.uint_range"));
                            }
                            Some(value)
                        }
                        Scalar::Double if value.is_number() => Some(value),
                        Scalar::Date if value.is_string() || value.as_i64().is_some() => {
                            Some(value)
                        }
                        Scalar::Uuid => value.as_str().and_then(canonical_uuid).map(Value::String),
                        _ => None,
                    }
                    .ok_or_else(|| {
                        invalid(&format!("attribute '{name}' does not match its schema"))
                    })
                };
                value = if *multi {
                    let Value::Array(items) = value else {
                        return Err(invalid(&format!("attribute '{name}' must be an array")));
                    };
                    let items = items.into_iter().map(convert).collect::<Result<Vec<_>>>()?;
                    if schema.array_eq.contains(&name) {
                        doc.insert(
                            super::schema::array_eq_field(&field),
                            json!(super::schema::array_hash(&items, scalar)),
                        );
                    }
                    Value::Array(items)
                } else {
                    convert(value)?
                };
            }
            None => return Err(invalid(&format!("attribute '{name}' has no schema"))),
        }
        doc.insert(field, value);
    }
    Ok(Value::Object(doc))
}

fn negates(value: &Value) -> bool {
    match value {
        Value::Object(map) => map
            .iter()
            .any(|(key, value)| key == "prohibited" || negates(value)),
        Value::Array(items) => items.iter().any(negates),
        _ => false,
    }
}

/// Visit every `{query: {knn}, filter: [...]}` node whose filter negates.
fn negated_knn_nodes(value: &mut Value, visit: &mut dyn FnMut(&mut Value)) {
    match value {
        Value::Object(map) => {
            let hit = map.get("query").is_some_and(|q| q.get("knn").is_some())
                && map.get("filter").is_some_and(negates);
            if hit {
                if let Some(knn) = map.get_mut("query").and_then(|q| q.get_mut("knn")) {
                    visit(knn);
                }
            }
            for child in map.values_mut() {
                negated_knn_nodes(child, visit);
            }
        }
        Value::Array(items) => {
            for child in items {
                negated_knn_nodes(child, visit);
            }
        }
        _ => {}
    }
}

pub(super) fn has_negated_knn(body: &Value) -> bool {
    let mut found = false;
    negated_knn_nodes(&mut body.clone(), &mut |_| found = true);
    found
}

/// The page size of a top-level negated kNN search that can be deepened by
/// re-running it with a larger `k`: the kNN is the request's own query and
/// nothing else (facets, fusion sources, collapse) depends on the candidate
/// set. `None` otherwise.
pub(super) fn negated_knn_page(body: &Value) -> Option<u64> {
    let object = body.as_object()?;
    let plain = object.keys().all(|key| {
        matches!(
            key.as_str(),
            "query"
                | "filter"
                | "limit"
                | "fields"
                | "document_format"
                | "get_scores"
                | "sort"
                | "max_parallel"
        )
    });
    let negated = body.get("filter").is_some_and(negates);
    let knn = body["query"]
        .as_object()
        .is_some_and(|query| query.len() == 1 && query.get("knn").is_some_and(Value::is_object));
    if !plain || !negated || !knn {
        return None;
    }
    Some(body["limit"].as_u64().unwrap_or(10).max(1))
}

/// Make a negated kNN exhaustive: `k` covers every live document, so the
/// post-candidate negation cannot starve the result.
pub(super) fn widen_negated_knn(body: &mut Value, live_docs: u64) {
    negated_knn_nodes(body, &mut |knn| {
        let k = knn["k"].as_u64().unwrap_or(0).max(live_docs).max(1);
        knn["k"] = json!(k);
        knn["exact"] = json!(true);
    });
}

// --- Single-clause field sort: tie-breaking helpers -----------------------

fn compare_row_ids(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x
            .as_u64()
            .cmp(&y.as_u64())
            .then_with(|| x.as_i64().cmp(&y.as_i64())),
        (Value::String(x), Value::String(y)) => x.cmp(y),
        (Value::Number(_), _) => std::cmp::Ordering::Less,
        (_, Value::Number(_)) => std::cmp::Ordering::Greater,
        _ => a.to_string().cmp(&b.to_string()),
    }
}

/// Stable-sort interior tie groups by id ascending. Returns the boundary
/// sort-key value when a refinement query is needed to resolve ties at the
/// top_k edge (the boundary value appears more than once in the result).
pub(super) fn sort_interior_ties(
    rows: &mut [Value],
    field_sort: &FieldSort,
    limit: usize,
) -> Option<Value> {
    if rows.is_empty() || limit == 0 {
        return None;
    }
    let attr = &field_sort.attribute;
    let key = |row: &Value| row.get(attr).unwrap_or(&Value::Null).clone();

    let boundary = if rows.len() >= limit {
        let boundary_key = key(&rows[limit - 1]);
        let tie_count = rows.iter().filter(|r| key(r) == boundary_key).count();
        if tie_count > 1 {
            Some(boundary_key)
        } else {
            None
        }
    } else {
        None
    };

    rows.sort_by(|a, b| {
        if a.get(attr) == b.get(attr) {
            compare_row_ids(&a["id"], &b["id"])
        } else {
            std::cmp::Ordering::Equal
        }
    });

    boundary
}

/// Convert a decoded wire value back to native Luxir format for use in a
/// refinement filter.
fn to_native_filter_value(value: &Value, schema: &Schema, attribute: &str) -> Value {
    match schema.fields.get(attribute) {
        Some(FieldKind::Scalar {
            scalar: Scalar::Bool,
            ..
        }) => match value {
            Value::Bool(true) => json!(1),
            Value::Bool(false) => json!(0),
            _ => value.clone(),
        },
        Some(FieldKind::Scalar {
            scalar: Scalar::Date,
            ..
        }) => value
            .as_str()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| json!(dt.timestamp_millis()))
            .unwrap_or_else(|| value.clone()),
        _ => value.clone(),
    }
}

/// Build a refinement query that fetches all documents with the boundary
/// sort-key value, ordered by id ascending.
pub(super) fn boundary_refinement_query(
    field_sort: &FieldSort,
    boundary_value: &Value,
    schema: &Schema,
    fields: &Value,
) -> Value {
    let filter = if boundary_value.is_null() {
        json!({"boolean": {
            "filter": [{"all": true}],
            "prohibited": [{"exists": {"field": &field_sort.native_field}}],
        }})
    } else {
        let native_value = to_native_filter_value(boundary_value, schema, &field_sort.attribute);
        json!({"any_of": {"field": &field_sort.native_field, "values": [native_value]}})
    };
    json!({
        "query": {"all": true},
        "filter": [filter],
        "sort": "id",
        "fields": fields,
        "limit": super::MAX_TOP_K,
        "document_format": "rows",
    })
}

/// Merge main results with boundary refinement rows to produce the exact
/// result a 2-clause `[field dir, id asc]` sort would have returned.
pub(super) fn merge_boundary_refinement(
    rows: Vec<Value>,
    refinement_rows: Vec<Value>,
    field_sort: &FieldSort,
    boundary_value: &Value,
    limit: usize,
) -> Vec<Value> {
    let attr = &field_sort.attribute;
    let is_boundary = |row: &Value| -> bool {
        row.get(attr)
            .map_or(boundary_value.is_null(), |v| v == boundary_value)
    };
    let mut result: Vec<Value> = rows.into_iter().filter(|r| !is_boundary(r)).collect();
    let remaining = limit.saturating_sub(result.len());
    result.extend(refinement_rows.into_iter().take(remaining));
    result.truncate(limit);
    result
}

/// Strip the sort field from rows when it was added only for tie detection.
pub(super) fn strip_added_sort_field(rows: &mut [Value], field_sort: &FieldSort) {
    if field_sort.added_to_fields {
        for row in rows {
            if let Some(obj) = row.as_object_mut() {
                obj.remove(&field_sort.attribute);
            }
        }
    }
}

/// `["Sum"|"Max"|"Product", [[leg1], [leg2], ...]]` score combinations.
/// Each leg is a rank_by triple or a weighted `["Product", weight, inner_leg]`;
/// the adapter issues one search per leg and combines scores with the named operator.
fn score_combination(
    op: &str,
    rank: &[Value],
    schema: &Schema,
    limit: u64,
) -> Result<RankByResult> {
    for (leg, _) in combination_legs(op, rank)? {
        let (_, _, score, _, _) = rank_by_inner(leg, schema, limit)?;
        if score == Score::None {
            return Err(invalid("score combination legs must produce scores"));
        }
    }
    Err(unsupported("advanced_text"))
}

/// The scored legs of `["Sum"|"Max"|"Product", [legs]]`, each with its
/// weight. A leg may be `["Product", weight, leg]`, and the whole rank may be
/// `["Product", weight, leg]`: turbopuffer's weighted score.
fn combination_legs<'a>(op: &str, rank: &'a [Value]) -> Result<Vec<(&'a [Value], f64)>> {
    let weighted = |rank: &'a [Value]| -> Result<Option<(&'a [Value], f64)>> {
        if rank.len() != 3 || rank[0] != "Product" {
            return Ok(None);
        }
        let (weight, leg) = match (rank[1].as_f64(), rank[2].as_f64()) {
            (Some(weight), _) => (weight, &rank[2]),
            (None, Some(weight)) => (weight, &rank[1]),
            _ => return Ok(None),
        };
        if !weight.is_finite() {
            return Err(invalid("Product weight must be finite"));
        }
        let leg = leg
            .as_array()
            .ok_or_else(|| invalid("Product weights a rank_by array"))?;
        if matches!(
            leg.first().and_then(Value::as_str),
            Some("Sum" | "Max" | "Product")
        ) {
            return Err(unsupported("advanced_text"));
        }
        Ok(Some((leg.as_slice(), weight)))
    };
    if let Some(leg) = weighted(rank)? {
        return Ok(vec![leg]);
    }
    if rank.len() != 2 {
        return Err(invalid(&format!("{op} takes [legs]")));
    }
    let legs = rank[1]
        .as_array()
        .ok_or_else(|| invalid(&format!("{op} legs must be an array")))?;
    if legs.is_empty() || legs.len() > 16 {
        return Err(invalid(&format!("{op} must hold 1..=16 legs")));
    }
    legs.iter()
        .map(|leg| {
            let leg = leg
                .as_array()
                .ok_or_else(|| invalid("each leg must be a rank_by array"))?;
            Ok(weighted(leg)?.unwrap_or((leg.as_slice(), 1.0)))
        })
        .collect()
}

/// Parse a scored leg for validation without wrapping the result.
fn rank_by_inner(rank: &[Value], schema: &Schema, limit: u64) -> Result<RankByResult> {
    rank_by(&Value::Array(rank.to_vec()), schema, limit)
}

/// A validated score combination request. The caller (mod.rs) issues each leg
/// as an independent search and combines scores with [`combine_scores`].
pub(super) struct ScoreCombination {
    pub op: String,
    pub legs: Vec<Request>,
}

impl ScoreCombination {
    pub fn parse(body: &Value, schema: &Schema) -> Result<Option<Self>> {
        let rank = match body.get("rank_by").and_then(Value::as_array) {
            Some(rank) => rank,
            None => return Ok(None),
        };
        let op = match rank.first().and_then(Value::as_str) {
            Some(op @ ("Sum" | "Max" | "Product")) => op.to_owned(),
            _ => return Ok(None),
        };
        let limit_key = super::limit_key(body)?;
        let limit = limit(body, limit_key, 10)?;
        let mut legs = Vec::new();
        for (leg, weight) in combination_legs(&op, rank)? {
            let (query, sort, score, field_sort, _) = rank_by_inner(leg, schema, limit)?;
            if score == Score::None {
                return Err(invalid("score combination legs must produce scores"));
            }
            let fields = json!(["id"]);
            let mut request = json!({
                "query": query,
                "limit": limit,
                "fields": fields,
                "document_format": "rows",
                "get_scores": true,
            });
            if let Some(sort) = sort {
                request["sort"] = sort;
            }
            if let Some(filters) = body.get("filters").filter(|f| !f.is_null()) {
                request["filter"] = json!([filter::translate(filters, schema)?]);
            }
            legs.push(Request {
                body: request,
                score,
                field_sort,
                extra_query_vectors: Vec::new(),
                weight,
            });
        }
        // A single weighted leg is a weighted sum of one score.
        let op = if legs.len() == 1 {
            "Sum".to_owned()
        } else {
            op
        };
        Ok(Some(Self { op, legs }))
    }
}

pub(super) fn projection_for_combination(body: &Value, schema: &Schema) -> Result<Value> {
    projection(body, schema)
}

pub(super) fn combine_scores(op: &str, scores: &[f64]) -> f64 {
    match op {
        "Sum" => scores.iter().sum(),
        "Max" => scores.iter().copied().fold(f64::NEG_INFINITY, f64::max),
        "Product" => scores.iter().product(),
        _ => 0.0,
    }
}

/// Revert a single-clause sort back to the 2-clause form. Used by the
/// per-group-limit path which fetches MAX_TOP_K rows and does not need
/// boundary refinement.
pub(super) fn revert_to_two_clause_sort(request: &mut Value, field_sort: &FieldSort) {
    request["sort"] = json!([
        format!("{}__self {}", field_sort.native_field, field_sort.direction),
        "id"
    ]);
    if field_sort.added_to_fields {
        if let Some(fields) = request["fields"].as_array_mut() {
            fields.retain(|f| f.as_str() != Some(&field_sort.native_field));
        }
    }
}
