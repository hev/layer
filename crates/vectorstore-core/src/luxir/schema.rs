//! Turbopuffer wire schema <-> Luxir collection schema.
//!
//! Customer attribute names are Luxir field names, never rewritten. A
//! `full_text_search` string is a Luxir `string` primary (exact values for
//! filters, facets and sort) with one `text` variant (`<field>__fts`) that
//! Luxir's default search binding picks for BM25.
use super::{invalid, names, unsupported, Result};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

/// The analyzer for `full_text_search: true`: Unicode words, NFKC case
/// folding, accent folding and English (Krovetz) stemming.
pub(super) fn text_analyzer() -> Value {
    json!({"tokenizer":"unicode_word","filters":["nfkc_cf","fold","kstem"]})
}
pub(super) const FTS_VARIANT: &str = "fts";
/// Case-preserving fuzzy variant: unicode_word tokenizer, no filters.
pub(super) const FUZZY_CS_VARIANT: &str = "fuzzy_cs";
/// Case-insensitive fuzzy variant: unicode_word tokenizer + lowercase.
pub(super) const FUZZY_CI_VARIANT: &str = "fuzzy_ci";
/// Prefix of the hidden field that holds a hash of a whole array value, so
/// `Eq`/`In` on `[]T` compare whole arrays as turbopuffer does. `names::field`
/// never produces it (`hx_` is followed by hex digits only), and
/// `names::attribute` maps it to no wire attribute.
pub(super) const ARRAY_EQ_PREFIX: &str = "hx_q_";
/// English stop words removed by `remove_stopwords: true` (the Lucene and
/// Tantivy English list).
const STOP_WORDS: [&str; 33] = [
    "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "is", "it",
    "no", "not", "of", "on", "or", "such", "that", "the", "their", "then", "there", "these",
    "they", "this", "to", "was", "will", "with",
];

/// Explicit turbopuffer `full_text_search` options, as a Luxir analyzer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FtsOptions {
    pub case_sensitive: bool,
    pub ascii_folding: bool,
    pub stemming: bool,
    pub remove_stopwords: bool,
}

/// Text-search settings of a string attribute beyond its type.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Text {
    /// Explicit `full_text_search` options; `None` is `full_text_search: true`.
    pub options: Option<FtsOptions>,
}

impl FtsOptions {
    fn analyzer(self) -> Value {
        let mut filters = Vec::new();
        if !self.case_sensitive {
            filters.push(json!("lowercase"));
        }
        if self.ascii_folding {
            filters.push(json!("fold"));
        }
        if self.remove_stopwords {
            filters.push(json!({"name":"stop","params":{"words":STOP_WORDS.to_vec()}}));
        }
        if self.stemming {
            filters.push(json!("kstem"));
        }
        json!({"tokenizer":"unicode_word","filters":filters})
    }

    /// The options an adapter-written analyzer encodes; `None` for the
    /// `full_text_search: true` analyzer (or one this adapter never writes).
    fn from_analyzer(analyzer: &Value) -> Option<Self> {
        let names: Vec<&str> = analyzer["filters"]
            .as_array()?
            .iter()
            .filter_map(|f| f.as_str().or_else(|| f["name"].as_str()))
            .collect();
        if names == ["nfkc_cf", "fold", "kstem"] {
            return None;
        }
        let has = |name: &str| names.contains(&name);
        Some(Self {
            case_sensitive: !has("lowercase") && !has("nfkc_cf"),
            ascii_folding: has("fold"),
            stemming: has("kstem"),
            remove_stopwords: has("stop"),
        })
    }

    fn to_wire(self) -> Value {
        json!({
            "case_sensitive": self.case_sensitive,
            "ascii_folding": self.ascii_folding,
            "stemming": self.stemming,
            "remove_stopwords": self.remove_stopwords,
        })
    }
}

/// Parse a `full_text_search` options object. Options Luxir cannot honour
/// (BM25 k1/b, token length, other tokenizers, non-English stemming or stop
/// words) are accepted only at turbopuffer's defaults.
fn fts_options(value: &Value) -> Result<FtsOptions> {
    let object = value
        .as_object()
        .ok_or_else(|| invalid("full_text_search must be a boolean or an object"))?;
    let mut options = FtsOptions {
        case_sensitive: false,
        ascii_folding: false,
        stemming: false,
        remove_stopwords: false,
    };
    let mut english = true;
    for (key, value) in object {
        let flag = || {
            value
                .as_bool()
                .ok_or_else(|| invalid(&format!("full_text_search.{key} must be boolean")))
        };
        let default = match key.as_str() {
            "case_sensitive" => {
                options.case_sensitive = flag()?;
                true
            }
            "ascii_folding" => {
                options.ascii_folding = flag()?;
                true
            }
            "stemming" => {
                options.stemming = flag()?;
                true
            }
            "remove_stopwords" => {
                options.remove_stopwords = flag()?;
                true
            }
            "language" => {
                let language = value
                    .as_str()
                    .ok_or_else(|| invalid("full_text_search.language must be a string"))?;
                english = language == "english";
                true
            }
            "tokenizer" => matches!(
                value.as_str(),
                Some("word_v0" | "word_v1" | "word_v2" | "word_v3" | "word_v4")
            ),
            "max_token_length" => value.as_u64() == Some(39),
            "k1" => value.as_f64() == Some(1.2),
            "b" => value.as_f64() == Some(0.75),
            "k3" => value.as_f64() == Some(8.0),
            _ => false,
        };
        if !default {
            return Err(unsupported("schema.full_text_search"));
        }
    }
    if !english && (options.stemming || options.remove_stopwords) {
        return Err(unsupported("schema.full_text_search"));
    }
    Ok(options)
}

/// The Luxir field holding the whole-array hash of `native`.
pub(super) fn array_eq_field(native: &str) -> String {
    format!("{ARRAY_EQ_PREFIX}{native}")
}

/// The hidden whole-array hash field: indexed for exact match, no column.
pub(super) fn array_eq_native() -> Value {
    json!({"type":"string","column":false})
}

/// Fields that get a whole-array hash when created.
pub(super) fn wants_array_eq(kind: &FieldKind) -> bool {
    matches!(
        kind,
        FieldKind::Scalar {
            multi: true,
            filterable: true,
            ..
        }
    )
}

/// A hash of a whole array value, identical for a written array and an
/// `Eq`/`In` operand that turbopuffer would consider equal: elements are
/// compared in order, with repeats, after the same coercion writes apply.
pub(super) fn array_hash(items: &[Value], scalar: &Scalar) -> String {
    let canonical: Vec<Value> = items
        .iter()
        .map(|item| match (scalar, item) {
            (_, Value::Null) => Value::Null,
            (Scalar::Bool, Value::Bool(b)) => json!(i64::from(*b)),
            (Scalar::Double, Value::Number(n)) => n.as_f64().map(|f| json!(f)).unwrap_or(json!(n)),
            (Scalar::Uuid, Value::String(s)) => super::wire::canonical_uuid(s)
                .map(Value::String)
                .unwrap_or_else(|| item.clone()),
            (Scalar::Date, Value::String(s)) => chrono::DateTime::parse_from_rfc3339(s)
                .map(|d| json!(d.timestamp_millis()))
                .unwrap_or_else(|_| item.clone()),
            _ => item.clone(),
        })
        .collect();
    let bytes = serde_json::to_vec(&Value::Array(canonical)).unwrap_or_default();
    format!("{:x}", Sha256::digest(bytes))
}
// Persist logical integer subtypes in an unindexed, unstored variant.
const BOOL_VARIANT: &str = "layer_bool";
const UINT_VARIANT: &str = "layer_uint";
const UUID_VARIANT: &str = "layer_uuid";
/// An abstract vector parent records the wire precision without adding any
/// physical fields or changing Luxir's float32 storage and ANN settings.
const F16_PARENT: &str = "_layer_f16_";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Precision {
    F16,
    F32,
}

impl Precision {
    fn suffix(self) -> &'static str {
        match self {
            Self::F16 => "f16",
            Self::F32 => "f32",
        }
    }
}
/// Native marker field recording that a namespace's ids are uuids. Luxir's
/// own `id` field is reserved and takes no variants, so the id type lives in
/// a field no wire attribute can use (`names::field` escapes the name).
pub(super) const ID_UUID_FIELD: &str = "layer_id_uuid";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Scalar {
    String,
    Int,
    Uint,
    Bool,
    Double,
    Date,
    Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum FieldKind {
    Scalar {
        scalar: Scalar,
        multi: bool,
        fts: bool,
        fuzzy: bool,
        filterable: bool,
        text: Text,
    },
    Vector {
        dims: u32,
        metric: String,
        precision: Precision,
        multi: bool,
    },
}

/// The persisted schema of one collection, as the adapter understands it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Schema {
    pub fields: BTreeMap<String, FieldKind>,
    /// Ids are uuids: validated on write, stored canonical lowercase.
    pub id_uuid: bool,
    /// Array attributes whose whole-array hash field exists, so `Eq`/`In`
    /// can compare whole arrays. Arrays created before the hash field was
    /// introduced keep returning `array_filters`.
    pub array_eq: BTreeSet<String>,
}

impl Schema {
    pub fn vector_fields(&self) -> impl Iterator<Item = (&String, u32, &str)> {
        self.fields.iter().filter_map(|(name, kind)| match kind {
            FieldKind::Vector { dims, metric, .. } => Some((name, *dims, metric.as_str())),
            _ => None,
        })
    }
    pub fn metric(&self, field: &str) -> Option<&str> {
        match self.fields.get(field) {
            Some(FieldKind::Vector { metric, .. }) => Some(metric),
            _ => None,
        }
    }
    pub fn is_fts(&self, field: &str) -> bool {
        matches!(
            self.fields.get(field),
            Some(FieldKind::Scalar { fts: true, .. })
        )
    }
    pub fn is_fuzzy(&self, field: &str) -> bool {
        matches!(
            self.fields.get(field),
            Some(FieldKind::Scalar { fuzzy: true, .. })
        )
    }

    /// Parse `GET /collections/{c}/_schema`. Fields the adapter never
    /// writes are reported as `None` in the wire view rather than guessed.
    pub fn from_native(body: &Value) -> Result<Self> {
        let body = body.get("schema").unwrap_or(body);
        let mut fields = BTreeMap::new();
        let mut array_eq = BTreeSet::new();
        let id_uuid = body["fields"].get(ID_UUID_FIELD).is_some();
        for (name, field) in body["fields"]
            .as_object()
            .ok_or_else(|| invalid("luxir schema has no fields"))?
        {
            if name == "id" || name == ID_UUID_FIELD {
                continue;
            }
            if let Some(native) = name.strip_prefix(ARRAY_EQ_PREFIX) {
                array_eq.extend(names::attribute(native));
                continue;
            }
            let Some(name) = names::attribute(name) else {
                continue;
            };
            let multi =
                field["multi"] == true || matches!(field["multi"].as_str(), Some("set" | "array"));
            let filterable = field["index"] != "none";
            let kind = match field["type"].as_str() {
                Some("vector") => FieldKind::Vector {
                    dims: field["dims"].as_u64().unwrap_or(0) as u32,
                    metric: field["metric"].as_str().unwrap_or("").to_owned(),
                    precision: if field["parent"] == F16_PARENT {
                        Precision::F16
                    } else {
                        Precision::F32
                    },
                    multi: field["multi"] == true,
                },
                Some("text") => FieldKind::Scalar {
                    scalar: Scalar::String,
                    multi,
                    fts: true,
                    fuzzy: false,
                    filterable,
                    text: Text::default(),
                },
                Some(t) => {
                    let scalar = match t {
                        "string" if field["variants"].get(UUID_VARIANT).is_some() => Scalar::Uuid,
                        "string" => Scalar::String,
                        "int" if field["variants"].get(BOOL_VARIANT).is_some() => Scalar::Bool,
                        "int" if field["variants"].get(UINT_VARIANT).is_some() => Scalar::Uint,
                        "int" => Scalar::Int,
                        "double" | "float" => Scalar::Double,
                        "date" => Scalar::Date,
                        _ => continue,
                    };
                    let fts = field
                        .pointer(&format!("/variants/{FTS_VARIANT}/type"))
                        .is_some_and(|t| t == "text");
                    let fuzzy = field
                        .pointer(&format!("/variants/{FUZZY_CS_VARIANT}/type"))
                        .is_some_and(|t| t == "text");
                    let text = Text {
                        options: field
                            .pointer(&format!("/variants/{FTS_VARIANT}/analyzer"))
                            .filter(|_| fts)
                            .and_then(FtsOptions::from_analyzer),
                    };
                    FieldKind::Scalar {
                        scalar,
                        multi,
                        fts,
                        fuzzy,
                        filterable,
                        text,
                    }
                }
                None => continue,
            };
            fields.insert(name, kind);
        }
        array_eq.retain(|name: &String| fields.contains_key(name));
        Ok(Self {
            fields,
            id_uuid,
            array_eq,
        })
    }

    /// The Turbopuffer wire view (`GET /v1/namespaces/{ns}/schema`).
    pub fn to_wire(&self) -> Value {
        let mut out = Map::new();
        if self.id_uuid {
            out.insert("id".into(), json!({"type": "uuid"}));
        }
        for (name, kind) in &self.fields {
            let value = match kind {
                FieldKind::Vector {
                    dims,
                    precision,
                    multi,
                    ..
                } => {
                    let base = format!("[{dims}]{}", precision.suffix());
                    let typ = if *multi { format!("[]{base}") } else { base };
                    json!({"type": typ, "ann": true})
                }
                FieldKind::Scalar {
                    scalar,
                    multi,
                    fts,
                    fuzzy,
                    filterable,
                    text,
                } => {
                    let base = match scalar {
                        Scalar::String => "string",
                        Scalar::Int => "int",
                        Scalar::Uint => "uint",
                        Scalar::Bool => "bool",
                        Scalar::Double => "float",
                        Scalar::Date => "datetime",
                        Scalar::Uuid => "uuid",
                    };
                    let typ = if *multi {
                        format!("[]{base}")
                    } else {
                        base.to_owned()
                    };
                    let mut value = json!({"type":typ,"filterable":filterable});
                    if *fts {
                        value["full_text_search"] =
                            text.options.map_or(json!(true), FtsOptions::to_wire);
                    }
                    if *fuzzy {
                        value["fuzzy"] = json!(true);
                    }
                    value
                }
            };
            out.insert(name.clone(), value);
        }
        Value::Object(out)
    }
}

pub(super) fn native_metric(wire: &str) -> Result<&'static str> {
    match wire {
        "cosine_distance" => Ok("cosine"),
        "dot_product" => Ok("ip"),
        "euclidean_squared" => Ok("l2"),
        _ => Err(unsupported("distance_metric")),
    }
}

/// One wire schema attribute (`{"type": ..., ...}` or the bare type string).
pub(super) fn wire_field(name: &str, definition: &Value, metric: &str) -> Result<FieldKind> {
    if name == "id" {
        // The id column is implicit in Luxir; turbopuffer accepts its type.
        return Err(invalid("id"));
    }
    names::field(name)?;
    let definition = match definition {
        Value::String(t) => json!({"type": t}),
        other => other.clone(),
    };
    let object = definition
        .as_object()
        .ok_or_else(|| invalid("schema attribute must be an object"))?;
    for key in object.keys() {
        match key.as_str() {
            "type" | "full_text_search" | "filterable" | "ann" | "fuzzy" => {}
            // Luxir matches Glob and Regex on every string attribute; the
            // turbopuffer index flags change nothing here.
            "glob" | "regex" => {
                if !definition[key].is_boolean() && !definition[key].is_null() {
                    return Err(invalid(&format!("{key} must be boolean")));
                }
            }
            "embed" => return Err(unsupported("schema.embed")),
            other => return Err(unsupported(&format!("schema.{other}"))),
        }
    }
    let (fts, options) = match definition.get("full_text_search") {
        None | Some(Value::Bool(false)) | Some(Value::Null) => (false, None),
        Some(Value::Bool(true)) => (true, None),
        Some(value) => (true, Some(fts_options(value)?)),
    };
    let fuzzy = match definition.get("fuzzy") {
        None | Some(Value::Bool(false)) | Some(Value::Null) => false,
        Some(Value::Bool(true)) => true,
        Some(_) => return Err(invalid("fuzzy must be boolean")),
    };
    let _glob = match definition.get("glob") {
        None | Some(Value::Bool(false)) | Some(Value::Null) => false,
        Some(Value::Bool(true)) => true,
        Some(_) => return Err(invalid("glob must be boolean")),
    };
    if definition
        .get("filterable")
        .is_some_and(|v| !v.is_boolean() && !v.is_null())
    {
        return Err(invalid("filterable must be boolean"));
    }
    let typ = definition["type"]
        .as_str()
        .ok_or_else(|| invalid("schema attribute needs a type"))?;
    let ann = match definition.get("ann") {
        None | Some(Value::Null) => None,
        Some(Value::Bool(value)) => Some(*value),
        Some(_) => return Err(unsupported("schema.ann")),
    };
    let filterable = definition["filterable"] != false;
    if let Some(inner) = typ.strip_prefix("[]") {
        if let Some((dims, precision)) = inner.strip_prefix('[').and_then(|s| {
            s.strip_suffix("]f32")
                .map(|dims| (dims, Precision::F32))
                .or_else(|| s.strip_suffix("]f16").map(|dims| (dims, Precision::F16)))
        }) {
            if fts || fuzzy || ann == Some(false) || definition["filterable"] == true {
                return Err(unsupported("schema.vector_options"));
            }
            let dims: u32 = dims
                .parse()
                .map_err(|_| invalid("invalid vector dimensions"))?;
            if dims == 0 {
                return Err(invalid("vector dimensions must be positive"));
            }
            return Ok(FieldKind::Vector {
                dims,
                metric: native_metric(metric)?.to_owned(),
                precision,
                multi: true,
            });
        }
        // [][other_type] falls through to multi-valued scalar below.
    }
    if let Some((dims, precision)) = typ.strip_prefix('[').and_then(|s| {
        s.strip_suffix("]f32")
            .map(|dims| (dims, Precision::F32))
            .or_else(|| s.strip_suffix("]f16").map(|dims| (dims, Precision::F16)))
    }) {
        if fts || fuzzy || ann == Some(false) || definition["filterable"] == true {
            return Err(unsupported("schema.vector_options"));
        }
        let dims: u32 = dims
            .parse()
            .map_err(|_| invalid("invalid vector dimensions"))?;
        if dims == 0 {
            return Err(invalid("vector dimensions must be positive"));
        }
        return Ok(FieldKind::Vector {
            dims,
            metric: native_metric(metric)?.to_owned(),
            precision,
            multi: false,
        });
    }
    if ann == Some(true) {
        return Err(unsupported("schema.ann"));
    }
    let (multi, base) = match typ.strip_prefix("[]") {
        Some(base) => (true, base),
        None => (false, typ),
    };
    let scalar = match base {
        "string" => Scalar::String,
        "int" => Scalar::Int,
        "uint" => Scalar::Uint,
        "bool" => Scalar::Bool,
        "float" => Scalar::Double,
        "datetime" => Scalar::Date,
        "uuid" => Scalar::Uuid,
        _ => return Err(unsupported("schema.type")),
    };
    if fts && scalar != Scalar::String {
        return Err(unsupported("schema.full_text_search"));
    }
    if fuzzy && scalar != Scalar::String {
        return Err(invalid(
            "fuzzy is only valid on string and []string attributes",
        ));
    }
    if _glob && scalar != Scalar::String {
        return Err(invalid(
            "glob is only valid on string and []string attributes",
        ));
    }
    Ok(FieldKind::Scalar {
        scalar,
        multi,
        fts,
        fuzzy,
        filterable,
        text: Text { options },
    })
}

/// Include the precision parent in the same schema operation as its fields.
pub(super) fn native_schema(fields: Map<String, Value>) -> Value {
    let has_f16 = fields.values().any(|field| field["parent"] == F16_PARENT);
    let mut schema = json!({"fields": fields});
    if has_f16 {
        schema["templates"] = json!({F16_PARENT: {"type": "vector"}});
    }
    schema
}

pub(super) fn native_field(kind: &FieldKind) -> Value {
    match kind {
        FieldKind::Vector {
            dims,
            metric,
            precision,
            multi,
        } => {
            let ann = match std::env::var("LAYER_LUXIR_ANN_CODEC").as_deref() {
                Ok("rabitq") => json!({"codec":"rabitq","rabitq":{"bits":1,"query_bits":4}}),
                _ => json!({"codec":"pq"}),
            };
            let mut field = json!({"type":"vector","dims":dims,"metric":metric,"ann":ann});
            if *precision == Precision::F16 {
                field["parent"] = json!(F16_PARENT);
            }
            if *multi {
                field["multi"] = json!(true);
            }
            if metric == "cosine" {
                field["normalize_on_write"] = json!(false);
            }
            field
        }
        FieldKind::Scalar {
            scalar,
            multi,
            fts,
            fuzzy,
            filterable,
            text,
        } => {
            let typ = match scalar {
                Scalar::String | Scalar::Uuid => "string",
                Scalar::Int | Scalar::Uint | Scalar::Bool => "int",
                Scalar::Double => "double",
                Scalar::Date => "date",
            };
            let mut field = json!({"type": typ});
            if matches!(scalar, Scalar::String | Scalar::Uuid) {
                field["stored"] = json!(true);
            }
            if !filterable {
                field["index"] = json!("none");
            }
            if *multi {
                field["multi"] = if *scalar == Scalar::Bool {
                    json!("array")
                } else {
                    json!(true)
                };
            }
            let mut variants = Map::new();
            if let Some(label) = match scalar {
                Scalar::Bool => Some(BOOL_VARIANT),
                Scalar::Uint => Some(UINT_VARIANT),
                Scalar::Uuid => Some(UUID_VARIANT),
                _ => None,
            } {
                variants.insert(
                    label.into(),
                    json!({
                        "type": if *scalar == Scalar::Uuid { "string" } else { "int" },
                        "index": "none", "column": false
                    }),
                );
            }
            if *fts {
                let analyzer = text
                    .options
                    .map_or_else(text_analyzer, FtsOptions::analyzer);
                variants.insert(
                    FTS_VARIANT.to_owned(),
                    json!({"type":"text","analyzer":analyzer}),
                );
            }
            if *fuzzy {
                // Multiple text variants need an explicit native search default.
                field["defaults"] =
                    json!({"search": if *fts { FTS_VARIANT } else { FUZZY_CI_VARIANT }});
                variants.insert(
                    FUZZY_CS_VARIANT.to_owned(),
                    json!({"type":"text","analyzer":{"tokenizer":"unicode_word"}}),
                );
                variants.insert(
                    FUZZY_CI_VARIANT.to_owned(),
                    json!({"type":"text","analyzer":{"tokenizer":"unicode_word","filters":["lowercase"]}}),
                );
            }
            if !variants.is_empty() {
                field["variants"] = Value::Object(variants);
            }
            field
        }
    }
}

/// Infer an attribute's kind from its first value, as turbopuffer does for
/// attributes a write does not declare. `None` for nulls (nothing to infer).
pub(super) fn infer(name: &str, value: &Value, metric: Option<&str>) -> Result<Option<FieldKind>> {
    names::field(name)?;
    let scalar = |value: &Value| -> Result<Option<Scalar>> {
        Ok(match value {
            Value::Null => None,
            Value::String(_) => Some(Scalar::String),
            Value::Number(n) if n.is_i64() || n.is_u64() => Some(Scalar::Int),
            Value::Number(_) => Some(Scalar::Double),
            Value::Bool(_) => Some(Scalar::Bool),
            _ => return Err(unsupported("schema.type")),
        })
    };
    Ok(match value {
        Value::Array(items) if name == "vectors" && items.first().is_some_and(Value::is_array) => {
            let metric = metric
                .ok_or_else(|| invalid("distance_metric is required when writing a vector"))?;
            let first = super::wire::write_vector(&items[0])?;
            let dims = first.len() as u32;
            for sub in items.iter().skip(1) {
                let v = super::wire::write_vector(sub)?;
                if v.len() as u32 != dims {
                    return Err(invalid("multi-vector dimensions must be consistent"));
                }
            }
            Some(FieldKind::Vector {
                dims,
                precision: Precision::F32,
                metric: native_metric(metric)?.to_owned(),
                multi: true,
            })
        }
        Value::Array(_) | Value::String(_) if name == "vector" => {
            let items = super::wire::write_vector(value)?;
            let metric = metric
                .ok_or_else(|| invalid("distance_metric is required when writing a vector"))?;
            Some(FieldKind::Vector {
                dims: items.len() as u32,
                precision: Precision::F32,
                metric: native_metric(metric)?.to_owned(),
                multi: false,
            })
        }
        Value::Array(items) => {
            let mut found = None;
            for item in items {
                match (scalar(item)?, &found) {
                    (None, _) => {}
                    (Some(s), None) => found = Some(s),
                    (Some(Scalar::Double), Some(Scalar::Int)) => found = Some(Scalar::Double),
                    (Some(Scalar::Int), Some(Scalar::Double)) => {}
                    (Some(s), Some(f)) if &s == f => {}
                    _ => return Err(invalid("array attributes must have one element type")),
                }
            }
            found.map(|scalar| FieldKind::Scalar {
                scalar,
                multi: true,
                fts: false,
                fuzzy: false,
                filterable: true,
                text: Text::default(),
            })
        }
        Value::Object(_) => return Err(unsupported("schema.type")),
        other => scalar(other)?.map(|scalar| FieldKind::Scalar {
            scalar,
            multi: false,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: Text::default(),
        }),
    })
}

/// Compatible means: the same type. Turbopuffer rejects attribute type
/// changes; Luxir would silently replace the field definition.
pub(super) fn compatible(existing: &FieldKind, requested: &FieldKind) -> bool {
    match (existing, requested) {
        (FieldKind::Vector { .. }, FieldKind::Vector { .. }) => existing == requested,
        (
            FieldKind::Scalar {
                scalar: a,
                multi: am,
                fts: af,
                fuzzy: az,
                filterable: ax,
                text: at,
            },
            FieldKind::Scalar {
                scalar: b,
                multi: bm,
                fts: bf,
                fuzzy: bz,
                filterable: bx,
                text: bt,
            },
        ) => {
            // An omitted text setting keeps the existing one; a requested
            // one must match it (the existing index cannot be rebuilt).
            a == b
                && am == bm
                && ax == bx
                && (!*bf || (*af && at.options == bt.options))
                && (!*bz || *az)
        }
        _ => false,
    }
}
