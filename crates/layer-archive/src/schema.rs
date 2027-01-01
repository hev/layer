//! The typed namespace schema and its Arrow mapping. No I/O.
//!
//! A namespace's declarative (turbopuffer-shaped) schema maps to one Arrow
//! schema, which is the archive's contract. The table format (Iceberg v2 on
//! Parquet) is a physical form of that schema.
//!
//! | Declared type | Arrow type |
//! |---|---|
//! | `id` string / uuid | `utf8`, required (uuid canonical lowercase) |
//! | `id` u64 | `int64`, required; above `i64::MAX` refused |
//! | `string`, `uuid` | `utf8` |
//! | `int`, `uint` | `int64`; `uint` above `i64::MAX` refused |
//! | `float` | `float64` |
//! | `bool` | `boolean` |
//! | `datetime` | `timestamp[us, UTC]` |
//! | `[]T` | `list<T>`, elements required |
//! | `[N]f32`, `[N]f16` | `list<float32>`, elements required |
//! | `json` / object | `utf8` holding canonical JSON |
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

/// Parquet field id metadata key the Arrow writer honours.
pub const PARQUET_FIELD_ID: &str = "PARQUET:field_id";

/// Namespace write sequence of the last write that touched the row.
pub const SEQ_COLUMN: &str = "_hevlayer_seq";
/// When that write was admitted (gateway clock).
pub const TS_COLUMN: &str = "_hevlayer_ts";
/// Id of the embedding profile set that produced the row's vectors.
pub const EMBED_COLUMN: &str = "_hevlayer_embed";
/// Columns the archive adds; excluded from the logical size.
pub const LAYER_COLUMNS: [&str; 3] = [SEQ_COLUMN, TS_COLUMN, EMBED_COLUMN];
pub const ID_COLUMN: &str = "id";

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum SchemaError {
    /// The request is wrong: a bad type, a refused change, a value that does
    /// not fit its column. Maps to HTTP 400.
    #[error("{0}")]
    Invalid(String),
}

fn invalid<T>(message: impl Into<String>) -> Result<T, SchemaError> {
    Err(SchemaError::Invalid(message.into()))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IdType {
    String,
    /// Unsigned 64-bit ids, archived as `int64`.
    #[serde(rename = "u64")]
    U64,
    Uuid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scalar {
    String,
    Int,
    Uint,
    Float,
    Bool,
    Datetime,
    Uuid,
}

impl Scalar {
    fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "string" => Self::String,
            "int" => Self::Int,
            "uint" => Self::Uint,
            "float" => Self::Float,
            "bool" => Self::Bool,
            "datetime" => Self::Datetime,
            "uuid" => Self::Uuid,
            _ => return None,
        })
    }

    pub fn wire(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Int => "int",
            Self::Uint => "uint",
            Self::Float => "float",
            Self::Bool => "bool",
            Self::Datetime => "datetime",
            Self::Uuid => "uuid",
        }
    }

    pub fn arrow(self) -> DataType {
        match self {
            Self::String | Self::Uuid => DataType::Utf8,
            Self::Int | Self::Uint => DataType::Int64,
            Self::Float => DataType::Float64,
            Self::Bool => DataType::Boolean,
            Self::Datetime => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        }
    }

    /// The Iceberg primitive type name.
    pub fn iceberg(self) -> &'static str {
        match self {
            Self::String | Self::Uuid => "string",
            Self::Int | Self::Uint => "long",
            Self::Float => "double",
            Self::Bool => "boolean",
            Self::Datetime => "timestamptz",
        }
    }
}

/// The declared type of an attribute that is not a vector.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttributeType {
    Scalar(Scalar),
    List(Scalar),
    /// A JSON object (or any JSON value), archived as canonical JSON text.
    Json,
}

impl AttributeType {
    pub fn parse(wire: &str) -> Result<Self, SchemaError> {
        if wire == "json" || wire == "object" {
            return Ok(Self::Json);
        }
        let (list, base) = match wire.strip_prefix("[]") {
            Some(base) => (true, base),
            None => (false, wire),
        };
        match Scalar::parse(base) {
            Some(scalar) if list => Ok(Self::List(scalar)),
            Some(scalar) => Ok(Self::Scalar(scalar)),
            None => invalid(format!("unsupported attribute type {wire:?}")),
        }
    }

    pub fn wire(self) -> String {
        match self {
            Self::Scalar(scalar) => scalar.wire().to_string(),
            Self::List(scalar) => format!("[]{}", scalar.wire()),
            Self::Json => "json".to_string(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VectorPrecision {
    F32,
    /// Archived as `float32`: every `f16` is exactly a `float32`. The declared
    /// precision stays in the manifest so a rebuild restores it.
    F16,
}

/// `[N]f32` / `[N]f16`, or `None` when `wire` is not a vector type.
pub fn parse_vector_type(wire: &str) -> Result<Option<(u32, VectorPrecision)>, SchemaError> {
    let Some(rest) = wire.strip_prefix('[') else {
        return Ok(None);
    };
    let Some((dimensions, precision)) = rest.split_once(']') else {
        return Ok(None);
    };
    let precision = match precision {
        "f32" => VectorPrecision::F32,
        "f16" => VectorPrecision::F16,
        _ => return Ok(None),
    };
    match dimensions.parse::<u32>() {
        Ok(dimensions) if dimensions > 0 => Ok(Some((dimensions, precision))),
        _ => invalid(format!("invalid vector type {wire:?}")),
    }
}

/// One attribute as the manifest keeps it: the wire declaration, verbatim.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AttributeSpec {
    /// The declared wire type, e.g. `string`, `[]int`, `uuid`.
    #[serde(rename = "type")]
    pub wire_type: String,
    /// `full_text_search`, `filterable` and any other flag, unchanged. Flags
    /// never change the Arrow schema; a rebuild applies the latest.
    #[serde(flatten)]
    pub flags: Map<String, Value>,
}

impl AttributeSpec {
    pub fn new(ty: AttributeType) -> Self {
        Self {
            wire_type: ty.wire(),
            flags: Map::new(),
        }
    }

    pub fn ty(&self) -> Result<AttributeType, SchemaError> {
        AttributeType::parse(&self.wire_type)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VectorSpec {
    /// The declared wire type, `[N]f32` or `[N]f16`.
    #[serde(rename = "type")]
    pub wire_type: String,
    pub dimensions: u32,
    /// `cosine_distance`, `euclidean_squared` or `dot_product`.
    pub metric: String,
    #[serde(flatten)]
    pub flags: Map<String, Value>,
}

impl VectorSpec {
    pub fn precision(&self) -> VectorPrecision {
        if self.wire_type.ends_with("f16") {
            VectorPrecision::F16
        } else {
            VectorPrecision::F32
        }
    }
}

const METRICS: [&str; 3] = ["cosine_distance", "euclidean_squared", "dot_product"];

/// The engine-independent schema of one namespace, as `_layer.json` holds it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NamespaceSchema {
    #[serde(default)]
    pub attributes: BTreeMap<String, AttributeSpec>,
    #[serde(default)]
    pub vectors: BTreeMap<String, VectorSpec>,
    pub id_type: IdType,
    /// Iceberg field ids by column name. A list column also has
    /// `<name>.element`. Ids are never reused.
    pub arrow_field_ids: BTreeMap<String, i32>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// What [`NamespaceSchema::evolve`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change {
    Unchanged,
    /// Only flags changed: the Arrow schema is the same.
    Flags,
    /// A column was added with a new field id.
    Column,
}

impl Change {
    /// Every change bumps `schemaVersion` in the manifest.
    pub fn bumps_version(self) -> bool {
        self != Self::Unchanged
    }
    fn max(self, other: Self) -> Self {
        match (self, other) {
            (Self::Column, _) | (_, Self::Column) => Self::Column,
            (Self::Flags, _) | (_, Self::Flags) => Self::Flags,
            _ => Self::Unchanged,
        }
    }
}

/// A requested column: a parsed wire declaration or an inferred type.
#[derive(Clone, Debug, PartialEq)]
pub enum Declared {
    Attribute(AttributeSpec),
    Vector(VectorSpec),
}

impl NamespaceSchema {
    pub fn new(id_type: IdType) -> Self {
        let mut schema = Self {
            attributes: BTreeMap::new(),
            vectors: BTreeMap::new(),
            id_type,
            arrow_field_ids: BTreeMap::new(),
            extra: Map::new(),
        };
        // Fixed ids for the columns every archived table has.
        schema.arrow_field_ids.insert(ID_COLUMN.into(), 1);
        schema.arrow_field_ids.insert(SEQ_COLUMN.into(), 2);
        schema.arrow_field_ids.insert(TS_COLUMN.into(), 3);
        schema.arrow_field_ids.insert(EMBED_COLUMN.into(), 4);
        schema
    }

    /// Build from an engine's reported wire schema
    /// (`GET /v1/namespaces/{ns}/schema`), taken as declared.
    ///
    /// `default_metric` applies to vector attributes whose declaration does
    /// not carry one (`ann: {distance_metric}`).
    pub fn from_wire(schema: &Value, default_metric: Option<&str>) -> Result<Self, SchemaError> {
        let Some(object) = schema.as_object() else {
            return invalid("schema must be an object");
        };
        let id_type = match object.get(ID_COLUMN).map(declaration_type).transpose()? {
            None | Some("string") => IdType::String,
            Some("uint") | Some("u64") => IdType::U64,
            Some("uuid") => IdType::Uuid,
            Some(other) => return invalid(format!("unsupported id type {other:?}")),
        };
        let mut out = Self::new(id_type);
        for (name, definition) in object {
            if name == ID_COLUMN {
                continue;
            }
            let declared = parse_declaration(name, definition, default_metric)?;
            out.evolve(name, declared)?;
        }
        Ok(out)
    }

    /// The wire schema that recreates this namespace in an engine. The
    /// distance metric travels separately ([`Self::distance_metric`]).
    pub fn to_wire(&self) -> Value {
        let mut out = Map::new();
        for (name, attribute) in &self.attributes {
            out.insert(
                name.clone(),
                serde_json::to_value(attribute).unwrap_or(Value::Null),
            );
        }
        for (name, vector) in &self.vectors {
            let mut definition = vector.flags.clone();
            definition.insert("type".into(), json!(vector.wire_type));
            definition.entry("ann").or_insert(json!(true));
            out.insert(name.clone(), Value::Object(definition));
        }
        Value::Object(out)
    }

    /// The namespace's distance metric: turbopuffer and Luxir take one per
    /// write, applied to the vector attributes it creates.
    pub fn distance_metric(&self) -> Option<&str> {
        self.vectors
            .get("vector")
            .or_else(|| self.vectors.values().next())
            .map(|vector| vector.metric.as_str())
    }

    fn next_field_id(&self) -> i32 {
        self.arrow_field_ids.values().copied().max().unwrap_or(0) + 1
    }

    fn check_name(name: &str) -> Result<(), SchemaError> {
        if name.is_empty() {
            return invalid("attribute names must not be empty");
        }
        if name == ID_COLUMN || LAYER_COLUMNS.contains(&name) {
            return invalid(format!(
                "attribute name {name:?} is reserved by the archive"
            ));
        }
        if name.ends_with(".element") {
            return invalid(format!(
                "attribute name {name:?} must not end in \".element\""
            ));
        }
        Ok(())
    }

    /// Apply one declaration under the evolution rules:
    ///
    /// - a new attribute is an added column with a new field id;
    /// - an existing attribute keeps its type: a different type is refused;
    /// - a vector's dimensions and metric are fixed: a change is refused;
    /// - flags (`full_text_search`, `filterable`) replace the stored flags.
    pub fn evolve(&mut self, name: &str, declared: Declared) -> Result<Change, SchemaError> {
        Self::check_name(name)?;
        match declared {
            Declared::Attribute(requested) => {
                let requested_type = requested.ty()?;
                if self.vectors.contains_key(name) {
                    return invalid(format!(
                        "attribute {name:?} is a vector; its type cannot change"
                    ));
                }
                match self.attributes.get_mut(name) {
                    Some(existing) => {
                        if existing.ty()? != requested_type {
                            return invalid(format!(
                                "attribute {name:?} is {}; changing an existing attribute's type to {} is refused (use a new attribute name or rebuild the namespace)",
                                existing.wire_type, requested.wire_type
                            ));
                        }
                        if existing.flags == requested.flags {
                            Ok(Change::Unchanged)
                        } else {
                            existing.flags = requested.flags;
                            Ok(Change::Flags)
                        }
                    }
                    None => {
                        let id = self.next_field_id();
                        self.arrow_field_ids.insert(name.to_string(), id);
                        if matches!(requested_type, AttributeType::List(_)) {
                            self.arrow_field_ids
                                .insert(format!("{name}.element"), id + 1);
                        }
                        self.attributes.insert(name.to_string(), requested);
                        Ok(Change::Column)
                    }
                }
            }
            Declared::Vector(requested) => {
                if !METRICS.contains(&requested.metric.as_str()) {
                    return invalid(format!(
                        "unsupported distance metric {:?}",
                        requested.metric
                    ));
                }
                if self.attributes.contains_key(name) {
                    return invalid(format!(
                        "attribute {name:?} is not a vector; its type cannot change"
                    ));
                }
                match self.vectors.get_mut(name) {
                    Some(existing) => {
                        if existing.dimensions != requested.dimensions {
                            return invalid(format!(
                                "vector {name:?} has {} dimensions; changing to {} is refused (use a new vector attribute or a new namespace)",
                                existing.dimensions, requested.dimensions
                            ));
                        }
                        if existing.metric != requested.metric {
                            return invalid(format!(
                                "vector {name:?} uses {}; changing the metric to {} is refused",
                                existing.metric, requested.metric
                            ));
                        }
                        if existing.wire_type != requested.wire_type {
                            return invalid(format!(
                                "vector {name:?} is {}; changing its precision to {} is refused",
                                existing.wire_type, requested.wire_type
                            ));
                        }
                        if existing.flags == requested.flags {
                            Ok(Change::Unchanged)
                        } else {
                            existing.flags = requested.flags;
                            Ok(Change::Flags)
                        }
                    }
                    None => {
                        let id = self.next_field_id();
                        self.arrow_field_ids.insert(name.to_string(), id);
                        self.arrow_field_ids
                            .insert(format!("{name}.element"), id + 1);
                        self.vectors.insert(name.to_string(), requested);
                        Ok(Change::Column)
                    }
                }
            }
        }
    }

    /// Record the type of every attribute in `row` the schema does not know,
    /// inferred once from its first non-null value. `metric` is needed only
    /// when the row introduces a vector.
    pub fn observe_row(
        &mut self,
        row: &Map<String, Value>,
        metric: Option<&str>,
    ) -> Result<Change, SchemaError> {
        let mut change = Change::Unchanged;
        for (name, value) in row {
            if name == ID_COLUMN
                || self.attributes.contains_key(name)
                || self.vectors.contains_key(name)
            {
                continue;
            }
            if let Some(declared) = infer(name, value, metric)? {
                change = change.max(self.evolve(name, declared)?);
            }
        }
        Ok(change)
    }

    fn field_id(&self, name: &str) -> i32 {
        self.arrow_field_ids.get(name).copied().unwrap_or(0)
    }

    fn field(&self, name: &str, data_type: DataType, nullable: bool) -> Field {
        Field::new(name, data_type, nullable).with_metadata(
            [(
                PARQUET_FIELD_ID.to_string(),
                self.field_id(name).to_string(),
            )]
            .into(),
        )
    }

    fn list_type(&self, name: &str, element: DataType) -> DataType {
        // Iceberg's Parquet layout names the repeated child `element`.
        let element = Field::new("element", element, false).with_metadata(
            [(
                PARQUET_FIELD_ID.to_string(),
                self.field_id(&format!("{name}.element")).to_string(),
            )]
            .into(),
        );
        DataType::List(Arc::new(element))
    }

    /// Columns in table order: `id`, attributes and vectors by field id, then
    /// the archive's own columns.
    pub fn columns(&self) -> Result<Vec<Column>, SchemaError> {
        let mut columns = vec![Column {
            name: ID_COLUMN.to_string(),
            kind: ColumnKind::Id(self.id_type),
        }];
        let mut data: Vec<(i32, Column)> = Vec::new();
        for (name, attribute) in &self.attributes {
            data.push((
                self.field_id(name),
                Column {
                    name: name.clone(),
                    kind: ColumnKind::Attribute(attribute.ty()?),
                },
            ));
        }
        for (name, vector) in &self.vectors {
            data.push((
                self.field_id(name),
                Column {
                    name: name.clone(),
                    kind: ColumnKind::Vector {
                        dimensions: vector.dimensions,
                    },
                },
            ));
        }
        data.sort_by_key(|(id, _)| *id);
        columns.extend(data.into_iter().map(|(_, column)| column));
        columns.push(Column {
            name: SEQ_COLUMN.to_string(),
            kind: ColumnKind::Seq,
        });
        columns.push(Column {
            name: TS_COLUMN.to_string(),
            kind: ColumnKind::Ts,
        });
        columns.push(Column {
            name: EMBED_COLUMN.to_string(),
            kind: ColumnKind::Embed,
        });
        Ok(columns)
    }

    /// The Arrow schema: the archive's contract.
    pub fn arrow_schema(&self) -> Result<Schema, SchemaError> {
        let fields = self
            .columns()?
            .into_iter()
            .map(|column| {
                let (data_type, nullable) = match column.kind {
                    ColumnKind::Id(IdType::U64) => (DataType::Int64, false),
                    ColumnKind::Id(_) => (DataType::Utf8, false),
                    ColumnKind::Attribute(AttributeType::Scalar(scalar)) => (scalar.arrow(), true),
                    ColumnKind::Attribute(AttributeType::List(scalar)) => {
                        (self.list_type(&column.name, scalar.arrow()), true)
                    }
                    ColumnKind::Attribute(AttributeType::Json) => (DataType::Utf8, true),
                    ColumnKind::Vector { .. } => {
                        (self.list_type(&column.name, DataType::Float32), true)
                    }
                    ColumnKind::Seq => (DataType::Int64, false),
                    ColumnKind::Ts => (
                        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                        false,
                    ),
                    ColumnKind::Embed => (DataType::Utf8, true),
                };
                self.field(&column.name, data_type, nullable)
            })
            .collect::<Vec<_>>();
        Ok(Schema::new(fields))
    }

    /// The Iceberg schema (`schemas[]` entry in table metadata).
    pub fn iceberg_schema(&self, schema_id: i32) -> Result<Value, SchemaError> {
        let mut fields = Vec::new();
        for column in self.columns()? {
            let id = self.field_id(&column.name);
            let list = |element: &str| {
                json!({
                    "type": "list",
                    "element-id": self.field_id(&format!("{}.element", column.name)),
                    "element": element,
                    "element-required": true,
                })
            };
            let (ty, required) = match column.kind {
                ColumnKind::Id(IdType::U64) => (json!("long"), true),
                ColumnKind::Id(_) => (json!("string"), true),
                ColumnKind::Attribute(AttributeType::Scalar(scalar)) => {
                    (json!(scalar.iceberg()), false)
                }
                ColumnKind::Attribute(AttributeType::List(scalar)) => {
                    (list(scalar.iceberg()), false)
                }
                ColumnKind::Attribute(AttributeType::Json) => (json!("string"), false),
                ColumnKind::Vector { .. } => (list("float"), false),
                ColumnKind::Seq => (json!("long"), true),
                ColumnKind::Ts => (json!("timestamptz"), true),
                ColumnKind::Embed => (json!("string"), false),
            };
            fields.push(json!({"id": id, "name": column.name, "required": required, "type": ty}));
        }
        Ok(json!({"type": "struct", "schema-id": schema_id, "fields": fields}))
    }

    /// Highest field id in use (`last-column-id`).
    pub fn last_column_id(&self) -> i32 {
        self.arrow_field_ids.values().copied().max().unwrap_or(0)
    }

    /// Table properties that describe the vector columns.
    pub fn vector_properties(&self) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        for (name, vector) in &self.vectors {
            out.insert(
                format!("hevlayer.vector.{name}.dimensions"),
                vector.dimensions.to_string(),
            );
            out.insert(
                format!("hevlayer.vector.{name}.metric"),
                vector.metric.clone(),
            );
        }
        out
    }
}

/// One table column and how its values are encoded.
#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub name: String,
    pub kind: ColumnKind,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ColumnKind {
    Id(IdType),
    Attribute(AttributeType),
    Vector { dimensions: u32 },
    Seq,
    Ts,
    Embed,
}

fn declaration_type(definition: &Value) -> Result<&str, SchemaError> {
    match definition {
        Value::String(wire) => Ok(wire),
        Value::Object(object) => match object.get("type").and_then(Value::as_str) {
            Some(wire) => Ok(wire),
            None => invalid("schema attribute needs a type"),
        },
        _ => invalid("schema attribute must be an object or a type string"),
    }
}

/// Parse one wire declaration (`{"type": ..., ...}` or the bare type).
pub fn parse_declaration(
    name: &str,
    definition: &Value,
    default_metric: Option<&str>,
) -> Result<Declared, SchemaError> {
    let wire = declaration_type(definition)?;
    let mut flags = match definition {
        Value::Object(object) => object.clone(),
        _ => Map::new(),
    };
    flags.remove("type");
    if let Some((dimensions, _)) = parse_vector_type(wire)? {
        let declared_metric = flags
            .get("ann")
            .and_then(|ann| ann.get("distance_metric"))
            .and_then(Value::as_str);
        let Some(metric) = declared_metric.or(default_metric) else {
            return invalid(format!(
                "vector {name:?} has no distance metric: the engine's schema does not report one, so pass it explicitly"
            ));
        };
        return Ok(Declared::Vector(VectorSpec {
            wire_type: wire.to_string(),
            dimensions,
            metric: metric.to_string(),
            flags,
        }));
    }
    AttributeType::parse(wire)?;
    Ok(Declared::Attribute(AttributeSpec {
        wire_type: wire.to_string(),
        flags,
    }))
}

fn infer_scalar(value: &Value) -> Result<Option<Scalar>, SchemaError> {
    Ok(match value {
        Value::Null => None,
        Value::String(_) => Some(Scalar::String),
        Value::Bool(_) => Some(Scalar::Bool),
        Value::Number(number) if number.is_i64() || number.is_u64() => Some(Scalar::Int),
        Value::Number(_) => Some(Scalar::Float),
        Value::Array(_) => return invalid("nested arrays have no archive type"),
        Value::Object(_) => return invalid("objects inside arrays have no archive type"),
    })
}

/// Infer an undeclared attribute's type from its first non-null value:
/// string → `string`, integer → `int`, other number → `float`, bool → `bool`,
/// a homogeneous array → `[]T`, a numeric array on a vector field → vector,
/// an object → `json`. `None` when the value carries no type (null, an empty
/// array, an array of nulls). Deterministic: the same value always infers the
/// same type, whichever engine holds the namespace.
pub fn infer(
    name: &str,
    value: &Value,
    metric: Option<&str>,
) -> Result<Option<Declared>, SchemaError> {
    let attribute = |ty| Ok(Some(Declared::Attribute(AttributeSpec::new(ty))));
    match value {
        Value::Null => Ok(None),
        Value::Object(_) => attribute(AttributeType::Json),
        Value::Array(items) if is_vector_field(name) => {
            if items.is_empty() || !items.iter().all(Value::is_number) {
                return invalid(format!("vector {name:?} must be a non-empty numeric array"));
            }
            let Some(metric) = metric else {
                return invalid(format!(
                    "distance_metric is required when a write introduces vector {name:?}"
                ));
            };
            Ok(Some(Declared::Vector(VectorSpec {
                wire_type: format!("[{}]f32", items.len()),
                dimensions: items.len() as u32,
                metric: metric.to_string(),
                flags: Map::new(),
            })))
        }
        Value::Array(items) => {
            let mut found: Option<Scalar> = None;
            for item in items {
                match (infer_scalar(item)?, found) {
                    (None, _) => {}
                    (Some(scalar), None) => found = Some(scalar),
                    (Some(Scalar::Float), Some(Scalar::Int)) => found = Some(Scalar::Float),
                    (Some(Scalar::Int), Some(Scalar::Float)) => {}
                    (Some(scalar), Some(existing)) if scalar == existing => {}
                    _ => {
                        return invalid(format!(
                            "array attribute {name:?} must have one element type"
                        ))
                    }
                }
            }
            match found {
                Some(scalar) => attribute(AttributeType::List(scalar)),
                None => Ok(None),
            }
        }
        scalar => match infer_scalar(scalar)? {
            Some(scalar) => attribute(AttributeType::Scalar(scalar)),
            None => Ok(None),
        },
    }
}

/// The field a numeric array is inferred as a vector on: `vector`, as on
/// turbopuffer and Luxir. Other vector attributes must be declared.
pub fn is_vector_field(name: &str) -> bool {
    name == "vector"
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> NamespaceSchema {
        NamespaceSchema::from_wire(
            &json!({
                "id": {"type": "string"},
                "title": {"type": "string", "full_text_search": true, "filterable": true},
                "views": "int",
                "big": {"type": "uint"},
                "score": {"type": "float"},
                "live": {"type": "bool"},
                "at": {"type": "datetime"},
                "ref": {"type": "uuid"},
                "tags": {"type": "[]string"},
                "counts": {"type": "[]int"},
                "weights": {"type": "[]float"},
                "flags": {"type": "[]bool"},
                "times": {"type": "[]datetime"},
                "refs": {"type": "[]uuid"},
                "ucounts": {"type": "[]uint"},
                "meta": {"type": "json"},
                "vector": {"type": "[4]f32", "ann": true},
                "half": {"type": "[2]f16", "ann": {"distance_metric": "dot_product"}},
            }),
            Some("cosine_distance"),
        )
        .unwrap()
    }

    fn arrow_type(schema: &NamespaceSchema, name: &str) -> (DataType, bool) {
        let arrow = schema.arrow_schema().unwrap();
        let field = arrow.field_with_name(name).unwrap();
        (field.data_type().clone(), field.is_nullable())
    }

    fn list_of(element: DataType) -> impl Fn(&DataType) -> bool {
        move |data_type| match data_type {
            DataType::List(field) => {
                field.name() == "element" && !field.is_nullable() && field.data_type() == &element
            }
            _ => false,
        }
    }

    #[test]
    fn every_declared_type_maps_to_its_arrow_type() {
        let schema = schema();
        let utc = || DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        // Scalars: all nullable.
        for (name, expected) in [
            ("title", DataType::Utf8),
            ("views", DataType::Int64),
            ("big", DataType::Int64),
            ("score", DataType::Float64),
            ("live", DataType::Boolean),
            ("at", utc()),
            ("ref", DataType::Utf8),
            ("meta", DataType::Utf8),
        ] {
            assert_eq!(arrow_type(&schema, name), (expected, true), "{name}");
        }
        // Lists: nullable column, required elements named `element`.
        for (name, element) in [
            ("tags", DataType::Utf8),
            ("counts", DataType::Int64),
            ("ucounts", DataType::Int64),
            ("weights", DataType::Float64),
            ("flags", DataType::Boolean),
            ("times", utc()),
            ("refs", DataType::Utf8),
            // Vectors are list<float32>, f16 included.
            ("vector", DataType::Float32),
            ("half", DataType::Float32),
        ] {
            let (data_type, nullable) = arrow_type(&schema, name);
            assert!(list_of(element)(&data_type), "{name}: {data_type:?}");
            assert!(nullable, "{name}");
        }
        // id and the archive's columns.
        assert_eq!(arrow_type(&schema, "id"), (DataType::Utf8, false));
        assert_eq!(arrow_type(&schema, SEQ_COLUMN), (DataType::Int64, false));
        assert_eq!(arrow_type(&schema, TS_COLUMN), (utc(), false));
        assert_eq!(arrow_type(&schema, EMBED_COLUMN), (DataType::Utf8, true));
    }

    #[test]
    fn id_types_map_and_keep_their_declaration() {
        for (wire, id_type, arrow) in [
            ("string", IdType::String, DataType::Utf8),
            ("uuid", IdType::Uuid, DataType::Utf8),
            ("uint", IdType::U64, DataType::Int64),
        ] {
            let schema = NamespaceSchema::from_wire(&json!({"id": {"type": wire}}), None).unwrap();
            assert_eq!(schema.id_type, id_type);
            assert_eq!(arrow_type(&schema, "id"), (arrow, false), "{wire}");
        }
        // No declared id is a string id.
        let schema = NamespaceSchema::from_wire(&json!({}), None).unwrap();
        assert_eq!(schema.id_type, IdType::String);
        assert!(NamespaceSchema::from_wire(&json!({"id": "float"}), None).is_err());
        let manifest = serde_json::to_value(NamespaceSchema::new(IdType::U64)).unwrap();
        assert_eq!(manifest["idType"], "u64");
    }

    #[test]
    fn vectors_keep_dimensions_metric_and_declared_precision() {
        let schema = schema();
        let vector = &schema.vectors["vector"];
        assert_eq!(
            (vector.dimensions, vector.metric.as_str()),
            (4, "cosine_distance")
        );
        assert_eq!(vector.precision(), VectorPrecision::F32);
        let half = &schema.vectors["half"];
        assert_eq!(half.wire_type, "[2]f16");
        assert_eq!(half.precision(), VectorPrecision::F16);
        assert_eq!(half.metric, "dot_product");
        let properties = schema.vector_properties();
        assert_eq!(properties["hevlayer.vector.vector.dimensions"], "4");
        assert_eq!(properties["hevlayer.vector.half.metric"], "dot_product");
        // A rebuild declares the original precision again.
        assert_eq!(schema.to_wire()["half"]["type"], "[2]f16");
        assert_eq!(schema.distance_metric(), Some("cosine_distance"));
        // No metric anywhere is an error, not a guess.
        assert!(NamespaceSchema::from_wire(&json!({"vector": "[4]f32"}), None).is_err());
        assert!(
            NamespaceSchema::from_wire(&json!({"vector": "[0]f32"}), Some("cosine_distance"))
                .is_err()
        );
        assert!(
            NamespaceSchema::from_wire(&json!({"vector": "[4]f32"}), Some("manhattan")).is_err()
        );
    }

    #[test]
    fn manifest_form_round_trips_and_keeps_declarations() {
        let schema = schema();
        let manifest = serde_json::to_value(&schema).unwrap();
        assert_eq!(
            manifest["attributes"]["title"],
            json!({"type": "string", "full_text_search": true, "filterable": true})
        );
        assert_eq!(manifest["attributes"]["ref"]["type"], "uuid");
        assert_eq!(manifest["attributes"]["big"]["type"], "uint");
        assert_eq!(manifest["vectors"]["vector"]["dimensions"], 4);
        assert_eq!(manifest["idType"], "string");
        assert_eq!(manifest["arrowFieldIds"]["id"], 1);
        let back: NamespaceSchema = serde_json::from_value(manifest).unwrap();
        assert_eq!(back, schema);
        // The wire schema recreates the namespace as declared.
        let wire = schema.to_wire();
        assert_eq!(wire["title"]["full_text_search"], true);
        assert_eq!(wire["ref"]["type"], "uuid");
        assert_eq!(wire["vector"], json!({"type": "[4]f32", "ann": true}));
        assert!(wire.get("id").is_none());
    }

    #[test]
    fn field_ids_are_unique_stable_and_cover_list_elements() {
        let mut schema = schema();
        let ids: Vec<i32> = schema.arrow_field_ids.values().copied().collect();
        let mut unique = ids.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), ids.len());
        assert!(schema.arrow_field_ids.contains_key("tags.element"));
        assert!(schema.arrow_field_ids.contains_key("vector.element"));
        let before = schema.arrow_field_ids.clone();
        let last = schema.last_column_id();
        // Adding a column keeps every existing id and takes a new one.
        let change = schema
            .evolve(
                "added",
                Declared::Attribute(AttributeSpec::new(AttributeType::Scalar(Scalar::String))),
            )
            .unwrap();
        assert_eq!(change, Change::Column);
        assert!(change.bumps_version());
        for (name, id) in &before {
            assert_eq!(schema.arrow_field_ids[name], *id);
        }
        assert_eq!(schema.arrow_field_ids["added"], last + 1);
        // Iceberg and Arrow agree on ids.
        let iceberg = schema.iceberg_schema(0).unwrap();
        let arrow = schema.arrow_schema().unwrap();
        for field in iceberg["fields"].as_array().unwrap() {
            let name = field["name"].as_str().unwrap();
            let arrow_id = &arrow.field_with_name(name).unwrap().metadata()[PARQUET_FIELD_ID];
            assert_eq!(arrow_id, &field["id"].to_string(), "{name}");
        }
        let tags = iceberg["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["name"] == "tags")
            .unwrap();
        assert_eq!(
            tags["type"]["element-id"],
            schema.arrow_field_ids["tags.element"]
        );
        assert_eq!(tags["type"]["element-required"], true);
    }

    #[test]
    fn iceberg_types_follow_the_table() {
        let schema = schema();
        let iceberg = schema.iceberg_schema(0).unwrap();
        let ty = |name: &str| {
            iceberg["fields"]
                .as_array()
                .unwrap()
                .iter()
                .find(|f| f["name"] == name)
                .unwrap()["type"]
                .clone()
        };
        assert_eq!(ty("views"), "long");
        assert_eq!(ty("big"), "long");
        assert_eq!(ty("score"), "double");
        assert_eq!(ty("live"), "boolean");
        assert_eq!(ty("at"), "timestamptz");
        assert_eq!(ty("ref"), "string");
        assert_eq!(ty("meta"), "string");
        assert_eq!(ty("vector")["element"], "float");
        assert_eq!(ty("half")["element"], "float");
        assert_eq!(ty(SEQ_COLUMN), "long");
        assert_eq!(ty(TS_COLUMN), "timestamptz");
    }

    #[test]
    fn inference_is_deterministic_per_value_shape() {
        let attribute = |value: Value| match infer("a", &value, None).unwrap() {
            Some(Declared::Attribute(spec)) => Some(spec.wire_type),
            Some(Declared::Vector(_)) => panic!("not a vector"),
            None => None,
        };
        assert_eq!(attribute(json!("x")).as_deref(), Some("string"));
        assert_eq!(attribute(json!(7)).as_deref(), Some("int"));
        assert_eq!(attribute(json!(u64::MAX)).as_deref(), Some("int"));
        assert_eq!(attribute(json!(1.5)).as_deref(), Some("float"));
        assert_eq!(attribute(json!(true)).as_deref(), Some("bool"));
        assert_eq!(attribute(json!(["a", "b"])).as_deref(), Some("[]string"));
        assert_eq!(attribute(json!([1, 2])).as_deref(), Some("[]int"));
        assert_eq!(attribute(json!([1, 2.5])).as_deref(), Some("[]float"));
        assert_eq!(attribute(json!([2.5, 1])).as_deref(), Some("[]float"));
        assert_eq!(attribute(json!([true])).as_deref(), Some("[]bool"));
        assert_eq!(attribute(json!({"k": 1})).as_deref(), Some("json"));
        // No type to infer yet.
        assert_eq!(attribute(json!(null)), None);
        assert_eq!(attribute(json!([])), None);
        assert_eq!(attribute(json!([null])), None);
        // Mixed arrays are refused.
        assert!(infer("a", &json!(["a", 1]), None).is_err());
        assert!(infer("a", &json!([[1]]), None).is_err());
        // A numeric array on the vector field is a vector.
        match infer("vector", &json!([0.1, 0.2, 0.3]), Some("cosine_distance")).unwrap() {
            Some(Declared::Vector(vector)) => {
                assert_eq!(vector.wire_type, "[3]f32");
                assert_eq!(vector.dimensions, 3);
            }
            other => panic!("{other:?}"),
        }
        assert!(infer("vector", &json!([0.1]), None).is_err());
        assert!(infer("vector", &json!([]), Some("cosine_distance")).is_err());
        // Same input, same answer.
        assert_eq!(
            infer("a", &json!([1, 2.5]), None).unwrap(),
            infer("a", &json!([1, 2.5]), None).unwrap()
        );
    }

    #[test]
    fn observe_row_infers_once_and_keeps_the_first_type() {
        let mut schema = NamespaceSchema::new(IdType::String);
        let row = json!({"id": "1", "n": 1, "s": null, "vector": [1.0, 0.0]});
        let change = schema
            .observe_row(row.as_object().unwrap(), Some("cosine_distance"))
            .unwrap();
        assert_eq!(change, Change::Column);
        assert_eq!(schema.attributes["n"].wire_type, "int");
        assert!(!schema.attributes.contains_key("s"));
        assert_eq!(schema.vectors["vector"].dimensions, 2);
        // A later float in an int column does not re-infer.
        let row = json!({"id": "2", "n": 1.5, "s": "now"});
        let change = schema.observe_row(row.as_object().unwrap(), None).unwrap();
        assert_eq!(change, Change::Column);
        assert_eq!(schema.attributes["n"].wire_type, "int");
        assert_eq!(schema.attributes["s"].wire_type, "string");
        let again = schema.observe_row(row.as_object().unwrap(), None).unwrap();
        assert_eq!(again, Change::Unchanged);
    }

    #[test]
    fn evolution_refuses_type_dimension_and_metric_changes() {
        let mut schema = schema();
        let attribute = |wire: &str| {
            Declared::Attribute(AttributeSpec {
                wire_type: wire.into(),
                flags: Map::new(),
            })
        };
        // Type changes, including the "safe" widenings and string/uuid.
        for (name, wire) in [
            ("views", "float"),
            ("views", "uint"),
            ("score", "int"),
            ("title", "uuid"),
            ("tags", "string"),
            ("title", "[]string"),
            ("meta", "string"),
        ] {
            let error = schema.evolve(name, attribute(wire)).unwrap_err();
            assert!(
                error.to_string().contains("refused"),
                "{name} -> {wire}: {error}"
            );
        }
        // Vector changes.
        let vector = |wire: &str, dimensions: u32, metric: &str| {
            Declared::Vector(VectorSpec {
                wire_type: wire.into(),
                dimensions,
                metric: metric.into(),
                flags: Map::new(),
            })
        };
        assert!(schema
            .evolve("vector", vector("[8]f32", 8, "cosine_distance"))
            .is_err());
        assert!(schema
            .evolve("vector", vector("[4]f32", 4, "dot_product"))
            .is_err());
        assert!(schema
            .evolve("vector", vector("[4]f16", 4, "cosine_distance"))
            .is_err());
        assert!(schema.evolve("vector", attribute("string")).is_err());
        assert!(schema
            .evolve("title", vector("[4]f32", 4, "cosine_distance"))
            .is_err());
        // A new model with new dimensions is a new vector column.
        assert_eq!(
            schema
                .evolve("vector_v2", vector("[8]f32", 8, "cosine_distance"))
                .unwrap(),
            Change::Column
        );
        // Reserved names.
        for name in ["id", SEQ_COLUMN, TS_COLUMN, EMBED_COLUMN, "x.element", ""] {
            assert!(schema.evolve(name, attribute("string")).is_err(), "{name}");
        }
    }

    #[test]
    fn flags_change_the_manifest_not_the_arrow_schema() {
        let mut schema = schema();
        let arrow = schema.arrow_schema().unwrap();
        let mut flags = Map::new();
        flags.insert("full_text_search".into(), json!(false));
        let change = schema
            .evolve(
                "title",
                Declared::Attribute(AttributeSpec {
                    wire_type: "string".into(),
                    flags,
                }),
            )
            .unwrap();
        assert_eq!(change, Change::Flags);
        assert!(change.bumps_version());
        assert_eq!(schema.arrow_schema().unwrap(), arrow);
        assert_eq!(schema.attributes["title"].flags["full_text_search"], false);
        // The same declaration again changes nothing.
        let same = Declared::Attribute(schema.attributes["title"].clone());
        assert_eq!(schema.evolve("title", same).unwrap(), Change::Unchanged);
    }

    #[test]
    fn unknown_types_are_refused() {
        for wire in ["decimal", "[]json", "[]", "[4]f64", "bytes"] {
            assert!(
                NamespaceSchema::from_wire(&json!({"a": wire}), Some("cosine_distance")).is_err(),
                "{wire}"
            );
        }
    }
}
