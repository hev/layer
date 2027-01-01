//! Rows <-> Arrow record batches under a [`NamespaceSchema`], and the
//! value-based logical size.
//!
//! Encoding refuses values the mapping cannot hold exactly: a `uint` above
//! `i64::MAX`, a null list element, a vector of the wrong length. Nothing is
//! truncated or coerced silently.
use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Float32Builder, Float64Builder, Int64Builder, ListBuilder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, SchemaRef};
use serde_json::{Map, Number, Value};

use crate::schema::{
    AttributeType, Column, ColumnKind, IdType, NamespaceSchema, Scalar, SchemaError, ID_COLUMN,
};

fn invalid<T>(message: impl Into<String>) -> Result<T, SchemaError> {
    Err(SchemaError::Invalid(message.into()))
}

/// The archive's stamps on one row.
#[derive(Clone, Copy, Debug)]
pub struct Stamp<'a> {
    /// Namespace write sequence; backfilled rows carry 0.
    pub seq: i64,
    /// Admission time, microseconds since the epoch (UTC).
    pub ts_micros: i64,
    /// Embedding profile set id; `None` when the client supplied vectors.
    pub embed: Option<&'a str>,
}

enum Builder {
    String(StringBuilder),
    Int(Int64Builder),
    Float(Float64Builder),
    Bool(BooleanBuilder),
    Timestamp(TimestampMicrosecondBuilder),
    StringList(ListBuilder<StringBuilder>),
    IntList(ListBuilder<Int64Builder>),
    FloatList(ListBuilder<Float64Builder>),
    BoolList(ListBuilder<BooleanBuilder>),
    TimestampList(ListBuilder<TimestampMicrosecondBuilder>),
    Vector(ListBuilder<Float32Builder>),
}

fn element_field(field: &Field) -> Arc<Field> {
    match field.data_type() {
        DataType::List(element) => element.clone(),
        _ => unreachable!("list column without a list type"),
    }
}

impl Builder {
    fn new(column: &Column, field: &Field) -> Self {
        let timestamp = || TimestampMicrosecondBuilder::new().with_timezone("UTC");
        match column.kind {
            ColumnKind::Id(IdType::U64) | ColumnKind::Seq => Self::Int(Int64Builder::new()),
            ColumnKind::Id(_) | ColumnKind::Embed => Self::String(StringBuilder::new()),
            ColumnKind::Ts => Self::Timestamp(timestamp()),
            ColumnKind::Attribute(AttributeType::Json) => Self::String(StringBuilder::new()),
            ColumnKind::Attribute(AttributeType::Scalar(scalar)) => match scalar {
                Scalar::String | Scalar::Uuid => Self::String(StringBuilder::new()),
                Scalar::Int | Scalar::Uint => Self::Int(Int64Builder::new()),
                Scalar::Float => Self::Float(Float64Builder::new()),
                Scalar::Bool => Self::Bool(BooleanBuilder::new()),
                Scalar::Datetime => Self::Timestamp(timestamp()),
            },
            ColumnKind::Attribute(AttributeType::List(scalar)) => {
                let element = element_field(field);
                match scalar {
                    Scalar::String | Scalar::Uuid => {
                        Self::StringList(ListBuilder::new(StringBuilder::new()).with_field(element))
                    }
                    Scalar::Int | Scalar::Uint => {
                        Self::IntList(ListBuilder::new(Int64Builder::new()).with_field(element))
                    }
                    Scalar::Float => {
                        Self::FloatList(ListBuilder::new(Float64Builder::new()).with_field(element))
                    }
                    Scalar::Bool => {
                        Self::BoolList(ListBuilder::new(BooleanBuilder::new()).with_field(element))
                    }
                    Scalar::Datetime => {
                        Self::TimestampList(ListBuilder::new(timestamp()).with_field(element))
                    }
                }
            }
            ColumnKind::Vector { .. } => Self::Vector(
                ListBuilder::new(Float32Builder::new()).with_field(element_field(field)),
            ),
        }
    }

    fn append_null(&mut self) {
        match self {
            Self::String(b) => b.append_null(),
            Self::Int(b) => b.append_null(),
            Self::Float(b) => b.append_null(),
            Self::Bool(b) => b.append_null(),
            Self::Timestamp(b) => b.append_null(),
            Self::StringList(b) => b.append_null(),
            Self::IntList(b) => b.append_null(),
            Self::FloatList(b) => b.append_null(),
            Self::BoolList(b) => b.append_null(),
            Self::TimestampList(b) => b.append_null(),
            Self::Vector(b) => b.append_null(),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::String(b) => Arc::new(b.finish()),
            Self::Int(b) => Arc::new(b.finish()),
            Self::Float(b) => Arc::new(b.finish()),
            Self::Bool(b) => Arc::new(b.finish()),
            Self::Timestamp(b) => Arc::new(b.finish()),
            Self::StringList(b) => Arc::new(b.finish()),
            Self::IntList(b) => Arc::new(b.finish()),
            Self::FloatList(b) => Arc::new(b.finish()),
            Self::BoolList(b) => Arc::new(b.finish()),
            Self::TimestampList(b) => Arc::new(b.finish()),
            Self::Vector(b) => Arc::new(b.finish()),
        }
    }
}

/// Canonical lowercase UUID text, or an error.
fn canonical_uuid(name: &str, value: &str) -> Result<String, SchemaError> {
    match uuid::Uuid::parse_str(value) {
        Ok(uuid) => Ok(uuid.hyphenated().to_string()),
        Err(_) => invalid(format!("{name:?}: {value:?} is not a UUID")),
    }
}

/// An integer for an `int64` column. `uint` values above `i64::MAX` are
/// refused: Iceberg v2 has no unsigned types.
fn int64(name: &str, scalar: Scalar, value: &Value) -> Result<i64, SchemaError> {
    let Value::Number(number) = value else {
        return invalid(format!("{name:?}: expected an integer, got {value}"));
    };
    if let Some(signed) = number.as_i64() {
        if scalar == Scalar::Uint && signed < 0 {
            return invalid(format!(
                "{name:?}: {signed} is negative in a uint attribute"
            ));
        }
        return Ok(signed);
    }
    if number.is_u64() {
        return invalid(format!(
            "{name:?}: {number} is above i64::MAX; the archive stores {} as int64 and refuses it",
            scalar.wire()
        ));
    }
    // Engines that store integers as doubles hand back 3.0 for 3.
    match number.as_f64() {
        Some(float) if float.fract() == 0.0 && float.abs() < 9.0e15 => Ok(float as i64),
        _ => invalid(format!("{name:?}: {number} is not an integer")),
    }
}

/// Microseconds since the epoch from an RFC 3339 string, or from an integer
/// number of milliseconds (both are accepted on the turbopuffer wire).
fn micros(name: &str, value: &Value) -> Result<i64, SchemaError> {
    match value {
        Value::String(text) => match chrono::DateTime::parse_from_rfc3339(text) {
            Ok(instant) => Ok(instant.timestamp_micros()),
            Err(_) => match chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d") {
                Ok(date) => Ok(date
                    .and_hms_opt(0, 0, 0)
                    .map(|midnight| midnight.and_utc().timestamp_micros())
                    .unwrap_or(0)),
                Err(_) => invalid(format!("{name:?}: {text:?} is not an RFC 3339 datetime")),
            },
        },
        Value::Number(number) => match number.as_i64() {
            Some(millis) => millis
                .checked_mul(1_000)
                .ok_or(())
                .or_else(|_| invalid(format!("{name:?}: {millis} ms is out of range"))),
            None => invalid(format!(
                "{name:?}: {number} is not an integer of milliseconds"
            )),
        },
        other => invalid(format!("{name:?}: expected a datetime, got {other}")),
    }
}

fn string<'a>(name: &str, value: &'a Value) -> Result<&'a str, SchemaError> {
    match value {
        Value::String(text) => Ok(text),
        other => invalid(format!("{name:?}: expected a string, got {other}")),
    }
}

fn float64(name: &str, value: &Value) -> Result<f64, SchemaError> {
    match value.as_f64() {
        Some(float) if value.is_number() => Ok(float),
        _ => invalid(format!("{name:?}: expected a number, got {value}")),
    }
}

fn boolean(name: &str, value: &Value) -> Result<bool, SchemaError> {
    match value {
        Value::Bool(flag) => Ok(*flag),
        other => invalid(format!("{name:?}: expected a bool, got {other}")),
    }
}

fn sort_keys(value: &Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut keys: Vec<&String> = object.keys().collect();
            keys.sort();
            let mut sorted = Map::new();
            for key in keys {
                sorted.insert(key.clone(), sort_keys(&object[key]));
            }
            Value::Object(sorted)
        }
        Value::Array(items) => Value::Array(items.iter().map(sort_keys).collect()),
        other => other.clone(),
    }
}

/// Canonical JSON: object keys sorted, no insignificant whitespace.
pub fn canonical_json(value: &Value) -> String {
    sort_keys(value).to_string()
}

/// Encodes rows into record batches of one schema.
pub struct RowEncoder {
    arrow: SchemaRef,
    columns: Vec<Column>,
    builders: Vec<Builder>,
    rows: usize,
    logical_bytes: u64,
    buffered_bytes: usize,
}

impl RowEncoder {
    pub fn new(schema: &NamespaceSchema) -> Result<Self, SchemaError> {
        let arrow = Arc::new(schema.arrow_schema()?);
        let columns = schema.columns()?;
        let builders = columns
            .iter()
            .zip(arrow.fields())
            .map(|(column, field)| Builder::new(column, field))
            .collect();
        Ok(Self {
            arrow,
            columns,
            builders,
            rows: 0,
            logical_bytes: 0,
            buffered_bytes: 0,
        })
    }

    pub fn arrow_schema(&self) -> SchemaRef {
        self.arrow.clone()
    }

    /// Rows pushed since the last [`Self::finish`].
    pub fn len(&self) -> usize {
        self.rows
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Approximate uncompressed bytes buffered since the last finish.
    pub fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    /// Logical bytes of every row pushed over the encoder's lifetime.
    pub fn logical_bytes(&self) -> u64 {
        self.logical_bytes
    }

    /// Validate one row against the schema without buffering it.
    fn check(&self, id: &str, attributes: &Map<String, Value>) -> Result<(), SchemaError> {
        for name in attributes.keys() {
            if name != ID_COLUMN && !self.columns.iter().any(|column| &column.name == name) {
                return invalid(format!(
                    "attribute {name:?} of row {id:?} is not in the namespace schema"
                ));
            }
        }
        Ok(())
    }

    /// Append one row. `attributes` holds attributes and vectors by name; a
    /// null and an absent attribute are the same thing. On error nothing is
    /// buffered for this row.
    pub fn push(
        &mut self,
        id: &str,
        attributes: &Map<String, Value>,
        stamp: Stamp<'_>,
    ) -> Result<(), SchemaError> {
        self.check(id, attributes)?;
        // Encode into owned cells first so a refused value leaves every
        // builder at the same length.
        let mut cells = Vec::with_capacity(self.columns.len());
        let mut logical = 0u64;
        for column in &self.columns {
            let cell = match column.kind {
                ColumnKind::Id(id_type) => {
                    let cell = encode_id(id_type, id)?;
                    logical += cell.logical_bytes();
                    cell
                }
                ColumnKind::Seq => Cell::Int(stamp.seq),
                ColumnKind::Ts => Cell::Timestamp(stamp.ts_micros),
                ColumnKind::Embed => match stamp.embed {
                    Some(embed) => Cell::String(embed.to_string()),
                    None => Cell::Null,
                },
                ColumnKind::Attribute(ty) => {
                    let cell = match attributes.get(&column.name) {
                        None | Some(Value::Null) => Cell::Null,
                        Some(value) => encode_attribute(&column.name, ty, value)?,
                    };
                    logical += cell.logical_bytes();
                    cell
                }
                ColumnKind::Vector { dimensions } => {
                    let cell = match attributes.get(&column.name) {
                        None | Some(Value::Null) => Cell::Null,
                        Some(value) => encode_vector(&column.name, dimensions, value)?,
                    };
                    logical += cell.logical_bytes();
                    cell
                }
            };
            cells.push(cell);
        }
        for (builder, cell) in self.builders.iter_mut().zip(cells) {
            self.buffered_bytes += cell.buffered_bytes();
            cell.append(builder);
        }
        self.rows += 1;
        self.logical_bytes += logical;
        Ok(())
    }

    /// The buffered rows as one record batch; the encoder is empty afterwards.
    pub fn finish(&mut self) -> Result<RecordBatch, SchemaError> {
        let arrays: Vec<ArrayRef> = self.builders.iter_mut().map(Builder::finish).collect();
        self.rows = 0;
        self.buffered_bytes = 0;
        RecordBatch::try_new(self.arrow.clone(), arrays)
            .map_err(|error| SchemaError::Invalid(format!("record batch: {error}")))
    }
}

enum Cell {
    Null,
    String(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Timestamp(i64),
    StringList(Vec<String>),
    IntList(Vec<i64>),
    FloatList(Vec<f64>),
    BoolList(Vec<bool>),
    TimestampList(Vec<i64>),
    Vector(Vec<f32>),
}

impl Cell {
    /// The value-based size: UTF-8 length for text, 8 for 64-bit values and
    /// timestamps, 1 for a bool, 4 per vector dimension, the sum of elements
    /// for a list, 0 for null.
    fn logical_bytes(&self) -> u64 {
        match self {
            Self::Null => 0,
            Self::String(text) => text.len() as u64,
            Self::Int(_) | Self::Float(_) | Self::Timestamp(_) => 8,
            Self::Bool(_) => 1,
            Self::StringList(items) => items.iter().map(|item| item.len() as u64).sum(),
            Self::IntList(items) => 8 * items.len() as u64,
            Self::FloatList(items) => 8 * items.len() as u64,
            Self::TimestampList(items) => 8 * items.len() as u64,
            Self::BoolList(items) => items.len() as u64,
            Self::Vector(values) => 4 * values.len() as u64,
        }
    }

    fn buffered_bytes(&self) -> usize {
        // Offsets and validity are small next to the values; count 8 per cell.
        self.logical_bytes() as usize + 8
    }

    fn append(self, builder: &mut Builder) {
        match (self, builder) {
            (Self::Null, builder) => builder.append_null(),
            (Self::String(value), Builder::String(b)) => b.append_value(value),
            (Self::Int(value), Builder::Int(b)) => b.append_value(value),
            (Self::Float(value), Builder::Float(b)) => b.append_value(value),
            (Self::Bool(value), Builder::Bool(b)) => b.append_value(value),
            (Self::Timestamp(value), Builder::Timestamp(b)) => b.append_value(value),
            (Self::StringList(items), Builder::StringList(b)) => {
                for item in items {
                    b.values().append_value(item);
                }
                b.append(true);
            }
            (Self::IntList(items), Builder::IntList(b)) => {
                b.values().append_slice(&items);
                b.append(true);
            }
            (Self::FloatList(items), Builder::FloatList(b)) => {
                b.values().append_slice(&items);
                b.append(true);
            }
            (Self::BoolList(items), Builder::BoolList(b)) => {
                b.values().append_slice(&items);
                b.append(true);
            }
            (Self::TimestampList(items), Builder::TimestampList(b)) => {
                b.values().append_slice(&items);
                b.append(true);
            }
            (Self::Vector(values), Builder::Vector(b)) => {
                b.values().append_slice(&values);
                b.append(true);
            }
            _ => unreachable!("cell does not match its column builder"),
        }
    }
}

fn encode_id(id_type: IdType, id: &str) -> Result<Cell, SchemaError> {
    if id.is_empty() {
        return invalid("row id must not be empty");
    }
    match id_type {
        IdType::String => Ok(Cell::String(id.to_string())),
        IdType::Uuid => Ok(Cell::String(canonical_uuid(ID_COLUMN, id)?)),
        IdType::U64 => match id.parse::<u64>() {
            Ok(value) if value <= i64::MAX as u64 => Ok(Cell::Int(value as i64)),
            Ok(value) => invalid(format!(
                "id {value} is above i64::MAX; archived namespaces refuse it"
            )),
            Err(_) => invalid(format!("id {id:?} is not an unsigned integer")),
        },
    }
}

fn list_items<'a>(name: &str, value: &'a Value) -> Result<&'a Vec<Value>, SchemaError> {
    let Value::Array(items) = value else {
        return invalid(format!("{name:?}: expected an array, got {value}"));
    };
    if items.iter().any(Value::is_null) {
        return invalid(format!("{name:?}: null list elements are not allowed"));
    }
    Ok(items)
}

fn encode_attribute(name: &str, ty: AttributeType, value: &Value) -> Result<Cell, SchemaError> {
    match ty {
        AttributeType::Json => Ok(Cell::String(canonical_json(value))),
        AttributeType::Scalar(scalar) => match scalar {
            Scalar::String => Ok(Cell::String(string(name, value)?.to_string())),
            Scalar::Uuid => Ok(Cell::String(canonical_uuid(name, string(name, value)?)?)),
            Scalar::Int | Scalar::Uint => Ok(Cell::Int(int64(name, scalar, value)?)),
            Scalar::Float => Ok(Cell::Float(float64(name, value)?)),
            Scalar::Bool => Ok(Cell::Bool(boolean(name, value)?)),
            Scalar::Datetime => Ok(Cell::Timestamp(micros(name, value)?)),
        },
        AttributeType::List(scalar) => {
            let items = list_items(name, value)?;
            match scalar {
                Scalar::String => Ok(Cell::StringList(
                    items
                        .iter()
                        .map(|item| string(name, item).map(str::to_string))
                        .collect::<Result<_, _>>()?,
                )),
                Scalar::Uuid => Ok(Cell::StringList(
                    items
                        .iter()
                        .map(|item| canonical_uuid(name, string(name, item)?))
                        .collect::<Result<_, _>>()?,
                )),
                Scalar::Int | Scalar::Uint => Ok(Cell::IntList(
                    items
                        .iter()
                        .map(|item| int64(name, scalar, item))
                        .collect::<Result<_, _>>()?,
                )),
                Scalar::Float => Ok(Cell::FloatList(
                    items
                        .iter()
                        .map(|item| float64(name, item))
                        .collect::<Result<_, _>>()?,
                )),
                Scalar::Bool => Ok(Cell::BoolList(
                    items
                        .iter()
                        .map(|item| boolean(name, item))
                        .collect::<Result<_, _>>()?,
                )),
                Scalar::Datetime => Ok(Cell::TimestampList(
                    items
                        .iter()
                        .map(|item| micros(name, item))
                        .collect::<Result<_, _>>()?,
                )),
            }
        }
    }
}

/// A vector as `float32`. `f16` and `f32` values are exactly representable;
/// a value outside `float32` range is refused.
fn encode_vector(name: &str, dimensions: u32, value: &Value) -> Result<Cell, SchemaError> {
    let Value::Array(items) = value else {
        return invalid(format!("vector {name:?}: expected an array, got {value}"));
    };
    if items.len() != dimensions as usize {
        return invalid(format!(
            "vector {name:?} expects {dimensions} dimensions, got {}",
            items.len()
        ));
    }
    let mut values = Vec::with_capacity(items.len());
    for item in items {
        match item.as_f64() {
            Some(float) if item.is_number() && float.is_finite() && (float as f32).is_finite() => {
                values.push(float as f32)
            }
            _ => return invalid(format!("vector {name:?}: {item} is not a finite float32")),
        }
    }
    Ok(Cell::Vector(values))
}

fn rfc3339(micros: i64) -> Value {
    match chrono::DateTime::from_timestamp_micros(micros) {
        Some(instant) => {
            Value::String(instant.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
        }
        None => Value::Null,
    }
}

fn float(value: f64) -> Value {
    Number::from_f64(value)
        .map(Value::Number)
        .unwrap_or(Value::Null)
}

fn decode_list(scalar: Scalar, values: &ArrayRef) -> Vec<Value> {
    match scalar {
        Scalar::String | Scalar::Uuid => values
            .as_string::<i32>()
            .iter()
            .map(|item| item.map(Value::from).unwrap_or(Value::Null))
            .collect(),
        Scalar::Int | Scalar::Uint => values
            .as_primitive::<Int64Type>()
            .iter()
            .map(|item| item.map(Value::from).unwrap_or(Value::Null))
            .collect(),
        Scalar::Float => values
            .as_primitive::<Float64Type>()
            .iter()
            .map(|item| item.map(float).unwrap_or(Value::Null))
            .collect(),
        Scalar::Bool => values
            .as_boolean()
            .iter()
            .map(|item| item.map(Value::from).unwrap_or(Value::Null))
            .collect(),
        Scalar::Datetime => values
            .as_primitive::<TimestampMicrosecondType>()
            .iter()
            .map(|item| item.map(rfc3339).unwrap_or(Value::Null))
            .collect(),
    }
}

/// One decoded row: the data columns as a wire row (`id` included), plus the
/// archive's stamps.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DecodedRow {
    /// `id`, attributes and vectors. Null attributes are absent. Datetimes
    /// are RFC 3339, `json` attributes are parsed, vectors widen `float32`
    /// to JSON numbers exactly.
    #[serde(deserialize_with = "crate::compact_spill::decode_row")]
    pub row: Map<String, Value>,
    pub seq: i64,
    pub ts_micros: i64,
    pub embed: Option<String>,
}

/// Decode a record batch written under `schema`. Columns the batch lacks
/// (files older than an added column) read as null.
pub fn decode_batch(
    schema: &NamespaceSchema,
    batch: &RecordBatch,
) -> Result<Vec<DecodedRow>, SchemaError> {
    let columns = schema.columns()?;
    let mut rows: Vec<DecodedRow> = (0..batch.num_rows())
        .map(|_| DecodedRow {
            row: Map::new(),
            seq: 0,
            ts_micros: 0,
            embed: None,
        })
        .collect();
    for column in &columns {
        let Some(array) = batch.column_by_name(&column.name) else {
            if matches!(column.kind, ColumnKind::Id(_)) {
                return invalid("data file has no id column");
            }
            continue;
        };
        let mismatch = || {
            SchemaError::Invalid(format!(
                "column {:?} is {:?} in the data file, which does not match the manifest schema",
                column.name,
                array.data_type()
            ))
        };
        for (index, out) in rows.iter_mut().enumerate() {
            if array.is_null(index) {
                continue;
            }
            let value = match column.kind {
                ColumnKind::Id(IdType::U64) => Value::from(
                    array
                        .as_primitive_opt::<Int64Type>()
                        .ok_or_else(mismatch)?
                        .value(index),
                ),
                ColumnKind::Id(_) => Value::from(
                    array
                        .as_string_opt::<i32>()
                        .ok_or_else(mismatch)?
                        .value(index),
                ),
                ColumnKind::Seq => {
                    out.seq = array
                        .as_primitive_opt::<Int64Type>()
                        .ok_or_else(mismatch)?
                        .value(index);
                    continue;
                }
                ColumnKind::Ts => {
                    out.ts_micros = array
                        .as_primitive_opt::<TimestampMicrosecondType>()
                        .ok_or_else(mismatch)?
                        .value(index);
                    continue;
                }
                ColumnKind::Embed => {
                    out.embed = Some(
                        array
                            .as_string_opt::<i32>()
                            .ok_or_else(mismatch)?
                            .value(index)
                            .to_string(),
                    );
                    continue;
                }
                ColumnKind::Attribute(AttributeType::Json) => {
                    let text = array
                        .as_string_opt::<i32>()
                        .ok_or_else(mismatch)?
                        .value(index);
                    serde_json::from_str(text).map_err(|error| {
                        SchemaError::Invalid(format!(
                            "column {:?} holds invalid JSON: {error}",
                            column.name
                        ))
                    })?
                }
                ColumnKind::Attribute(AttributeType::Scalar(scalar)) => match scalar {
                    Scalar::String | Scalar::Uuid => Value::from(
                        array
                            .as_string_opt::<i32>()
                            .ok_or_else(mismatch)?
                            .value(index),
                    ),
                    Scalar::Int | Scalar::Uint => Value::from(
                        array
                            .as_primitive_opt::<Int64Type>()
                            .ok_or_else(mismatch)?
                            .value(index),
                    ),
                    Scalar::Float => float(
                        array
                            .as_primitive_opt::<Float64Type>()
                            .ok_or_else(mismatch)?
                            .value(index),
                    ),
                    Scalar::Bool => {
                        Value::from(array.as_boolean_opt().ok_or_else(mismatch)?.value(index))
                    }
                    Scalar::Datetime => rfc3339(
                        array
                            .as_primitive_opt::<TimestampMicrosecondType>()
                            .ok_or_else(mismatch)?
                            .value(index),
                    ),
                },
                ColumnKind::Attribute(AttributeType::List(scalar)) => {
                    let values = array
                        .as_list_opt::<i32>()
                        .ok_or_else(mismatch)?
                        .value(index);
                    Value::Array(decode_list(scalar, &values))
                }
                ColumnKind::Vector { .. } => {
                    let values = array
                        .as_list_opt::<i32>()
                        .ok_or_else(mismatch)?
                        .value(index);
                    let values = values
                        .as_primitive_opt::<Float32Type>()
                        .ok_or_else(mismatch)?;
                    // f32 -> f64 is exact, so the engine receives the same
                    // float32 it would have been given originally.
                    Value::Array(values.values().iter().map(|v| float(*v as f64)).collect())
                }
            };
            out.row.insert(column.name.clone(), value);
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::SEQ_COLUMN;
    use serde_json::json;

    const STAMP: Stamp<'static> = Stamp {
        seq: 0,
        ts_micros: 1_700_000_000_000_000,
        embed: None,
    };

    fn schema(extra: Value) -> NamespaceSchema {
        NamespaceSchema::from_wire(&extra, Some("cosine_distance")).unwrap()
    }

    fn full_schema() -> NamespaceSchema {
        schema(json!({
            "title": {"type": "string", "full_text_search": true},
            "views": "int",
            "big": "uint",
            "score": "float",
            "live": "bool",
            "at": "datetime",
            "ref": "uuid",
            "tags": "[]string",
            "counts": "[]int",
            "ucounts": "[]uint",
            "weights": "[]float",
            "flags": "[]bool",
            "times": "[]datetime",
            "refs": "[]uuid",
            "meta": "json",
            "vector": "[4]f32",
            "half": {"type": "[2]f16", "ann": {"distance_metric": "dot_product"}},
        }))
    }

    fn attrs(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    fn round_trip(schema: &NamespaceSchema, id: &str, row: Value) -> DecodedRow {
        let mut encoder = RowEncoder::new(schema).unwrap();
        encoder.push(id, &attrs(row), STAMP).unwrap();
        let batch = encoder.finish().unwrap();
        decode_batch(schema, &batch).unwrap().remove(0)
    }

    fn refuse(schema: &NamespaceSchema, id: &str, row: Value) -> String {
        let mut encoder = RowEncoder::new(schema).unwrap();
        let error = encoder
            .push(id, &attrs(row), STAMP)
            .unwrap_err()
            .to_string();
        // A refused row leaves nothing behind.
        assert_eq!(encoder.len(), 0);
        assert_eq!(encoder.finish().unwrap().num_rows(), 0);
        error
    }

    #[test]
    fn every_type_round_trips_through_arrow() {
        let schema = full_schema();
        let row = json!({
            "title": "Master services agreement",
            "views": -12,
            "big": 9_007_199_254_740_993u64,
            "score": 0.1,
            "live": true,
            "at": "2026-11-18T10:00:00.123456Z",
            "ref": "3F2504E0-4F89-11D3-9A0C-0305E82C3301",
            "tags": ["a", "b", "a"],
            "counts": [3, -1],
            "ucounts": [0, 9_223_372_036_854_775_807u64],
            "weights": [0.5, 2],
            "flags": [true, false],
            "times": ["2026-01-01T00:00:00Z", 1_700_000_000_000i64],
            "refs": ["3F2504E0-4F89-11D3-9A0C-0305E82C3301"],
            "meta": {"b": [1, {"z": 1, "a": 2}], "a": null},
            "vector": [0.1, -0.25, 3.0, 1e-7],
            "half": [0.5, -1.5],
        });
        let decoded = round_trip(&schema, "doc-1", row);
        let out = Value::Object(decoded.row);
        assert_eq!(out["id"], "doc-1");
        assert_eq!(out["title"], "Master services agreement");
        assert_eq!(out["views"], -12);
        assert_eq!(out["big"], 9_007_199_254_740_993u64);
        assert_eq!(out["score"], 0.1);
        assert_eq!(out["live"], true);
        assert_eq!(out["at"], "2026-11-18T10:00:00.123456Z");
        // uuids are canonical lowercase.
        assert_eq!(out["ref"], "3f2504e0-4f89-11d3-9a0c-0305e82c3301");
        assert_eq!(out["refs"], json!(["3f2504e0-4f89-11d3-9a0c-0305e82c3301"]));
        // Lists keep order and duplicates.
        assert_eq!(out["tags"], json!(["a", "b", "a"]));
        assert_eq!(out["counts"], json!([3, -1]));
        assert_eq!(out["ucounts"], json!([0, 9_223_372_036_854_775_807u64]));
        assert_eq!(out["weights"], json!([0.5, 2.0]));
        assert_eq!(out["flags"], json!([true, false]));
        assert_eq!(
            out["times"],
            json!(["2026-01-01T00:00:00Z", "2023-11-14T22:13:20Z"])
        );
        assert_eq!(out["meta"], json!({"a": null, "b": [1, {"a": 2, "z": 1}]}));
        // Vectors come back as the exact float32 values.
        let vector: Vec<f32> = out["vector"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_f64().unwrap() as f32)
            .collect();
        assert_eq!(vector, vec![0.1f32, -0.25, 3.0, 1e-7]);
        assert_eq!(out["half"], json!([0.5, -1.5]));
        assert_eq!(decoded.seq, 0);
        assert_eq!(decoded.ts_micros, STAMP.ts_micros);
        assert_eq!(decoded.embed, None);
    }

    #[test]
    fn uint_above_i64_max_is_refused_not_wrapped() {
        let schema = full_schema();
        let over = i64::MAX as u64 + 1;
        let error = refuse(&schema, "a", json!({"big": over}));
        assert!(error.contains("above i64::MAX"), "{error}");
        let error = refuse(&schema, "a", json!({"big": u64::MAX}));
        assert!(error.contains("above i64::MAX"), "{error}");
        let error = refuse(&schema, "a", json!({"ucounts": [1, over]}));
        assert!(error.contains("above i64::MAX"), "{error}");
        // The largest value that fits is kept exactly.
        let decoded = round_trip(&schema, "a", json!({"big": i64::MAX}));
        assert_eq!(decoded.row["big"], json!(i64::MAX));
        // A uint is never negative; an int may be, but not above i64::MAX.
        assert!(refuse(&schema, "a", json!({"big": -1})).contains("negative"));
        assert!(refuse(&schema, "a", json!({"views": over})).contains("above i64::MAX"));
        assert!(refuse(&schema, "a", json!({"views": 1.5})).contains("not an integer"));
    }

    #[test]
    fn u64_ids_are_int64_and_refused_above_i64_max() {
        let schema = schema(json!({"id": "uint", "n": "int"}));
        let decoded = round_trip(&schema, "42", json!({"n": 1}));
        assert_eq!(decoded.row["id"], json!(42));
        let decoded = round_trip(&schema, &i64::MAX.to_string(), json!({}));
        assert_eq!(decoded.row["id"], json!(i64::MAX));
        let error = refuse(&schema, &(i64::MAX as u64 + 1).to_string(), json!({}));
        assert!(error.contains("above i64::MAX"), "{error}");
        assert!(refuse(&schema, "abc", json!({})).contains("not an unsigned integer"));
        assert!(refuse(&schema, "-1", json!({})).contains("not an unsigned integer"));
    }

    #[test]
    fn uuid_ids_are_canonical_lowercase() {
        let schema = schema(json!({"id": "uuid"}));
        let decoded = round_trip(&schema, "3F2504E0-4F89-11D3-9A0C-0305E82C3301", json!({}));
        assert_eq!(decoded.row["id"], "3f2504e0-4f89-11d3-9a0c-0305e82c3301");
        assert!(refuse(&schema, "not-a-uuid", json!({})).contains("not a UUID"));
    }

    #[test]
    fn f16_widens_to_float32_exactly() {
        let schema = full_schema();
        // Every one of these is an exact binary16 value, subnormals and the
        // largest finite half included.
        let halves = [
            [0.0, 1.0],
            [-2.0, 0.333_251_953_125],
            [65504.0, -65504.0],
            [5.960_464_477_539_063e-8, 6.103_515_625e-5],
        ];
        let mut encoder = RowEncoder::new(&schema).unwrap();
        for (index, half) in halves.iter().enumerate() {
            encoder
                .push(&index.to_string(), &attrs(json!({"half": half})), STAMP)
                .unwrap();
        }
        let batch = encoder.finish().unwrap();
        // Stored as float32.
        let column = batch
            .column_by_name("half")
            .unwrap()
            .as_list::<i32>()
            .clone();
        assert_eq!(column.values().data_type(), &DataType::Float32);
        let stored = column
            .values()
            .as_primitive::<Float32Type>()
            .values()
            .to_vec();
        let expected: Vec<f32> = halves.iter().flatten().map(|v| *v as f32).collect();
        assert_eq!(stored, expected);
        // And f32 -> f64 on the way out gives back the same number.
        for (row, half) in decode_batch(&schema, &batch).unwrap().iter().zip(halves) {
            assert_eq!(row.row["half"], json!(half));
        }
        // The declared precision is still f16 in the manifest and on rebuild.
        assert_eq!(schema.vectors["half"].wire_type, "[2]f16");
        assert_eq!(schema.to_wire()["half"]["type"], "[2]f16");
    }

    #[test]
    fn vectors_must_match_dimensions_and_fit_float32() {
        let schema = full_schema();
        assert!(refuse(&schema, "a", json!({"vector": [1.0, 2.0]})).contains("expects 4"));
        assert!(
            refuse(&schema, "a", json!({"vector": [1.0, 2.0, 3.0, 1e39]}))
                .contains("not a finite float32")
        );
        assert!(
            refuse(&schema, "a", json!({"vector": [1.0, 2.0, 3.0, "x"]}))
                .contains("not a finite float32")
        );
        assert!(refuse(&schema, "a", json!({"vector": "AAAA"})).contains("expected an array"));
    }

    #[test]
    fn null_and_absent_are_the_same_and_null_elements_are_refused() {
        let schema = full_schema();
        let explicit = round_trip(
            &schema,
            "a",
            json!({"title": null, "tags": null, "vector": null}),
        );
        let absent = round_trip(&schema, "a", json!({}));
        assert_eq!(explicit, absent);
        assert_eq!(absent.row.len(), 1);
        assert!(refuse(&schema, "a", json!({"tags": ["a", null]})).contains("null list elements"));
        assert!(refuse(&schema, "a", json!({"counts": [null]})).contains("null list elements"));
        // An empty list is a value, not a null.
        let empty = round_trip(&schema, "a", json!({"tags": []}));
        assert_eq!(empty.row["tags"], json!([]));
    }

    #[test]
    fn wrong_value_types_are_refused() {
        let schema = full_schema();
        for (row, needle) in [
            (json!({"title": 1}), "expected a string"),
            (json!({"score": "x"}), "expected a number"),
            (json!({"live": 1}), "expected a bool"),
            (json!({"at": "yesterday"}), "RFC 3339"),
            (json!({"ref": "nope"}), "not a UUID"),
            (json!({"tags": "a"}), "expected an array"),
            (json!({"unknown": 1}), "not in the namespace schema"),
        ] {
            let error = refuse(&schema, "a", row.clone());
            assert!(error.contains(needle), "{row}: {error}");
        }
        assert!(refuse(&schema, "", json!({})).contains("must not be empty"));
    }

    #[test]
    fn datetimes_accept_dates_offsets_and_milliseconds() {
        let schema = full_schema();
        let decoded = round_trip(&schema, "a", json!({"at": "2026-11-18T12:00:00+02:00"}));
        assert_eq!(decoded.row["at"], "2026-11-18T10:00:00Z");
        let decoded = round_trip(&schema, "a", json!({"at": "2026-11-18"}));
        assert_eq!(decoded.row["at"], "2026-11-18T00:00:00Z");
        let decoded = round_trip(&schema, "a", json!({"at": 1_700_000_000_123i64}));
        assert_eq!(decoded.row["at"], "2023-11-14T22:13:20.123Z");
    }

    #[test]
    fn logical_bytes_follow_the_value_definition() {
        let schema = full_schema();
        let mut encoder = RowEncoder::new(&schema).unwrap();
        encoder
            .push(
                "ab", // 2
                &attrs(json!({
                    "title": "héllo",              // 6 (UTF-8)
                    "views": 1,                    // 8
                    "score": 1.5,                  // 8
                    "live": false,                 // 1
                    "at": "2026-01-01T00:00:00Z",  // 8
                    "tags": ["x", "yz"],           // 3
                    "counts": [1, 2, 3],           // 24
                    "flags": [true],               // 1
                    "vector": [1.0, 2.0, 3.0, 4.0],// 16
                    "meta": {"a": 1},              // 7: {"a":1}
                })),
                Stamp {
                    seq: 9,
                    ts_micros: 1,
                    embed: Some("p-12345678"),
                },
            )
            .unwrap();
        // The archive's own columns do not count.
        assert_eq!(
            encoder.logical_bytes(),
            2 + 6 + 8 + 8 + 1 + 8 + 3 + 24 + 1 + 16 + 7
        );
        // Nulls count nothing; the total accumulates across batches.
        encoder.finish().unwrap();
        encoder.push("c", &attrs(json!({})), STAMP).unwrap();
        assert_eq!(encoder.logical_bytes(), 84 + 1);
    }

    #[test]
    fn stamps_are_written_per_row() {
        let schema = full_schema();
        let mut encoder = RowEncoder::new(&schema).unwrap();
        encoder
            .push(
                "a",
                &attrs(json!({})),
                Stamp {
                    seq: 7,
                    ts_micros: 42,
                    embed: Some("p-abc"),
                },
            )
            .unwrap();
        let batch = encoder.finish().unwrap();
        let row = decode_batch(&schema, &batch).unwrap().remove(0);
        assert_eq!(
            (row.seq, row.ts_micros, row.embed.as_deref()),
            (7, 42, Some("p-abc"))
        );
        // The stamps are columns, not attributes of the decoded wire row.
        assert!(!row.row.contains_key(SEQ_COLUMN));
    }

    #[test]
    fn older_files_read_added_columns_as_null() {
        let mut schema = schema(json!({"title": "string"}));
        let mut encoder = RowEncoder::new(&schema).unwrap();
        encoder
            .push("a", &attrs(json!({"title": "t"})), STAMP)
            .unwrap();
        let old = encoder.finish().unwrap();
        schema
            .observe_row(&attrs(json!({"added": 5})), None)
            .unwrap();
        let rows = decode_batch(&schema, &old).unwrap();
        assert_eq!(
            Value::Object(rows[0].row.clone()),
            json!({"id": "a", "title": "t"})
        );
    }
}
