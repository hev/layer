//! Bounded, exact counts over the live rows written by one compaction.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::schema::{AttributeType, IdType, NamespaceSchema, Scalar};

pub(crate) const SUMMARY: &str = "hevlayer.value-counts-v1";
pub(crate) const EXTRA: &str = "valueCountsV1";

const MAX_DISTINCT: usize = 1024;
const MAX_COLUMNS: usize = 64;
const MAX_COLUMN_BYTES: usize = 32 * 1024;
pub(crate) const MAX_SUMMARY_BYTES: usize = 128 * 1024;
const MAX_ID_BYTES: usize = 256;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
enum ScalarValue {
    String(String),
    Int(i64),
    Bool(bool),
}

impl ScalarValue {
    fn from_json(value: &Value) -> Option<Self> {
        match value {
            Value::String(value) => Some(Self::String(value.clone())),
            Value::Number(value) => value
                .as_i64()
                .or_else(|| {
                    // The row encoder accepts integral doubles in Int64 columns.
                    value
                        .as_f64()
                        .filter(|f| f.fract() == 0.0 && f.abs() < 9.0e15)
                        .map(|f| f as i64)
                })
                .map(Self::Int),
            Value::Bool(value) => Some(Self::Bool(*value)),
            _ => None,
        }
    }

    fn json(&self) -> Value {
        match self {
            Self::String(value) => Value::from(value.as_str()),
            Self::Int(value) => Value::from(*value),
            Self::Bool(value) => Value::from(*value),
        }
    }
}

#[derive(Default)]
struct Column {
    counts: BTreeMap<ScalarValue, u64>,
    string_bytes: usize,
}

impl Column {
    fn add(&mut self, value: &Value) -> bool {
        let string_bytes = value.as_str().map_or(0, str::len);
        if string_bytes > MAX_COLUMN_BYTES {
            return false;
        }
        let Some(key) = ScalarValue::from_json(value) else {
            return false;
        };
        if let Some(count) = self.counts.get_mut(&key) {
            *count += 1;
            return true;
        }
        if self.counts.len() == MAX_DISTINCT || self.string_bytes + string_bytes > MAX_COLUMN_BYTES
        {
            return false;
        }
        self.string_bytes += string_bytes;
        self.counts.insert(key, 1);
        true
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Summary {
    snapshot_rows: u64,
    // Lexical bounds on the same ID keys used by WAL overlays.
    ids: Option<(String, String)>,
    columns: BTreeMap<String, Vec<(ScalarValue, u64)>>,
}

impl Summary {
    pub(crate) fn decode(raw: &str, rows: u64) -> Option<Self> {
        if raw.len() > MAX_SUMMARY_BYTES {
            return None;
        }
        let summary: Self = serde_json::from_str(raw).ok()?;
        if summary.snapshot_rows != rows
            || summary.columns.len() > MAX_COLUMNS
            || summary.ids.as_ref().is_some_and(|(min, max)| {
                min > max || min.len() > MAX_ID_BYTES || max.len() > MAX_ID_BYTES
            })
        {
            return None;
        }
        Some(summary)
    }

    pub(crate) fn excludes_id(&self, id: &str) -> bool {
        self.snapshot_rows == 0
            || self
                .ids
                .as_ref()
                .is_some_and(|(min, max)| id < min.as_str() || id > max.as_str())
    }

    pub(crate) fn count(&self, name: &str, matches: impl Fn(&Value) -> bool) -> Option<u64> {
        let counts = self.columns.get(name)?;
        if counts.len() > MAX_DISTINCT || counts.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
            return None;
        }
        let mut non_null = 0_u64;
        let mut count = 0_u64;
        for (value, occurrences) in counts {
            non_null = non_null.checked_add(*occurrences)?;
            if matches(&value.json()) {
                count = count.checked_add(*occurrences)?;
            }
        }
        let nulls = self.snapshot_rows.checked_sub(non_null)?;
        Some(count + if matches(&Value::Null) { nulls } else { 0 })
    }
}

pub(crate) struct Builder {
    columns: BTreeMap<String, Column>,
    ids: Option<(String, String)>,
    track_ids: bool,
}

impl Builder {
    pub(crate) fn new(schema: &NamespaceSchema) -> Self {
        Self {
            columns: schema
                .attributes
                .iter()
                .filter(|(name, spec)| {
                    name.len() <= MAX_ID_BYTES
                        && spec.flags.get("filterable").and_then(Value::as_bool) != Some(false)
                        && matches!(
                            spec.ty(),
                            Ok(AttributeType::Scalar(
                                Scalar::String | Scalar::Int | Scalar::Uint | Scalar::Bool
                            ))
                        )
                })
                .take(MAX_COLUMNS)
                .map(|(name, _)| (name.clone(), Column::default()))
                .collect(),
            ids: None,
            // UUID encoders canonicalize IDs; raw WAL keys are insufficient proof.
            track_ids: matches!(schema.id_type, IdType::String | IdType::U64),
        }
    }

    pub(crate) fn add(&mut self, id: &str, row: &Map<String, Value>) {
        self.columns.retain(|name, column| {
            row.get(name)
                .filter(|value| !value.is_null())
                .is_none_or(|value| column.add(value))
        });
        if !self.track_ids {
            return;
        }
        if id.len() > MAX_ID_BYTES {
            self.track_ids = false;
            self.ids = None;
        } else if let Some((min, max)) = &mut self.ids {
            if id < min.as_str() {
                id.clone_into(min);
            }
            if id > max.as_str() {
                id.clone_into(max);
            }
        } else {
            self.ids = Some((id.to_owned(), id.to_owned()));
        }
    }

    pub(crate) fn finish(self, snapshot_rows: u64) -> crate::store::Result<String> {
        let mut summary = Summary {
            snapshot_rows,
            ids: self.ids,
            columns: BTreeMap::new(),
        };
        let mut remaining = MAX_SUMMARY_BYTES / 2;
        for (name, column) in self.columns {
            let counts: Vec<_> = column.counts.into_iter().collect();
            let bytes = serde_json::to_vec(&(&name, &counts))
                .map_err(json_error)?
                .len();
            if let Some(next) = remaining.checked_sub(bytes) {
                remaining = next;
                summary.columns.insert(name, counts);
            }
        }
        serde_json::to_string(&summary).map_err(json_error)
    }
}

fn json_error(error: serde_json::Error) -> crate::store::ArchiveError {
    crate::store::ArchiveError::Corrupt(format!("value counts: {error}"))
}
