//! Conditional writes (`upsert_condition`, `patch_condition`,
//! `delete_condition`) evaluated in the adapter.
//!
//! Luxir has no compare-and-set, so the adapter reads the targeted rows,
//! evaluates each condition with the gateway's filter evaluator and drops the
//! writes whose condition fails, before the single all-or-none `_update`.
//! Semantics follow turbopuffer's write docs:
//!
//! - an existing row that meets the condition is written; one that fails it
//!   is skipped;
//! - a missing row is upserted unconditionally, while patches and deletes of
//!   a missing row are skipped without evaluating the condition;
//! - `{"$ref_new": "attr"}` stands for the value being written; for deletes
//!   every `$ref_new` is `null`.
//!
//! The read and the write are separate Luxir requests. The gateway serializes
//! writes to one namespace, but a client writing to Luxir directly between
//! the two can still race: the evaluation is not atomic.
use super::{invalid, wire, LuxirClient, Result};
use serde_json::{Map, Value};
use std::collections::HashMap;

const KEYS: [&str; 3] = ["upsert_condition", "patch_condition", "delete_condition"];

pub(super) fn present(body: &Value) -> bool {
    KEYS.iter()
        .any(|key| body.get(*key).is_some_and(|v| !v.is_null()))
}

/// Substitute `{"$ref_new": "attr"}` with the new row's value (`null` when
/// there is no new row or it does not set the attribute).
pub(super) fn resolve_ref_new(condition: &Value, new_row: Option<&Map<String, Value>>) -> Value {
    match condition {
        Value::Object(map) if map.len() == 1 && map.contains_key("$ref_new") => {
            let field = map["$ref_new"].as_str().unwrap_or("");
            new_row
                .and_then(|row| row.get(field))
                .cloned()
                .unwrap_or(Value::Null)
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| resolve_ref_new(item, new_row))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Whether the write of `new_row` over `stored` passes `condition`.
pub(super) fn passes(
    stored: &Value,
    new_row: Option<&Map<String, Value>>,
    condition: &Value,
) -> Result<bool> {
    let resolved = resolve_ref_new(condition, new_row);
    crate::latest_relation::matches_filter(stored, &resolved)
        .map_err(|e| invalid(&format!("invalid write condition: {e}")))
}

/// Keep only the writes whose condition holds. `upserts`, `patches` and
/// `delete_ids` hold wire-form rows and ids (uuids already canonical).
pub(super) async fn apply(
    client: &LuxirClient,
    namespace: &str,
    namespace_exists: bool,
    body: &Value,
    upserts: &mut Vec<Value>,
    patches: &mut Vec<Value>,
    delete_ids: &mut Vec<Value>,
) -> Result<()> {
    let condition = |key: &str| body.get(key).filter(|v| !v.is_null()).cloned();
    let (upsert, patch, delete) = (
        condition("upsert_condition"),
        condition("patch_condition"),
        condition("delete_condition"),
    );
    let mut targets = Vec::new();
    if upsert.is_some() {
        for row in upserts.iter() {
            targets.push(wire::row_id(&row["id"])?);
        }
    }
    if patch.is_some() {
        for row in patches.iter() {
            targets.push(wire::row_id(&row["id"])?);
        }
    }
    if delete.is_some() {
        for id in delete_ids.iter() {
            targets.push(wire::row_id(id)?);
        }
    }
    targets.sort();
    targets.dedup();
    let mut stored: HashMap<String, Value> = HashMap::new();
    if namespace_exists && !targets.is_empty() {
        for mut doc in client.fetch_raw(namespace, &targets).await? {
            let Some(native) = doc["id"].as_str().map(str::to_owned) else {
                continue;
            };
            doc["id"] = wire::decode_id(doc["id"].take());
            stored.insert(native, doc);
        }
    }
    if let Some(condition) = &upsert {
        let mut kept = Vec::with_capacity(upserts.len());
        for row in upserts.drain(..) {
            let keep = match stored.get(&wire::row_id(&row["id"])?) {
                None => true,
                Some(doc) => passes(doc, row.as_object(), condition)?,
            };
            if keep {
                kept.push(row);
            }
        }
        *upserts = kept;
    }
    if let Some(condition) = &patch {
        let mut kept = Vec::with_capacity(patches.len());
        for row in patches.drain(..) {
            let keep = match stored.get(&wire::row_id(&row["id"])?) {
                None => false,
                Some(doc) => passes(doc, row.as_object(), condition)?,
            };
            if keep {
                kept.push(row);
            }
        }
        *patches = kept;
    }
    if let Some(condition) = &delete {
        let mut kept = Vec::with_capacity(delete_ids.len());
        for id in delete_ids.drain(..) {
            let keep = match stored.get(&wire::row_id(&id)?) {
                None => false,
                Some(doc) => passes(doc, None, condition)?,
            };
            if keep {
                kept.push(id);
            }
        }
        *delete_ids = kept;
    }
    Ok(())
}
