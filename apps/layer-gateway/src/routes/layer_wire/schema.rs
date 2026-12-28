use crate::{error::AppError, routes::metadata, AppState};
use axum::{
    extract::{Path, Query, State},
    Json,
};
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc};

pub(super) async fn get(
    state: State<Arc<AppState>>,
    Path(ns): Path<String>,
) -> Result<Json<Value>, AppError> {
    let query = HashMap::from([("field_stats".into(), "true".into())]);
    let Json(meta) =
        metadata::get_namespace_metadata(state, Path(ns.clone()), Query(query)).await?;
    let mut fields = meta["schema"].as_object().cloned().unwrap_or_default();
    for (name, field) in &mut fields {
        if field.is_string() {
            *field = json!({"type":field});
        }
        let stats = &meta["layer"]["field_stats"]["fields"][name];
        if !field.is_object() || stats["distinct"]["value"].is_null() {
            continue;
        }
        let mut profile = json!({"cardinality":stats["distinct"]["value"], "quality":stats["distinct"]["quality"]});
        for key in ["min", "max", "state"] {
            if let Some(value) = stats.get(key) {
                profile[key] = value.clone();
            }
        }
        field["profile"] = profile;
    }
    Ok(Json(json!({"namespace":ns,"fields":fields})))
}
