use crate::{auth::CallerGrant, error::AppError, routes::upsert, AppState};
use axum::{
    extract::{OriginalUri, Path, State},
    http::HeaderMap,
    response::Response,
    Extension, Json,
};
use serde_json::Value;
use std::sync::Arc;

pub(super) async fn batch(
    state: State<Arc<AppState>>,
    Path(ns): Path<String>,
    grant: Option<Extension<CallerGrant>>,
    headers: HeaderMap,
    body: Json<Value>,
) -> Result<Response, AppError> {
    let object = body
        .as_object()
        .ok_or_else(|| AppError::Validation("expected a write object".into()))?;
    for key in object.keys() {
        if !matches!(
            key.as_str(),
            "upsert_rows"
                | "upsert_columns"
                | "patch_rows"
                | "patch_columns"
                | "deletes"
                | "delete_by_filter"
                | "upsert_condition"
                | "patch_condition"
                | "delete_condition"
                | "schema"
                | "distance_metric"
        ) {
            return Err(AppError::Validation(format!("unknown write field {key}")));
        }
    }
    let uri = super::write_uri(&ns)?;
    // One native write preserves atomicity and store-side condition evaluation.
    upsert::upsert_or_delete(state, Path(ns), OriginalUri(uri), grant, headers, body).await
}
