//! Keep the existing 422 contract for reserved record-history routes and writes.
use crate::{error::AppError, AppState};
use axum::extract::{Path, State};
use std::sync::Arc;

pub(crate) fn unsupported(state: &AppState, namespace: &str) -> AppError {
    let kind = state
        .turbopuffer()
        .capabilities_for_namespace(namespace)
        .kind;
    AppError::UnsupportedByStore {
        store: Some(kind.into()),
        route: None,
        feature: Some("record_versioning".into()),
        message: "record_versioning is unsupported by this store".into(),
    }
}

pub async fn reject(
    State(state): State<Arc<AppState>>,
    Path(params): Path<Vec<String>>,
) -> AppError {
    unsupported(&state, &params[0])
}
