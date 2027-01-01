//! Control routes for the index archive (experimental).
//!
//! - `POST /v1/control/archive/exports`: export a namespace into a snapshot.
//! - `POST /v1/control/archive/restores`: rebuild a namespace in an empty
//!   engine from its snapshot.
//! - `GET /v1/control/archive/namespaces/{namespace}`: manifest facts and
//!   recent runs.
//! - `GET /v1/control/archive/namespaces/{namespace}/runs/{run_id}`: one run.
//!
//! Starting a run returns `202` with the run record; poll the run until its
//! `state` is `succeeded` or `failed`. Starting a run needs an admin key; Pro
//! gateways also require the `archive` license feature.
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use layer_archive::runs::RunRecord;
use serde_json::Value;

use crate::archive::{ExportRequest, RestoreRequest, Runtime};
use crate::error::AppError;
use crate::AppState;

fn runtime(state: &AppState) -> Result<&Arc<Runtime>, AppError> {
    state.archive.as_ref().ok_or_else(|| {
        AppError::NotFound("the index archive is not enabled on this gateway".to_string())
    })
}

pub async fn create_export(
    State(state): State<Arc<AppState>>,
    Json(request): Json<ExportRequest>,
) -> Result<(StatusCode, Json<RunRecord>), AppError> {
    let run = runtime(&state)?.start_export(request).await?;
    Ok((StatusCode::ACCEPTED, Json(run)))
}

pub async fn create_restore(
    State(state): State<Arc<AppState>>,
    Json(request): Json<RestoreRequest>,
) -> Result<(StatusCode, Json<RunRecord>), AppError> {
    let run = runtime(&state)?.start_restore(request).await?;
    Ok((StatusCode::ACCEPTED, Json(run)))
}

pub async fn get_namespace(
    State(state): State<Arc<AppState>>,
    Path(namespace): Path<String>,
) -> Result<Json<Value>, AppError> {
    Ok(Json(runtime(&state)?.status(&namespace).await?))
}

pub async fn get_run(
    State(state): State<Arc<AppState>>,
    Path((namespace, run_id)): Path<(String, String)>,
) -> Result<Json<RunRecord>, AppError> {
    Ok(Json(runtime(&state)?.run(&namespace, &run_id).await?))
}
