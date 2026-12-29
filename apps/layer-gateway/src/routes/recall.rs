use std::sync::Arc;

use axum::extract::{Path, State};
use axum::Json;

use crate::error::AppError;
use crate::recall::RecallSummary;
use crate::AppState;

/// GET /v2/namespaces/{namespace}/recall
///
/// Rolling live recall@k for the namespace, measured by the continuous
/// recall sampler (`LAYER_RECALL_SAMPLE_RATE`). Sits behind the same auth as
/// the other namespace routes. With sampling off the summary is returned with
/// `enabled: false` and no samples.
pub async fn get_namespace_recall(
    State(state): State<Arc<AppState>>,
    Path(namespace): Path<String>,
) -> Result<Json<RecallSummary>, AppError> {
    Ok(Json(state.recall.summary(&namespace)))
}
