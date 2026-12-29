//! Native Layer routes share the gateway's store selection and namespace grants.
mod documents;
mod query;
mod schema;
mod sql;
pub mod views;
mod write;

use crate::{error::AppError, AppState};
use axum::{
    body::to_bytes,
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use std::sync::Arc;
use vectorstore_core::capabilities::StoreRejection;

pub const PRECONDITION_FAILED: &str = "PRECONDITION_FAILED";
pub const UNSUPPORTED_BY_STORE: &str = "UNSUPPORTED_BY_STORE";
pub const RANK_OFFSET_EXCEEDED: &str = "RANK_OFFSET_EXCEEDED";
pub const UNINDEXED_FILTER: &str = "UNINDEXED_FILTER";
pub const UNSUPPORTED_SQL: &str = "UNSUPPORTED_SQL";
pub const VIEW_FILTER_DENIED: &str = "VIEW_FILTER_DENIED";
pub const INVALID_REQUEST: &str = "INVALID_REQUEST";
pub const NOT_FOUND: &str = "NOT_FOUND";

pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/layer/v0/sql", post(sql::run))
        .route(
            "/layer/v0/namespaces/{namespace}/views/{view}/bootstrap",
            get(views::bootstrap).post(views::bootstrap),
        )
        .route(
            "/layer/v0/namespaces/{namespace}/views/{view}/query",
            post(views::query),
        )
        .route(
            "/layer/v0/namespaces/{namespace}/views/{view}/values",
            post(views::values),
        )
        .route(
            "/layer/v0/namespaces/{namespace}/docs/{id}",
            get(documents::get)
                .put(documents::mutate)
                .patch(documents::mutate)
                .delete(documents::mutate),
        )
        .route(
            "/layer/v0/namespaces/{namespace}/docs:mget",
            post(documents::mget),
        )
        .route("/layer/v0/namespaces/{namespace}/write", post(write::batch))
        .route("/layer/v0/namespaces/{namespace}/query", post(query::run))
        .route("/layer/v0/namespaces/{namespace}/schema", get(schema::get))
}

fn write_uri(ns: &str) -> Result<Uri, AppError> {
    format!("/v2/namespaces/{ns}")
        .parse()
        .map_err(|_| AppError::Validation("invalid namespace".into()))
}

// At the auth boundary so extractor failures, store passthroughs and denied
// requests all have the same envelope. Keep headers such as Retry-After.
pub(crate) async fn normalize_error(response: Response) -> Response {
    let status = response.status();
    if !status.is_client_error() && !status.is_server_error() {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let bytes = to_bytes(body, 1024 * 1024).await.unwrap_or_default();
    let raw = String::from_utf8_lossy(&bytes);
    let value: Value = serde_json::from_slice(&bytes).unwrap_or_default();
    let message = value["message"]
        .as_str()
        .or_else(|| value["error"].as_str())
        .unwrap_or_else(|| {
            if raw.is_empty() {
                status.canonical_reason().unwrap_or("Request failed")
            } else {
                &raw
            }
        });
    let rejection = StoreRejection::parse(message);
    let code = match status {
        StatusCode::UNPROCESSABLE_ENTITY if value["code"] == UNSUPPORTED_SQL => UNSUPPORTED_SQL,
        StatusCode::FORBIDDEN if value["code"] == VIEW_FILTER_DENIED => VIEW_FILTER_DENIED,
        StatusCode::UNPROCESSABLE_ENTITY if value["code"] == RANK_OFFSET_EXCEEDED => {
            RANK_OFFSET_EXCEEDED
        }
        StatusCode::NOT_FOUND => NOT_FOUND,
        StatusCode::PRECONDITION_FAILED => PRECONDITION_FAILED,
        StatusCode::UNPROCESSABLE_ENTITY | StatusCode::BAD_GATEWAY
            if rejection.is_some() || value["error"] == "UnsupportedByStore" =>
        {
            parts.status = StatusCode::UNPROCESSABLE_ENTITY;
            UNSUPPORTED_BY_STORE
        }
        StatusCode::UNAUTHORIZED => "UNAUTHORIZED",
        StatusCode::FORBIDDEN => "FORBIDDEN",
        StatusCode::TOO_MANY_REQUESTS => "RATE_LIMITED",
        _ if status.is_server_error() => "INTERNAL_ERROR",
        _ => INVALID_REQUEST,
    };
    let mut envelope = json!({"error": message, "code": code});
    if let Some(feature) = value["feature"]
        .as_str()
        .or_else(|| rejection.map(|r| r.feature))
    {
        envelope["feature"] = json!(feature);
    }
    if status == StatusCode::UNPROCESSABLE_ENTITY && code == INVALID_REQUEST {
        parts.status = StatusCode::BAD_REQUEST;
    }
    parts.headers.remove("content-length");
    parts
        .headers
        .insert("content-type", "application/json".parse().unwrap());
    Response::from_parts(parts, Json(envelope).into_response().into_body())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn canonical_store_rejection_preserves_feature() {
        let response = AppError::unsupported_by_store(
            "UnsupportedByStore: search: conditional_writes: unavailable",
            None,
            None,
        )
        .into_response();
        let result = normalize_error(response).await;
        assert_eq!(result.status(), 422);
        let bytes = to_bytes(result.into_body(), 4096).await.unwrap();
        let error: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(error["code"], UNSUPPORTED_BY_STORE);
        assert_eq!(error["feature"], "conditional_writes");
    }
}
