//! Layer v0 authentication rules shared with the generated public gateway.
use super::{authenticate, ApiScope};
use crate::AppState;
use axum::{
    extract::State,
    http::{Method, Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use std::sync::Arc;

pub async fn require_api_key(
    State(state): State<Arc<AppState>>,
    request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let layer = request.uri().path().starts_with("/layer/v0/");
    // Reject ambiguous path segments before authorization and upstream routing.
    let response = if namespace(request.uri().path())
        .is_some_and(|ns| ns.is_empty() || matches!(ns, "." | "..") || ns.contains(['%', '\\']))
    {
        (StatusCode::BAD_REQUEST, "invalid namespace").into_response()
    } else {
        authenticate(state, request, next).await
    };
    if layer {
        crate::routes::layer_wire::normalize_error(response).await
    } else {
        response
    }
}

pub(super) fn namespace(path: &str) -> Option<&str> {
    path.strip_prefix("/layer/v0/namespaces/")
        .and_then(|rest| rest.split('/').next())
}

pub(super) fn required_scope(method: &Method, path: &str) -> Option<ApiScope> {
    if !path.starts_with("/layer/v0/") {
        return None;
    }
    let read = crate::routes::layer_wire::views::view_scope(method, path).is_some()
        || matches!(*method, Method::GET | Method::HEAD)
        || (method == Method::POST
            && (path == "/layer/v0/sql"
                || matches!(
                    path.split('/').collect::<Vec<_>>().as_slice(),
                    ["", "layer", "v0", "namespaces", _, "docs:mget" | "query"]
                )));
    Some(if read {
        ApiScope::Read
    } else {
        ApiScope::Write
    })
}
