//! The few engine operations the archive needs, through the store trait.
//!
//! Everything goes through [`TurbopufferClient`], the trait every store
//! implements, so export and restore work on any engine that serves the
//! wire: a strong scan to read, wire writes to load, wire queries to verify.
use serde_json::{json, Value};
use vectorstore_core::turbopuffer::{TurbopufferClient, TurbopufferError};

use crate::store::{ArchiveError, Result};

fn engine_error(context: &str, error: TurbopufferError) -> ArchiveError {
    let detail = match &error {
        TurbopufferError::Response(response) => format!(
            "HTTP {}: {}",
            response.status,
            String::from_utf8_lossy(&response.body)
        ),
        other => other.to_string(),
    };
    ArchiveError::Engine(format!("{context}: {detail}"))
}

/// A failed engine call: whether retrying the same request can help.
pub(crate) struct CallError {
    pub error: ArchiveError,
    pub retryable: bool,
}

async fn call(
    engine: &dyn TurbopufferClient,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> std::result::Result<(u16, Vec<u8>), CallError> {
    match engine.passthrough(method, path, None, body).await {
        Ok(response) => Ok((response.status, response.body)),
        Err(TurbopufferError::Response(response)) => Ok((response.status, response.body)),
        Err(error) => Err(CallError {
            retryable: true,
            error: engine_error(&format!("{method} {path}"), error),
        }),
    }
}

fn status_error(method: &str, path: &str, status: u16, body: &[u8]) -> CallError {
    CallError {
        // 4xx is the engine refusing the request; the same request fails again.
        retryable: status == 429 || status >= 500,
        error: ArchiveError::Engine(format!(
            "{method} {path}: HTTP {status}: {}",
            String::from_utf8_lossy(&body[..body.len().min(2048)])
        )),
    }
}

/// The engine's wire schema for `namespace`; `None` when it does not exist.
pub async fn schema(engine: &dyn TurbopufferClient, namespace: &str) -> Result<Option<Value>> {
    let path = format!("/v1/namespaces/{namespace}/schema");
    let (status, body) = call(engine, "GET", &path, None)
        .await
        .map_err(|e| e.error)?;
    match status {
        200 => serde_json::from_slice(&body)
            .map(Some)
            .map_err(|error| ArchiveError::Engine(format!("GET {path}: invalid JSON: {error}"))),
        404 => Ok(None),
        _ => Err(status_error("GET", &path, status, &body).error),
    }
}

/// One wire write (`POST /v2/namespaces/{ns}`).
pub(crate) async fn write(
    engine: &dyn TurbopufferClient,
    namespace: &str,
    body: Value,
) -> std::result::Result<Value, CallError> {
    let path = format!("/v2/namespaces/{namespace}");
    let (status, response) = call(engine, "POST", &path, Some(body)).await?;
    if status != 200 {
        return Err(status_error("POST", &path, status, &response));
    }
    Ok(serde_json::from_slice(&response).unwrap_or(Value::Null))
}

/// One wire query (`POST /v2/namespaces/{ns}/query`).
pub async fn query(engine: &dyn TurbopufferClient, namespace: &str, body: Value) -> Result<Value> {
    let path = format!("/v2/namespaces/{namespace}/query");
    let (status, response) = call(engine, "POST", &path, Some(body))
        .await
        .map_err(|e| e.error)?;
    if status != 200 {
        return Err(status_error("POST", &path, status, &response).error);
    }
    serde_json::from_slice(&response)
        .map_err(|error| ArchiveError::Engine(format!("POST {path}: invalid JSON: {error}")))
}

/// The exact number of rows in `namespace`.
pub async fn count(engine: &dyn TurbopufferClient, namespace: &str) -> Result<u64> {
    let response = query(
        engine,
        namespace,
        json!({"aggregate_by": {"count": ["Count"]}}),
    )
    .await?;
    response["aggregations"]["count"]
        .as_u64()
        .ok_or_else(|| ArchiveError::Engine(format!("count query returned {response}")))
}

/// Refresh whatever the engine needs before strong pages that carry vectors.
pub async fn prepare_scan(engine: &dyn TurbopufferClient, namespace: &str) -> Result<()> {
    engine
        .prepare_strong_scan(namespace)
        .await
        .map_err(|error| engine_error(&format!("prepare scan of {namespace}"), error))
}

/// One strong scan page in id order, with exactly the named columns.
///
/// The columns are named, never left to the engine's default: turbopuffer's
/// strong scan withholds the `vector` column unless it is asked for by name.
pub async fn scan_page(
    engine: &dyn TurbopufferClient,
    namespace: &str,
    cursor: Option<&str>,
    page_size: u32,
    columns: &[String],
) -> Result<vectorstore_core::models::DocumentPage> {
    engine
        .scan_page_strong(namespace, cursor, page_size, None, Some(columns))
        .await
        .map_err(|error| engine_error(&format!("scan of {namespace}"), error))
}

pub async fn embedding_profiles(
    engine: &dyn TurbopufferClient,
    namespace: &str,
) -> Result<Option<Value>> {
    engine
        .embedding_profiles(namespace)
        .await
        .map_err(|error| engine_error(&format!("embedding profiles of {namespace}"), error))
}
