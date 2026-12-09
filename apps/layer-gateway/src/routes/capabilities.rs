//! Runtime store capabilities (RFC 0117, LYR-86).
//!
//! - `GET /v2/namespaces/{ns}/capabilities`: the store the namespace resolves
//!   to (its Index `storeRef`, else the default store).
//! - `GET /v2/vectorstores/{name}/capabilities`: a configured store by name.
//!
//! Both answer from this build's store declarations, without calling the
//! store. They carry the same rows as `store-capabilities.json`, including
//! `branch_from_namespace` and `copy_from_namespace` (RFC 0124).
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::Json;
use serde_json::Value;
use vectorstore_core::capabilities::{Capabilities, Support, WireFeature};

use crate::error::AppError;
use crate::AppState;

pub async fn namespace_capabilities(
    State(state): State<Arc<AppState>>,
    Path(namespace): Path<String>,
) -> Json<Value> {
    let store = state.store_for_namespace(&namespace);
    let capabilities = state.turbopuffer().capabilities_for_namespace(&namespace);
    let mut report = capabilities.report(&store);
    apply_gateway_overrides(&mut report, capabilities);
    Json(report)
}

pub async fn vectorstore_capabilities(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
) -> Result<Json<Value>, AppError> {
    let capabilities = state
        .turbopuffer()
        .store_capabilities(&name)
        .or_else(|| (name == state.default_store).then(|| state.turbopuffer().capabilities()))
        .ok_or_else(|| AppError::NotFound(format!("VectorStore `{name}` is not configured")))?;
    let mut report = capabilities.report(&name);
    apply_gateway_overrides(&mut report, capabilities);
    Ok(Json(report))
}

/// The gateway evaluates conditional writes for stores that cannot handle
/// them natively, so the client-visible capability is `approximate` even
/// when the store declares `unsupported`.
fn apply_gateway_overrides(report: &mut Value, capabilities: Capabilities) {
    if capabilities.get(WireFeature::ConditionalWrites).support == Support::Unsupported {
        if let Some(features) = report.get_mut("features").and_then(Value::as_array_mut) {
            for entry in features {
                if entry.get("id").and_then(Value::as_str) == Some("conditional_writes") {
                    entry["support"] = Value::String("approximate".to_string());
                    entry["note"] = Value::String(
                        "Gateway-evaluated read-then-filter under per-namespace write serialization; not atomic with concurrent direct store access".to_string(),
                    );
                }
            }
        }
    }
}
