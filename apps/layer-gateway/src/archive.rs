//! The index archive in the gateway (experimental, off by default).
//!
//! `LAYER_ARCHIVE_ENABLED=true` composes an archive runtime: the archive's
//! object-store location, the engines it may read and load, and how runs are
//! executed. The control routes (`routes/archive.rs`) start an export or a
//! restore and report status; the work itself is `layer-archive`'s.
//!
//! A run executes one of two ways:
//!
//! - **Job**: when `LAYER_ARCHIVE_JOB_TEMPLATE` holds a Kubernetes Job
//!   manifest (the Helm chart renders one), the gateway creates a Job that
//!   runs this same binary as `archive export|restore …`. A restore is long
//!   and should not live or die with a serving pod.
//! - **Inline**: otherwise (Compose, a laptop, tests) the run is a task in
//!   this process.
//!
//! Either way the run's record in the archive (`_runs/<id>.json`) is the
//! status, so a caller polls the same route.
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use layer_archive::export::{export, repair_manifest, ExportOptions};
use layer_archive::manifest::Mode;
use layer_archive::restore::{restore, RestoreOptions};
use layer_archive::runs::{list_runs, new_run_id, read_run, Run, RunKind, RunRecord};
use layer_archive::store::check_namespace;
use layer_archive::{ArchiveError, ArchiveStore};
use serde_json::{json, Value};
use vectorstore_core::blob_store::{Backend, ObjectStoreUrl, S3Settings};
use vectorstore_core::namespace_pattern;
use vectorstore_core::s3::S3Client;
use vectorstore_core::turbopuffer::TurbopufferClient;

use crate::error::AppError;
use crate::metrics::LayerMetrics;

/// A `running` run that has not saved its record for this long has died.
const RUN_STALE_MINUTES: i64 = 15;
/// Where the gateway keeps embedding profiles for stores that hold none.
const PROFILE_PREFIX: &str = "embedding-profiles";

/// `LAYER_ARCHIVE_*` settings. Rendered by the Helm chart from `archive.*`.
#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    /// `<archive-url>`: `s3://bucket/prefix` or `az://container/prefix`.
    pub url: String,
    /// Namespace patterns the archive applies to (`*` suffix globs).
    pub namespaces: Vec<String>,
    pub mode: Mode,
    /// The engine's pinned version, recorded in the manifest on restore.
    pub engine_version: Option<String>,
    /// A Kubernetes Job manifest (YAML). When set, runs execute as Jobs.
    pub job_template: Option<String>,
    pub export_page_size: u32,
    pub restore_parallelism: usize,
    pub restore_batch_rows: usize,
    pub compact_interval_secs: u64,
    pub compact_wal_threshold: i64,
    /// Serve a cold namespace's vector ANN queries from the clustered
    /// snapshot while the engine hydrates in the background
    /// (`LAYER_ARCHIVE_COLD_ANN`, default on).
    pub cold_ann: bool,
    /// Serve cold full-text queries from snapshot posting ranges.
    pub cold_bm25: bool,
    /// Centroids a cold query visits (`LAYER_ARCHIVE_COLD_NPROBE`).
    pub cold_nprobe: usize,
    /// Hydrate the engine in the background after a cold answer
    /// (`LAYER_ARCHIVE_COLD_HYDRATE`, default on). Off, cold queries keep
    /// being served from the archive and the engine stays empty: for
    /// measuring the cold path alone.
    pub cold_hydrate: bool,
    /// Centroid sidecars held in memory (`LAYER_ARCHIVE_COLD_SIDECAR_CACHE`).
    pub cold_sidecar_cache: usize,
}

fn env_value(env: &dyn Fn(&str) -> Option<String>, name: &str) -> Option<String> {
    env(name)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn env_number<T: std::str::FromStr + PartialOrd + From<u8>>(
    env: &dyn Fn(&str) -> Option<String>,
    name: &str,
    default: T,
) -> Result<T, String> {
    match env_value(env, name) {
        None => Ok(default),
        Some(raw) => match raw.parse::<T>() {
            Ok(value) if value >= T::from(1) => Ok(value),
            _ => Err(format!("{name} must be a positive integer, got {raw:?}")),
        },
    }
}

impl Config {
    pub fn from_env() -> Result<Option<Self>, String> {
        Self::from_lookup(&|name| std::env::var(name).ok())
    }

    /// `Ok(None)` when the archive is off, which is the default.
    pub fn from_lookup(env: &dyn Fn(&str) -> Option<String>) -> Result<Option<Self>, String> {
        match env_value(env, "LAYER_ARCHIVE_ENABLED").as_deref() {
            None | Some("false") | Some("0") => return Ok(None),
            Some("true") | Some("1") => {}
            Some(other) => {
                return Err(format!(
                    "LAYER_ARCHIVE_ENABLED must be true or false, got {other:?}"
                ))
            }
        }
        // Default: `<objectStore.url>/layer/`.
        let url = match env_value(env, "LAYER_ARCHIVE_URL") {
            Some(url) => url,
            None => {
                let base = env_value(env, "OBJECT_STORE_URL")
                    .or_else(|| env_value(env, "S3_BUCKET").map(|bucket| format!("s3://{bucket}")))
                    .ok_or(
                        "LAYER_ARCHIVE_ENABLED needs LAYER_ARCHIVE_URL, or an object store (OBJECT_STORE_URL) to default to <objectStore.url>/layer/",
                    )?;
                format!("{}/layer/", base.trim_end_matches('/'))
            }
        };
        ObjectStoreUrl::parse(&url)
            .map_err(|error| format!("LAYER_ARCHIVE_URL refused: {error}"))?;
        let namespaces: Vec<String> = env_value(env, "LAYER_ARCHIVE_NAMESPACES")
            .unwrap_or_else(|| "*".to_string())
            .split(',')
            .map(|pattern| pattern.trim().to_string())
            .filter(|pattern| !pattern.is_empty())
            .collect();
        if namespaces.is_empty() {
            return Err("LAYER_ARCHIVE_NAMESPACES must name at least one pattern".into());
        }
        let mode = match env_value(env, "LAYER_ARCHIVE_MODE").as_deref() {
            None | Some("snapshot") => Mode::Snapshot,
            Some("live" | "write-ahead") => Mode::WriteAhead,
            Some(other) => {
                return Err(format!(
                    "LAYER_ARCHIVE_MODE must be snapshot or write-ahead, got {other:?}"
                ))
            }
        };
        Ok(Some(Self {
            url,
            namespaces,
            mode,
            engine_version: env_value(env, "LAYER_ARCHIVE_ENGINE_VERSION"),
            job_template: env_value(env, "LAYER_ARCHIVE_JOB_TEMPLATE"),
            export_page_size: env_number(env, "LAYER_ARCHIVE_EXPORT_PAGE_SIZE", 5_000u32)?,
            restore_parallelism: env_number(env, "LAYER_ARCHIVE_RESTORE_PARALLELISM", 4usize)?,
            restore_batch_rows: env_number(env, "LAYER_ARCHIVE_RESTORE_BATCH_ROWS", 5_000usize)?,
            compact_interval_secs: env_number(env, "LAYER_ARCHIVE_COMPACT_INTERVAL_SECS", 0u64)?,
            compact_wal_threshold: env_number(env, "LAYER_ARCHIVE_COMPACT_WAL_THRESHOLD", 64i64)?,
            cold_ann: !matches!(
                env_value(env, "LAYER_ARCHIVE_COLD_ANN").as_deref(),
                Some("false" | "0" | "off")
            ),
            cold_bm25: !matches!(
                env_value(env, "LAYER_ARCHIVE_COLD_BM25").as_deref(),
                Some("false" | "0" | "off")
            ),
            cold_nprobe: env_number(env, "LAYER_ARCHIVE_COLD_NPROBE", 32usize)?,
            cold_hydrate: !matches!(
                env_value(env, "LAYER_ARCHIVE_COLD_HYDRATE").as_deref(),
                Some("false" | "0" | "off")
            ),
            cold_sidecar_cache: env_number(env, "LAYER_ARCHIVE_COLD_SIDECAR_CACHE", 16usize)?,
        }))
    }

    pub fn applies_to(&self, namespace: &str) -> bool {
        self.namespaces
            .iter()
            .any(|pattern| namespace_pattern::matches(pattern, namespace))
    }
}

/// The storage account in an `az://` archive's table paths. Azurite's
/// account is fixed.
fn azure_account() -> Option<String> {
    let value = |name: &str| {
        std::env::var(name)
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    value("AZURE_STORAGE_ACCOUNT_NAME").or_else(|| {
        (value("AZURE_STORAGE_USE_EMULATOR").as_deref() == Some("true"))
            .then(|| "devstoreaccount1".to_string())
    })
}

/// Open `<archive-url>` with the gateway's object-store settings.
pub fn open_store(config: &Config, s3: &S3Settings) -> Result<ArchiveStore, String> {
    let location = ObjectStoreUrl::parse(&config.url).map_err(|error| error.to_string())?;
    let account = match location.backend {
        Backend::Azure => azure_account(),
        Backend::S3 | Backend::Gcs => None,
    };
    ArchiveStore::open(location, s3, account.as_deref()).map_err(|error| error.to_string())
}

/// One engine the archive can read from or load into.
#[derive(Clone)]
pub struct Engine {
    pub client: Arc<dyn TurbopufferClient>,
    /// Store kind: `luxir`, `turbopuffer`, ….
    pub kind: String,
}

/// How a started run is executed.
enum Runner {
    Inline,
}

pub struct Runtime {
    pub config: Config,
    pub store: ArchiveStore,
    engines: HashMap<String, Engine>,
    default_store: String,
    namespace_store_refs: Arc<RwLock<HashMap<String, String>>>,
    /// The gateway's own object store: embedding profiles, blobs.
    object_store: Arc<dyn S3Client>,
    /// Absolute URI of the gateway object store's root, when there is one.
    object_store_uri: Option<String>,
    metrics: Option<Arc<LayerMetrics>>,
    runner: Runner,
    cold: Cold,
    fleet_health: tokio::sync::Mutex<Option<(std::time::Instant, String)>>,
}

/// How long a cached centroid sidecar is trusted without a re-check. The
/// sidecar is immutable and keyed by snapshot, so this only bounds memory
/// held for a namespace nobody queries.
const SIDECAR_TTL: std::time::Duration = std::time::Duration::from_secs(900);
/// After a failed background hydrate, wait before starting another.
const HYDRATE_RETRY: std::time::Duration = std::time::Duration::from_secs(30);

type Bm25Sidecars = HashMap<String, (Arc<layer_archive::cold_bm25::Sidecar>, std::time::Instant)>;

/// State of snapshot-backed query paths.
#[derive(Default)]
struct Cold {
    sidecars: std::sync::Mutex<
        HashMap<String, (Arc<layer_archive::centroids::Sidecar>, std::time::Instant)>,
    >,
    bm25_sidecars: std::sync::Mutex<Bm25Sidecars>,
    /// One sidecar load at a time, so a burst of first queries fetches once.
    loading: tokio::sync::Mutex<()>,
    /// Namespaces with a background hydrate in flight.
    hydrating: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Background hydrates finished (landed or failed), per namespace. A
    /// caller snapshots this before it decides the namespace is cold, and
    /// `spawn_hydrate` refuses to start when a hydrate has finished since:
    /// the caller's view (a probe, or a skipped probe) is stale.
    finished: std::sync::Mutex<HashMap<String, u64>>,
    failed: std::sync::Mutex<HashMap<String, std::time::Instant>>,
    /// Queries answered from the archive.
    served: std::sync::atomic::AtomicU64,
    /// Background hydrates started.
    hydrates: std::sync::atomic::AtomicU64,
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExportRequest {
    pub namespace: String,
    /// The VectorStore to read; defaults to the store the namespace routes to.
    #[serde(default)]
    pub store: Option<String>,
    /// For engines whose schema does not report the metric (Luxir).
    #[serde(default)]
    pub distance_metric: Option<String>,
    /// Continue this failed export run from its checkpoint.
    #[serde(default)]
    pub resume: Option<String>,
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RestoreRequest {
    pub namespace: String,
    /// The VectorStore to load; defaults to the store the namespace routes to.
    #[serde(default)]
    pub store: Option<String>,
}

fn app_error(error: ArchiveError) -> AppError {
    match error {
        ArchiveError::Invalid(message) => AppError::Validation(message),
        ArchiveError::NotFound(message) => AppError::NotFound(message),
        ArchiveError::Conflict(message) => AppError::Conflict(message),
        ArchiveError::UnsupportedFormat { .. } => AppError::Conflict(error.to_string()),
        ArchiveError::Store(message) => {
            AppError::ServiceUnavailable(format!("archive object store: {message}"))
        }
        ArchiveError::Engine(message) => AppError::Upstream(message),
        ArchiveError::Corrupt(message) => {
            AppError::Upstream(format!("archive is corrupt: {message}"))
        }
    }
}

/// Non-blocking warm hint for cold archived namespaces. Returns:
/// - `Ok(Some(response))` when the namespace is cold in archive: spawns
///   background hydrate (deduped) and returns 200 OK immediately.
/// - `Ok(None)` when the namespace is warm or archive doesn't apply: let
///   the normal hint_cache_warm path handle it.
/// - `Err(404)` when the namespace doesn't exist in the engine or archive.
pub(crate) async fn try_warm_hint(
    state: &crate::AppState,
    namespace: &str,
) -> Result<Option<axum::response::Response>, AppError> {
    use axum::response::IntoResponse;

    let Some(archive) = &state.archive else {
        return Ok(None);
    };
    let Some((target, engine)) = archive.live_engine(namespace) else {
        return Ok(None);
    };
    let epoch = archive.hydrate_epoch(namespace);
    if archive.is_hydrating(namespace) {
        return Ok(Some(
            axum::Json(serde_json::json!({"status": "OK"})).into_response(),
        ));
    }
    match engine.client.head_namespace(namespace).await {
        Ok(_) => return Ok(None),
        Err(error) if error.is_not_found() => {}
        Err(error) => return Err(AppError::from_turbopuffer(error, "archive namespace probe")),
    }
    let manifest = layer_archive::manifest::read(&archive.store, namespace)
        .await
        .map_err(app_error)?;
    match manifest {
        Some(versioned)
            if versioned.manifest.deleted_at.is_none()
                && (versioned.manifest.table.is_some()
                    || versioned.manifest.wal.tail.is_some()) =>
        {
            archive.spawn_hydrate(
                Arc::clone(&state.reconcile_locks),
                namespace,
                target,
                engine,
                epoch,
            );
            Ok(Some(
                axum::Json(serde_json::json!({"status": "OK"})).into_response(),
            ))
        }
        _ => Err(AppError::NotFound(format!(
            "namespace '{namespace}' not found"
        ))),
    }
}

/// Serialize hydrate with writes and deletes on this gateway.
pub(crate) async fn hydrate_if_cold(
    state: &crate::AppState,
    namespace: &str,
) -> Result<(), AppError> {
    let Some(archive) = &state.archive else {
        return Ok(());
    };
    let Some((target, engine)) = archive.live_engine(namespace) else {
        return Ok(());
    };
    let lock = state
        .reconcile_locks
        .entry(namespace.to_string())
        .or_default()
        .clone();
    let guard = lock.lock_owned().await;
    let archive = Arc::clone(archive);
    let namespace = namespace.to_owned();
    tokio::spawn(async move {
        let _guard = guard;
        archive.hydrate_locked(&namespace, &target, &engine).await
    })
    .await
    .map_err(|error| AppError::Upstream(format!("archive hydrate task: {error}")))?
}

/// Namespace metadata for a cold, live-archived namespace, read from its
/// manifest. Setup and existence checks (`GET .../metadata`) must not pull
/// the whole namespace into the engine: a 10M-row hydrate is minutes of work
/// for a call that only wants the schema and a row count. `None` means the
/// namespace is not cold (the engine holds it, or the archive has no live
/// manifest for it) and the caller takes the normal path.
pub(crate) async fn cold_metadata(
    state: &crate::AppState,
    namespace: &str,
) -> Result<Option<Value>, AppError> {
    let Some(archive) = &state.archive else {
        return Ok(None);
    };
    if !archive.config.cold_ann {
        return Ok(None);
    }
    let Some((_, engine)) = archive.live_engine(namespace) else {
        return Ok(None);
    };
    if !archive.is_hydrating(namespace) {
        match engine.client.head_namespace(namespace).await {
            Ok(_) => return Ok(None),
            Err(error) if error.is_not_found() => {}
            Err(error) => return Err(AppError::from_turbopuffer(error, "archive namespace probe")),
        }
    }
    let versioned = match layer_archive::manifest::read(&archive.store, namespace).await {
        Ok(Some(versioned)) => versioned,
        Ok(None) => return Ok(None),
        Err(error) => return Err(app_error(error)),
    };
    let manifest = versioned.manifest;
    if manifest.deleted_at.is_some() {
        return Ok(None);
    }
    let (rows, bytes) = manifest
        .table
        .as_ref()
        .map(|table| (table.row_count, table.logical_bytes))
        .unwrap_or_default();
    Ok(Some(json!({
        "id": namespace,
        "schema": manifest.schema.to_wire(),
        "approx_row_count": rows,
        "approx_logical_bytes": bytes,
        "created_at": manifest.created_at,
        "index": {"status": "up-to-date"},
        "layer": {"cold": true, "source": "archive"},
    })))
}

/// Answer a supported full-text rank directly from the archived snapshot.
async fn serve_cold_bm25(
    archive: &Runtime,
    namespace: &str,
    body: &Value,
) -> Result<Option<layer_archive::cold_bm25::Answer>, ArchiveError> {
    let Some(query) = layer_archive::cold_bm25::Query::parse(body) else {
        return Ok(None);
    };
    let Some(versioned) = layer_archive::manifest::read(&archive.store, namespace).await? else {
        return Ok(None);
    };
    let manifest = versioned.manifest;
    if manifest.deleted_at.is_some() {
        return Ok(None);
    }
    let Some(sidecar) = archive.bm25_sidecar(namespace, &manifest).await? else {
        return Ok(None);
    };
    layer_archive::cold_bm25::query(&archive.store, &manifest, &sidecar, &query).await
}

async fn route_cold_bm25(
    state: &crate::AppState,
    archive: &Arc<Runtime>,
    namespace: &str,
    live: (String, Engine),
    body: &Value,
    started: std::time::Instant,
) -> Result<Option<axum::response::Response>, AppError> {
    use axum::response::IntoResponse;

    let (target, engine) = live;
    let epoch = archive.hydrate_epoch(namespace);
    if !archive.is_hydrating(namespace) {
        match engine.client.head_namespace(namespace).await {
            Ok(_) => return Ok(None),
            Err(error) if error.is_not_found() => {}
            Err(error) => return Err(AppError::from_turbopuffer(error, "archive namespace probe")),
        }
    }
    let cold_answer = if archive.config.cold_bm25 {
        serve_cold_bm25(archive, namespace, body).await
    } else {
        Ok(None)
    };
    let answer = match cold_answer {
        Ok(Some(answer)) => answer,
        Ok(None) if archive.config.cold_hydrate => return Ok(None),
        Ok(None) => {
            return Err(AppError::Validation(
                "cold archive cannot serve this BM25 query with hydration disabled".into(),
            ))
        }
        Err(error) if archive.config.cold_hydrate => {
            tracing::warn!(%namespace, %error, "cold archive BM25 failed; falling back to engine");
            return Ok(None);
        }
        Err(error) => return Err(app_error(error)),
    };
    if archive.config.cold_hydrate {
        archive.spawn_hydrate(
            Arc::clone(&state.reconcile_locks),
            namespace,
            target,
            engine,
            epoch,
        );
    }
    archive
        .cold
        .served
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut payload = json!({"rows": answer.rows});
    let returned = payload.to_string().len();
    payload["billing"] = json!({
        "billable_logical_bytes_queried": 0,
        "billable_logical_bytes_returned": returned,
    });
    payload["performance"] = json!({
        "cache_hit_ratio": 0.0,
        "cache_temperature": "cold",
        "server_total_ms": started.elapsed().as_millis() as u64,
        "exhaustive_search_count": answer.docs_scored,
        "approx_namespace_size": answer.namespace_size,
    });
    let response = (
        [
            (
                "x-layer-cold-postings-ranges",
                answer.postings_ranges.to_string(),
            ),
            ("x-layer-cold-bytes-read", answer.postings_bytes.to_string()),
        ],
        axum::Json(payload),
    )
        .into_response();
    Ok(Some(response))
}

/// Answer an exact count from the snapshot without starting a hydrate.
async fn serve_cold_count(
    state: &crate::AppState,
    archive: &Runtime,
    engine: &Engine,
    namespace: &str,
    aggregates: &serde_json::Map<String, Value>,
    filters: Option<&Value>,
    started: std::time::Instant,
) -> Result<Option<axum::response::Response>, AppError> {
    use axum::response::IntoResponse;

    let lock = state
        .reconcile_locks
        .entry(namespace.to_string())
        .or_default()
        .clone();
    let guard = lock.lock().await;
    match engine.client.head_namespace(namespace).await {
        Ok(_) => return Ok(None),
        Err(error) if error.is_not_found() => {}
        Err(error) => return Err(AppError::from_turbopuffer(error, "archive namespace probe")),
    }
    let Some(versioned) = layer_archive::manifest::read(&archive.store, namespace)
        .await
        .map_err(app_error)?
    else {
        return Ok(None);
    };
    let manifest = versioned.manifest;

    if let Some(filter_value) = filters {
        // The manifest pins the snapshot and WAL tail for this scan.
        drop(guard);
        match serve_cold_filtered_count(
            archive,
            namespace,
            &manifest,
            aggregates,
            filter_value,
            started,
        )
        .await
        {
            Ok(Some(response)) => return Ok(Some(response)),
            Ok(None) => return Ok(None),
            Err(e) => {
                tracing::debug!(%namespace, error = %e, "cold filtered count failed, falling back");
                return Ok(None);
            }
        }
    }

    let Some(table) = manifest.table else {
        return Ok(None);
    };
    // The manifest publishes the snapshot and WAL tail together. A newer
    // tail can change the count through inserts, overwrites, or deletes.
    if manifest.deleted_at.is_some()
        || manifest
            .wal
            .tail
            .is_some_and(|tail| tail.sequence > table.compacted_seq)
    {
        return Ok(None);
    }

    let aggregations: serde_json::Map<String, Value> = aggregates
        .keys()
        .map(|name| (name.clone(), json!(table.row_count)))
        .collect();
    let mut payload = json!({"aggregations": aggregations});
    let returned = payload.to_string().len();
    payload["billing"] = json!({
        "billable_logical_bytes_queried": 0,
        "billable_logical_bytes_returned": returned,
    });
    payload["performance"] = json!({
        "cache_hit_ratio": 0.0,
        "cache_temperature": "cold",
        "server_total_ms": started.elapsed().as_millis() as u64,
        "exhaustive_search_count": 0,
        "approx_namespace_size": table.row_count,
    });
    archive
        .cold
        .served
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    Ok(Some(axum::Json(payload).into_response()))
}

/// Filtered cold count: scan the archive's Parquet data files directly.
async fn serve_cold_filtered_count(
    archive: &Runtime,
    namespace: &str,
    manifest: &layer_archive::manifest::Manifest,
    aggregates: &serde_json::Map<String, Value>,
    filter_value: &Value,
    started: std::time::Instant,
) -> Result<Option<axum::response::Response>, AppError> {
    let options = layer_archive::cold_query::ColdOptions::default();
    let result = layer_archive::cold_query::cold_filtered_count(
        &archive.store,
        manifest,
        filter_value,
        &options,
    )
    .await
    .map_err(app_error)?;

    let Some(cold_count) = result else {
        return Ok(None);
    };

    let row_count = manifest.table.as_ref().map_or(0, |t| t.row_count);

    let aggregations: serde_json::Map<String, Value> = aggregates
        .keys()
        .map(|name| (name.clone(), json!(cold_count.count)))
        .collect();
    let mut payload = json!({"aggregations": aggregations});
    let returned = payload.to_string().len();
    payload["billing"] = json!({
        "billable_logical_bytes_queried": cold_count.stats.bytes_read,
        "billable_logical_bytes_returned": returned,
    });
    payload["performance"] = json!({
        "cache_hit_ratio": 0.0,
        "cache_temperature": "cold",
        "server_total_ms": started.elapsed().as_millis() as u64,
        "exhaustive_search_count": cold_count.stats.rows_scanned,
        "approx_namespace_size": row_count,
    });
    archive
        .cold
        .served
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let cs = &cold_count.stats;
    tracing::info!(
        %namespace,
        files = cs.data_files,
        rg_total = cs.row_groups_total,
        rg_pruned = cs.row_groups_pruned,
        rg_fast = cs.row_groups_fast_counted,
        rg_scanned = cs.row_groups_scanned,
        range_gets = cs.range_gets,
        bytes = cs.bytes_read,
        scanned = cs.rows_scanned,
        count = cold_count.count,
        ms = started.elapsed().as_millis() as u64,
        "cold archive filtered count",
    );
    let response = axum::response::Response::builder()
        .status(axum::http::StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .header("x-layer-cold-range-gets", cs.range_gets.to_string())
        .header("x-layer-cold-bytes-read", cs.bytes_read.to_string())
        .header("x-layer-cold-rg-pruned", cs.row_groups_pruned.to_string())
        .header(
            "x-layer-cold-rg-fast",
            cs.row_groups_fast_counted.to_string(),
        )
        .body(axum::body::Body::from(payload.to_string()))
        .map_err(|e| AppError::Upstream(format!("encode cold count response: {e}")))?;
    Ok(Some(response))
}

/// Recognize a pure count query, with optional filters. Returns the aggregates
/// map and the filters value (if present and non-null).
fn count_aggregations(body: &Value) -> Option<(&serde_json::Map<String, Value>, Option<&Value>)> {
    let fields = body.as_object()?;
    if fields.keys().any(|key| {
        !matches!(
            key.as_str(),
            "aggregate_by" | "consistency" | "disable_cache" | "top_k" | "filters"
        )
    }) || fields.get("consistency").is_some_and(|value| {
        !value.is_null()
            && !value.as_object().is_some_and(|options| {
                options.is_empty()
                    || (options.len() == 1
                        && matches!(
                            options.get("level").and_then(Value::as_str),
                            Some("eventual" | "strong")
                        ))
            })
    }) || fields
        .get("disable_cache")
        .is_some_and(|value| !value.is_null() && !value.is_boolean())
    {
        return None;
    }
    let aggregates = fields.get("aggregate_by")?.as_object()?;
    if aggregates.is_empty()
        || !aggregates.values().all(|value| {
            matches!(value.as_array().map(Vec::as_slice),
                Some([op]) if op == "Count")
                || matches!(value.as_array().map(Vec::as_slice),
                    Some([op, field]) if op == "Count" && field == "id")
        })
    {
        return None;
    }
    let filters = fields.get("filters").filter(|v| !v.is_null());
    Some((aggregates, filters))
}

/// Answer an exact count or a vector ANN query for a cold, live-archived namespace.
/// ANN reads search the centroid-clustered snapshot and can start a
/// background hydrate so later queries are served hot. `None` means the caller takes
/// the normal path (`hydrate_if_cold`, then the engine): the namespace is not
/// cold, has no sidecar, or the query is not one the cold read answers
/// exactly.
pub(crate) async fn serve_cold(
    state: &Arc<crate::AppState>,
    namespace: &str,
    body: &Value,
) -> Result<Option<axum::response::Response>, AppError> {
    let started = std::time::Instant::now();
    let Some(archive) = &state.archive else {
        return Ok(None);
    };
    let Some((target, engine)) = archive.live_engine(namespace) else {
        return Ok(None);
    };
    if body.pointer("/rank_by/1").and_then(Value::as_str) == Some("BM25")
        && (archive.config.cold_bm25 || !archive.config.cold_hydrate)
    {
        return route_cold_bm25(state, archive, namespace, (target, engine), body, started).await;
    }
    if !archive.config.cold_ann {
        return Ok(None);
    }
    if let Some((aggregates, filters)) = count_aggregations(body) {
        return serve_cold_count(
            state, archive, &engine, namespace, aggregates, filters, started,
        )
        .await;
    }
    // The remaining cold rank is single-vector ANN.
    if body.pointer("/rank_by/1").and_then(Value::as_str) != Some("ANN") {
        return Ok(None);
    }
    // Snapshot before the in-flight check: if that hydrate lands while this
    // query reads the archive, the query must not start another one.
    let epoch = archive.hydrate_epoch(namespace);
    if !archive.is_hydrating(namespace) {
        match engine.client.head_namespace(namespace).await {
            Ok(_) => return Ok(None),
            Err(error) if error.is_not_found() => {}
            Err(error) => return Err(AppError::from_turbopuffer(error, "archive namespace probe")),
        }
    }
    let answered = async {
        let Some(versioned) = layer_archive::manifest::read(&archive.store, namespace).await?
        else {
            return Ok::<_, ArchiveError>(None);
        };
        let manifest = versioned.manifest;
        if manifest.deleted_at.is_some() {
            return Ok(None);
        }
        let Some(query) = layer_archive::cold_query::ColdQuery::parse(body, &manifest.schema)
        else {
            return Ok(None);
        };
        let Some(sidecar) = archive.sidecar(namespace, &manifest).await? else {
            return Ok(None);
        };
        let options = layer_archive::cold_query::ColdOptions {
            nprobe: archive.config.cold_nprobe,
            ..Default::default()
        };
        let answer =
            layer_archive::cold_query::query(&archive.store, &manifest, &sidecar, &query, &options)
                .await?;
        Ok(answer.map(|answer| (answer, sidecar.total_rows)))
    }
    .await;
    let (answer, total_rows) = match answered {
        Ok(Some(answer)) => answer,
        Ok(None) => return Ok(None),
        Err(error) => {
            // The engine path can still answer, by hydrating first.
            tracing::warn!(%namespace, %error, "cold archive query failed; hydrating instead");
            return Ok(None);
        }
    };
    if archive.config.cold_hydrate {
        archive.spawn_hydrate(
            Arc::clone(&state.reconcile_locks),
            namespace,
            target,
            engine,
            epoch,
        );
    }
    archive
        .cold
        .served
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let stats = &answer.stats;
    tracing::info!(%namespace, clusters = stats.clusters, range_gets = stats.range_gets,
        bytes = stats.bytes_read, scanned = stats.rows_scanned, rg_pruned = stats.row_groups_pruned,
        tail = stats.tail_segments, ms = started.elapsed().as_millis() as u64, "cold archive ANN query");
    let payload = json!({
        "rows": answer.rows,
        "performance": {
            "cache_hit_ratio": 0.0,
            "cache_temperature": "cold",
            "server_total_ms": started.elapsed().as_millis() as u64,
            "exhaustive_search_count": stats.rows_scanned,
            "approx_namespace_size": total_rows,
        },
    });
    let response = axum::response::Response::builder()
        .status(axum::http::StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .header("x-layer-cold-range-gets", stats.range_gets.to_string())
        .header("x-layer-cold-bytes-read", stats.bytes_read.to_string())
        .header("x-layer-cold-clusters", stats.clusters.to_string())
        .header(
            "x-layer-cold-rg-pruned",
            stats.row_groups_pruned.to_string(),
        )
        .body(axum::body::Body::from(payload.to_string()))
        .map_err(|error| AppError::Upstream(format!("encode cold query response: {error}")))?;
    Ok(Some(response))
}

impl Runtime {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: Config,
        store: ArchiveStore,
        engines: HashMap<String, Engine>,
        default_store: String,
        namespace_store_refs: Arc<RwLock<HashMap<String, String>>>,
        object_store: Arc<dyn S3Client>,
        object_store_uri: Option<String>,
        metrics: Option<Arc<LayerMetrics>>,
    ) -> Self {
        Self {
            config,
            store,
            engines,
            default_store,
            namespace_store_refs,
            object_store,
            object_store_uri,
            metrics,
            runner: Runner::Inline,
            cold: Cold::default(),
            fleet_health: tokio::sync::Mutex::new(None),
        }
    }

    /// Queries served from the clustered archive rather than an engine.
    pub fn cold_served(&self) -> u64 {
        self.cold.served.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Background hydrates this gateway has started.
    pub fn cold_hydrates_started(&self) -> u64 {
        self.cold
            .hydrates
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Background hydrates this gateway has finished, landed or failed.
    pub fn cold_hydrates_finished(&self) -> u64 {
        self.cold
            .finished
            .lock()
            .map(|finished| finished.values().sum())
            .unwrap_or(0)
    }

    /// How many background hydrates of `namespace` have finished. Read it
    /// before deciding the namespace is cold and pass it to `spawn_hydrate`.
    fn hydrate_epoch(&self, namespace: &str) -> u64 {
        self.cold
            .finished
            .lock()
            .map(|finished| finished.get(namespace).copied().unwrap_or(0))
            .unwrap_or(0)
    }

    fn is_hydrating(&self, namespace: &str) -> bool {
        self.cold
            .hydrating
            .lock()
            .map(|set| set.contains(namespace))
            .unwrap_or(false)
    }

    /// The cached sidecar for a manifest, loading it once if needed.
    async fn sidecar(
        &self,
        namespace: &str,
        manifest: &layer_archive::manifest::Manifest,
    ) -> Result<Option<Arc<layer_archive::centroids::Sidecar>>, ArchiveError> {
        let Some(key) = layer_archive::cold_query::sidecar_key(manifest) else {
            return Ok(None);
        };
        let cache_key = format!("{namespace}\0{key}");
        let cached = |cold: &Cold| {
            cold.sidecars.lock().ok().and_then(|cache| {
                cache
                    .get(&cache_key)
                    .filter(|(_, at)| at.elapsed() < SIDECAR_TTL)
                    .map(|(sidecar, _)| Arc::clone(sidecar))
            })
        };
        if let Some(sidecar) = cached(&self.cold) {
            return Ok(Some(sidecar));
        }
        let _loading = self.cold.loading.lock().await;
        if let Some(sidecar) = cached(&self.cold) {
            return Ok(Some(sidecar));
        }
        let Some(sidecar) = layer_archive::cold_query::load_sidecar(&self.store, manifest).await?
        else {
            return Ok(None);
        };
        if let Ok(mut cache) = self.cold.sidecars.lock() {
            // A new snapshot supersedes the namespace's older sidecars.
            cache.retain(|existing, _| !existing.starts_with(&format!("{namespace}\0")));
            while cache.len() >= self.config.cold_sidecar_cache {
                let Some(oldest) = cache
                    .iter()
                    .min_by_key(|(_, (_, at))| *at)
                    .map(|(key, _)| key.clone())
                else {
                    break;
                };
                cache.remove(&oldest);
            }
            cache.insert(cache_key, (Arc::clone(&sidecar), std::time::Instant::now()));
        }
        Ok(Some(sidecar))
    }

    /// The cached BM25 sidecar for a manifest, loading it once if needed.
    async fn bm25_sidecar(
        &self,
        namespace: &str,
        manifest: &layer_archive::manifest::Manifest,
    ) -> Result<Option<Arc<layer_archive::cold_bm25::Sidecar>>, ArchiveError> {
        let Some(key) = layer_archive::cold_bm25::sidecar_key(manifest) else {
            return Ok(None);
        };
        let cache_key = format!("{namespace}\0{key}");
        let cached = |cold: &Cold| {
            cold.bm25_sidecars.lock().ok().and_then(|cache| {
                cache
                    .get(&cache_key)
                    .filter(|(_, at)| at.elapsed() < SIDECAR_TTL)
                    .map(|(sidecar, _)| Arc::clone(sidecar))
            })
        };
        if let Some(sidecar) = cached(&self.cold) {
            return Ok(Some(sidecar));
        }
        let _loading = self.cold.loading.lock().await;
        if let Some(sidecar) = cached(&self.cold) {
            return Ok(Some(sidecar));
        }
        let Some(sidecar) = layer_archive::cold_bm25::load(&self.store, manifest).await? else {
            return Ok(None);
        };
        let sidecar = Arc::new(sidecar);
        if let Ok(mut cache) = self.cold.bm25_sidecars.lock() {
            cache.retain(|existing, _| !existing.starts_with(&format!("{namespace}\0")));
            while cache.len() >= self.config.cold_sidecar_cache {
                let Some(oldest) = cache
                    .iter()
                    .min_by_key(|(_, (_, at))| *at)
                    .map(|(key, _)| key.clone())
                else {
                    break;
                };
                cache.remove(&oldest);
            }
            cache.insert(cache_key, (Arc::clone(&sidecar), std::time::Instant::now()));
        }
        Ok(Some(sidecar))
    }

    /// Start the namespace's background hydrate unless one is in flight (or
    /// just failed), or one has finished since the caller read `epoch` (from
    /// `hydrate_epoch`): a query that skipped the engine probe because a
    /// hydrate was in flight, or probed before another hydrate landed, would
    /// otherwise start a second one for a namespace that is already hot. It
    /// takes the namespace's reconcile lock, so writes and deletes serialize
    /// with it exactly as with a foreground hydrate.
    fn spawn_hydrate(
        self: &Arc<Self>,
        locks: Arc<dashmap::DashMap<String, Arc<tokio::sync::Mutex<()>>>>,
        namespace: &str,
        target: String,
        engine: Engine,
        epoch: u64,
    ) {
        if let Ok(failed) = self.cold.failed.lock() {
            if failed
                .get(namespace)
                .is_some_and(|at| at.elapsed() < HYDRATE_RETRY)
            {
                return;
            }
        }
        let Ok(mut hydrating) = self.cold.hydrating.lock() else {
            return;
        };
        if hydrating.contains(namespace) || self.hydrate_epoch(namespace) != epoch {
            return;
        }
        hydrating.insert(namespace.to_string());
        drop(hydrating);
        self.cold
            .hydrates
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let archive = Arc::clone(self);
        let namespace = namespace.to_string();
        tokio::spawn(async move {
            let lock = locks.entry(namespace.clone()).or_default().clone();
            let result = {
                let _guard = lock.lock_owned().await;
                archive.hydrate_locked(&namespace, &target, &engine).await
            };
            match result {
                Ok(()) => {
                    if let Ok(mut failed) = archive.cold.failed.lock() {
                        failed.remove(&namespace);
                    }
                }
                Err(error) => {
                    tracing::warn!(%namespace, %error, "background archive hydrate failed");
                    if let Ok(mut failed) = archive.cold.failed.lock() {
                        failed.insert(namespace.clone(), std::time::Instant::now());
                    }
                }
            }
            // Count the finish under the `hydrating` lock, so `spawn_hydrate`
            // sees either the hydrate in flight or the new epoch, never neither.
            if let Ok(mut hydrating) = archive.cold.hydrating.lock() {
                hydrating.remove(&namespace);
                if let Ok(mut finished) = archive.cold.finished.lock() {
                    *finished.entry(namespace.clone()).or_default() += 1;
                }
            }
        });
    }


    /// Cache durable archive health for one minute. This observes Job-written
    /// records too; the scrape caller bounds refresh time and omits stale data.
    pub async fn fleet_health(&self) -> String {
        let mut cached = self.fleet_health.lock().await;
        if let Some((at, output)) = cached.as_ref() {
            if at.elapsed() < std::time::Duration::from_secs(60) {
                return output.clone();
            }
        }
        let output = match tokio::time::timeout(
            std::time::Duration::from_secs(2),
            layer_archive::fleet::collect(&self.store, |namespace| {
                self.config.applies_to(namespace)
            }),
        )
        .await
        {
            Ok(Ok(output)) => output,
            _ => layer_archive::fleet::UNAVAILABLE.to_string(),
        };
        *cached = Some((std::time::Instant::now(), output.clone()));
        output
    }

    pub fn runner_name(&self) -> &'static str {
        match self.runner {
            Runner::Inline => "inline",
        }
    }

    fn check_namespace(&self, namespace: &str) -> Result<(), AppError> {
        check_namespace(namespace).map_err(app_error)?;
        if !self.config.applies_to(namespace) {
            return Err(AppError::Forbidden(format!(
                "namespace {namespace:?} is outside archive.namespaces"
            )));
        }
        Ok(())
    }

    /// The store a run targets: the requested one, else where the namespace
    /// routes.
    fn resolve_store(
        &self,
        namespace: &str,
        requested: Option<&str>,
    ) -> Result<(String, Engine), AppError> {
        let name = match requested.map(str::trim).filter(|name| !name.is_empty()) {
            Some(name) => name.to_string(),
            None => self
                .namespace_store_refs
                .read()
                .ok()
                .and_then(|refs| namespace_pattern::resolve(&refs, namespace).cloned())
                .unwrap_or_else(|| self.default_store.clone()),
        };
        match self.engines.get(&name) {
            Some(engine) => Ok((name, engine.clone())),
            None => Err(AppError::NotFound(format!(
                "VectorStore {name:?} is not configured on this gateway"
            ))),
        }
    }

    pub(crate) fn live_engine(&self, namespace: &str) -> Option<(String, Engine)> {
        if self.config.mode != Mode::WriteAhead || !self.config.applies_to(namespace) {
            return None;
        }
        self.resolve_store(namespace, None)
            .ok()
            .filter(|(_, engine)| engine.kind == "luxir")
    }

    pub(crate) async fn append(&self, namespace: &str, body: &Value) -> Result<(), AppError> {
        layer_archive::wal::append(&self.store, namespace, body)
            .await
            .map(|_| ())
            .map_err(app_error)
    }

    pub(crate) async fn tombstone(&self, namespace: &str) -> Result<(), AppError> {
        layer_archive::wal::tombstone(&self.store, namespace)
            .await
            .map_err(app_error)
    }

    pub(crate) async fn hydrate_locked(
        &self,
        namespace: &str,
        target: &str,
        engine: &Engine,
    ) -> Result<(), AppError> {
        match engine.client.head_namespace(namespace).await {
            Ok(_) => return Ok(()),
            Err(error) if error.is_not_found() => {}
            Err(error) => return Err(AppError::from_turbopuffer(error, "archive namespace probe")),
        }
        let Some(manifest) = layer_archive::manifest::read(&self.store, namespace)
            .await
            .map_err(app_error)?
        else {
            return Ok(());
        };
        if manifest.manifest.deleted_at.is_some()
            || (manifest.manifest.table.is_none() && manifest.manifest.wal.tail.is_none())
        {
            return Ok(());
        }
        let start = std::time::Instant::now();
        let mut run = Run::new(
            &self.store,
            &new_run_id(RunKind::Restore),
            RunKind::Restore,
            namespace,
            target,
        );
        let mut options = RestoreOptions::new(namespace, target, &engine.kind);
        options.parallelism = self.config.restore_parallelism;
        options.max_rows_per_write = self.config.restore_batch_rows;
        options.sample_size = 0;
        let report = match restore(&self.store, engine.client.clone(), &options, &mut run).await {
            Ok(report) => report,
            Err(error) => {
                if let Err(cleanup) = engine.client.delete_namespace(namespace).await {
                    tracing::error!(%namespace, %cleanup, "failed to remove partial archive hydrate");
                }
                run.fail(&error).await;
                return Err(app_error(error));
            }
        };
        run.succeed(serde_json::to_value(&report).expect("restore report serializes"))
            .await
            .map_err(app_error)?;
        tracing::info!(%namespace, %target, rows = report.rows, bytes = report.file_bytes + report.wal_bytes,
            duration_ms = start.elapsed().as_millis() as u64, "cold archive hydrate completed");
        Ok(())
    }

    pub(crate) fn start_compaction(self: &Arc<Self>) {
        if self.config.mode != Mode::WriteAhead || self.config.compact_interval_secs == 0 {
            return;
        }
        let runtime = Arc::downgrade(self);
        let interval = std::time::Duration::from_secs(self.config.compact_interval_secs);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let Some(runtime) = runtime.upgrade() else {
                    break;
                };
                if let Err(error) = runtime.compact_due().await {
                    tracing::warn!(%error, "archive compaction scan failed");
                }
            }
        });
    }

    async fn compact_due(&self) -> Result<(), ArchiveError> {
        use layer_archive::manifest::{read, MANIFEST_FILE};
        for key in self.store.list("").await? {
            let Some((namespace, file)) = key.split_once('/') else {
                continue;
            };
            if file != MANIFEST_FILE || self.live_engine(namespace).is_none() {
                continue;
            }
            let Some(current) = read(&self.store, namespace).await? else {
                continue;
            };
            let manifest = current.manifest;
            let compacted = manifest
                .table
                .as_ref()
                .map_or(0, |table| table.compacted_seq);
            if manifest.deleted_at.is_none()
                && manifest.wal.tail.is_some_and(|tail| {
                    tail.sequence - compacted >= self.config.compact_wal_threshold
                })
            {
                if let Err(error) = layer_archive::compact::compact(&self.store, namespace).await {
                    tracing::warn!(%namespace, %error, "background archive compaction failed");
                }
            }
        }
        Ok(())
    }

    /// Refuse a second run while one is live for the namespace.
    async fn check_idle(&self, namespace: &str) -> Result<(), AppError> {
        let runs = list_runs(&self.store, namespace, 5)
            .await
            .map_err(app_error)?;
        match runs
            .iter()
            .find(|run| run.is_live(chrono::Duration::minutes(RUN_STALE_MINUTES)))
        {
            Some(live) => Err(AppError::Conflict(format!(
                "archive run {} ({:?}) is in progress for namespace {namespace:?}",
                live.id, live.kind
            ))),
            None => Ok(()),
        }
    }

    pub async fn start_export(
        self: &Arc<Self>,
        request: ExportRequest,
    ) -> Result<RunRecord, AppError> {
        let namespace = request.namespace.trim().to_string();
        self.check_namespace(&namespace)?;
        let (store, _) = self.resolve_store(&namespace, request.store.as_deref())?;
        self.check_idle(&namespace).await?;
        let mut run = match request.resume.as_deref() {
            Some(id) => {
                let record = read_run(&self.store, &namespace, id)
                    .await
                    .map_err(app_error)?
                    .ok_or_else(|| AppError::NotFound(format!("archive run {id:?} not found")))?;
                if record.kind != RunKind::Export || record.checkpoint.is_none() {
                    return Err(AppError::Validation(format!(
                        "archive run {id:?} is not an export with a checkpoint to resume"
                    )));
                }
                Run::resume(&self.store, record)
            }
            None => Run::new(
                &self.store,
                &new_run_id(RunKind::Export),
                RunKind::Export,
                &namespace,
                &store,
            ),
        };
        run.save().await.map_err(app_error)?;
        let mut args = vec![
            "export".to_string(),
            "--namespace".to_string(),
            namespace,
            "--store".to_string(),
            store,
            "--run-id".to_string(),
            run.record.id.clone(),
        ];
        if let Some(metric) = request.distance_metric.as_deref() {
            args.extend(["--distance-metric".to_string(), metric.to_string()]);
        }
        self.launch(run, args, request.distance_metric).await
    }

    pub async fn start_restore(
        self: &Arc<Self>,
        request: RestoreRequest,
    ) -> Result<RunRecord, AppError> {
        let namespace = request.namespace.trim().to_string();
        self.check_namespace(&namespace)?;
        let (store, _) = self.resolve_store(&namespace, request.store.as_deref())?;
        // Fail the request, not a background run, when there is nothing to
        // restore.
        let manifest = repair_manifest(&self.store, &namespace)
            .await
            .map_err(app_error)?
            .ok_or_else(|| {
                AppError::NotFound(format!("namespace {namespace:?} has no archive manifest"))
            })?;
        if manifest.deleted_at.is_some()
            || (manifest.table.is_none() && manifest.wal.tail.is_none())
        {
            return Err(AppError::Conflict(format!(
                "namespace {namespace:?} has no live snapshot or committed WAL"
            )));
        }
        self.check_idle(&namespace).await?;
        let mut run = Run::new(
            &self.store,
            &new_run_id(RunKind::Restore),
            RunKind::Restore,
            &namespace,
            &store,
        );
        run.save().await.map_err(app_error)?;
        let args = vec![
            "restore".to_string(),
            "--namespace".to_string(),
            namespace,
            "--store".to_string(),
            store,
            "--run-id".to_string(),
            run.record.id.clone(),
        ];
        self.launch(run, args, None).await
    }

    // Only the Job runner passes `args` on or fails the run here.
    #[cfg_attr(not(feature = "pro"), allow(unused_mut, unused_variables))]
    async fn launch(
        self: &Arc<Self>,
        mut run: Run,
        args: Vec<String>,
        distance_metric: Option<String>,
    ) -> Result<RunRecord, AppError> {
        let record = run.record.clone();
        match &self.runner {
            Runner::Inline => {
                let runtime = Arc::clone(self);
                tokio::spawn(async move {
                    let _ = runtime.execute(run, distance_metric).await;
                });
            }
        }
        Ok(record)
    }

    /// Run an export or restore to completion and settle its record.
    pub async fn execute(
        &self,
        mut run: Run,
        distance_metric: Option<String>,
    ) -> Result<Value, ArchiveError> {
        let namespace = run.record.namespace.clone();
        let store = run.record.store.clone();
        let Some(engine) = self.engines.get(&store).cloned() else {
            let error = ArchiveError::NotFound(format!("VectorStore {store:?} is not configured"));
            run.fail(&error).await;
            return Err(error);
        };
        tracing::info!(run = %run.record.id, kind = ?run.record.kind, %namespace, %store, "archive run started");
        let result = match run.record.kind {
            RunKind::Export => {
                self.run_export(&mut run, &engine, &namespace, distance_metric)
                    .await
            }
            RunKind::Restore => {
                self.run_restore(&mut run, &engine, &namespace, &store)
                    .await
            }
        };
        match &result {
            Ok(report) => {
                if let Err(error) = run.succeed(report.clone()).await {
                    tracing::warn!(%error, run = %run.record.id, "archive: run record was not saved");
                }
                tracing::info!(run = %run.record.id, "archive run succeeded");
            }
            Err(error) => {
                tracing::error!(run = %run.record.id, %error, "archive run failed");
                run.fail(error).await;
            }
        }
        result
    }

    async fn run_export(
        &self,
        run: &mut Run,
        engine: &Engine,
        namespace: &str,
        distance_metric: Option<String>,
    ) -> Result<Value, ArchiveError> {
        let mut options = ExportOptions::new(namespace);
        options.distance_metric = distance_metric;
        options.page_size = self.config.export_page_size;
        options.blobs_prefix = self
            .object_store_uri
            .as_ref()
            .map(|uri| format!("{uri}blobs/{namespace}/"));
        // Stores that hold no profiles leave them in the gateway's object store.
        options.profiles = match self
            .object_store
            .get(&format!("{PROFILE_PREFIX}/{namespace}.json"))
            .await
        {
            Ok(Some(bytes)) => serde_json::from_slice(&bytes).ok(),
            Ok(None) => None,
            Err(error) if error.is_not_configured() => None,
            Err(error) => return Err(ArchiveError::Store(error.0)),
        };
        let report = export(&self.store, engine.client.as_ref(), &options, run).await?;
        Ok(serde_json::to_value(&report).expect("report serializes"))
    }

    async fn run_restore(
        &self,
        run: &mut Run,
        engine: &Engine,
        namespace: &str,
        store: &str,
    ) -> Result<Value, ArchiveError> {
        let mut options = RestoreOptions::new(namespace, store, &engine.kind);
        options.engine_version = self
            .config
            .engine_version
            .clone()
            .unwrap_or_else(|| "unknown".to_string());
        options.parallelism = self.config.restore_parallelism;
        options.max_rows_per_write = self.config.restore_batch_rows;
        if let Some(metrics) = &self.metrics {
            let metrics = Arc::clone(metrics);
            let namespace = namespace.to_string();
            options.embed_requests = Some(Arc::new(move || metrics.embed_requests(&namespace)));
        }
        let report = restore(&self.store, engine.client.clone(), &options, run).await?;
        // A store that keeps no profiles: put the gateway's copy back if it
        // is missing. Never overwrite one that is there.
        if let Some(profiles) = &report.embedding_profiles {
            if !engine.client.requires_native_wire(namespace) {
                let key = format!("{PROFILE_PREFIX}/{namespace}.json");
                let body = serde_json::to_vec(profiles).expect("profiles serialize");
                match self.object_store.put_if_not_exists(&key, body).await {
                    Ok(_) => {}
                    Err(error) if error.is_not_configured() => {}
                    Err(error) => return Err(ArchiveError::Store(error.0)),
                }
            }
        }
        Ok(serde_json::to_value(&report).expect("report serializes"))
    }

    /// The namespace's archive status: the manifest's facts and recent runs.
    pub async fn status(&self, namespace: &str) -> Result<Value, AppError> {
        self.check_namespace(namespace)?;
        let manifest = repair_manifest(&self.store, namespace)
            .await
            .map_err(app_error)?;
        let runs = list_runs(&self.store, namespace, 10)
            .await
            .map_err(app_error)?;
        if manifest.is_none() && runs.is_empty() {
            return Err(AppError::NotFound(format!(
                "namespace {namespace:?} is not archived"
            )));
        }
        let mut status = json!({
            "namespace": namespace,
            "archived": manifest.as_ref().is_some_and(|manifest| manifest.deleted_at.is_none() && (manifest.table.is_some() || manifest.wal.tail.is_some())),
            "manifestUrl": self.store.uri_of(&layer_archive::manifest::manifest_key(namespace)),
            "runs": runs,
        });
        if let Some(manifest) = manifest {
            let mut summary = json!({
                "formatVersion": manifest.format_version,
                "incarnation": manifest.incarnation,
                "createdAt": manifest.created_at,
                "mode": manifest.mode,
                "schemaVersion": manifest.schema_version,
                "attributes": manifest.schema.attributes.len(),
                "vectors": manifest.schema.vectors,
                "engines": manifest.engines,
                "deletedAt": manifest.deleted_at,
            });
            if let Some(table) = &manifest.table {
                summary["table"] = serde_json::to_value(table).expect("table serializes");
            }
            status["manifest"] = summary;
        }
        Ok(status)
    }

    pub async fn run(&self, namespace: &str, id: &str) -> Result<RunRecord, AppError> {
        self.check_namespace(namespace)?;
        read_run(&self.store, namespace, id)
            .await
            .map_err(app_error)?
            .ok_or_else(|| AppError::NotFound(format!("archive run {id:?} not found")))
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |name| map.get(name).cloned()
    }

    #[tokio::test]
    async fn fleet_health_caches_observations_until_refresh() {
        use vectorstore_core::s3::MockS3Client;
        let objects = Arc::new(MockS3Client::new());
        let config = Config::from_lookup(&lookup(&[
            ("LAYER_ARCHIVE_ENABLED", "true"),
            ("LAYER_ARCHIVE_URL", "s3://fixture/archive"),
        ]))
        .unwrap()
        .unwrap();
        let store = ArchiveStore::new(objects.clone(), &config.url);
        let runtime = Runtime::new(
            config,
            store.clone(),
            HashMap::new(),
            "unused".into(),
            Arc::default(),
            objects,
            None,
            None,
        );
        let first = runtime.fleet_health().await;
        let mut failed = Run::new(
            &store,
            &new_run_id(RunKind::Export),
            RunKind::Export,
            "fixture",
            "unused",
        );
        failed.fail(&ArchiveError::Engine("fixture".into())).await;
        assert_eq!(first, runtime.fleet_health().await);
        *runtime.fleet_health.lock().await = None;
        assert!(runtime
            .fleet_health()
            .await
            .contains("layer_archive_recent_failed_runs 1\n"));
    }

    #[tokio::test]
    async fn archive_cold_bm25_concurrent_queries_share_snapshot_sidecar() {
        use std::ops::Range;
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        use std::time::Duration;
        use vectorstore_core::s3::{MockS3Client, S3Error, WitnessObject, WitnessObjectStore};

        const QUERIES: usize = 8;

        struct CountedStore {
            mock: MockS3Client,
            header: AtomicUsize,
            terms: AtomicUsize,
            ids: AtomicUsize,
            postings: AtomicUsize,
            concurrent_postings: tokio::sync::Barrier,
        }

        #[async_trait::async_trait]
        impl S3Client for CountedStore {
            async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), S3Error> {
                self.mock.put(key, body).await
            }

            async fn put_if_not_exists(&self, key: &str, body: Vec<u8>) -> Result<bool, S3Error> {
                self.mock.put_if_not_exists(key, body).await
            }

            async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, S3Error> {
                assert!(!key.contains("/bm25/"), "unexpected full BM25 object GET");
                self.mock.get(key).await
            }

            async fn get_range(
                &self,
                key: &str,
                range: Range<u64>,
            ) -> Result<Option<Vec<u8>>, S3Error> {
                if key.contains("/bm25/") {
                    if key.ends_with("/terms") {
                        self.terms.fetch_add(1, Relaxed);
                    } else if key.ends_with("/ids.u64") {
                        self.ids.fetch_add(1, Relaxed);
                    } else if key.contains("/postings/") {
                        self.postings.fetch_add(1, Relaxed);
                        // All callers must reach posting I/O concurrently. A
                        // sidecar lock held through scoring would deadlock here.
                        self.concurrent_postings.wait().await;
                    } else {
                        self.header.fetch_add(1, Relaxed);
                        // Give other callers a chance to join the first load.
                        tokio::task::yield_now().await;
                    }
                }
                self.mock.get_range(key, range).await
            }

            async fn list_keys(&self, prefix: &str) -> Result<Vec<String>, S3Error> {
                self.mock.list_keys(prefix).await
            }

            async fn delete_key(&self, key: &str) -> Result<(), S3Error> {
                self.mock.delete_key(key).await
            }
        }

        #[async_trait::async_trait]
        impl WitnessObjectStore for CountedStore {
            async fn witness_get(&self, key: &str) -> Result<Option<WitnessObject>, S3Error> {
                self.mock.witness_get(key).await
            }

            async fn witness_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                bytes: Vec<u8>,
            ) -> Result<bool, S3Error> {
                self.mock.witness_cas(key, expected, bytes).await
            }
        }

        let objects = Arc::new(CountedStore {
            mock: MockS3Client::default(),
            header: AtomicUsize::new(0),
            terms: AtomicUsize::new(0),
            ids: AtomicUsize::new(0),
            postings: AtomicUsize::new(0),
            concurrent_postings: tokio::sync::Barrier::new(QUERIES),
        });
        let config = Config::from_lookup(&lookup(&[
            ("LAYER_ARCHIVE_ENABLED", "true"),
            ("LAYER_ARCHIVE_URL", "s3://local/single-flight"),
            ("LAYER_ARCHIVE_COLD_HYDRATE", "false"),
        ]))
        .unwrap()
        .unwrap();
        let store = ArchiveStore::new(objects.clone(), &config.url);
        let namespace = "cold-bm25-single-flight";
        layer_archive::wal::append(
            &store,
            namespace,
            &json!({
                "schema": {"id": "u64", "text": {"type": "string", "full_text_search": true}},
                "upsert_rows": [{"id": 1, "text": "beaver"}, {"id": 2, "text": "otter"}],
            }),
        )
        .await
        .unwrap();
        layer_archive::compact::compact(&store, namespace)
            .await
            .unwrap();

        let runtime = Runtime::new(
            config,
            store,
            HashMap::new(),
            "unused".to_string(),
            Arc::default(),
            objects.clone(),
            None,
            None,
        );
        let body =
            json!({"rank_by": ["text", "BM25", "beaver"], "top_k": 1, "disable_cache": true});
        let queries = (0..QUERIES).map(|_| serve_cold_bm25(&runtime, namespace, &body));
        let answers =
            tokio::time::timeout(Duration::from_secs(10), futures::future::join_all(queries))
                .await
                .expect("concurrent cold queries stalled");
        for answer in answers {
            let answer = answer.unwrap().unwrap();
            assert_eq!(answer.rows.len(), 1);
            assert_eq!(answer.rows[0]["id"], 1);
            assert_eq!(answer.postings_ranges, 1);
        }
        // One load for all callers: the directory, and the resident offsets of
        // the forward index that opens with it (this snapshot has no common
        // term, so no table of those).
        assert_eq!(objects.header.load(Relaxed), 2);
        assert_eq!(objects.terms.load(Relaxed), 1);
        assert_eq!(objects.ids.load(Relaxed), 1);
        assert_eq!(objects.postings.load(Relaxed), QUERIES);
    }

    #[test]
    fn the_archive_is_off_unless_enabled() {
        assert_eq!(Config::from_lookup(&lookup(&[])).unwrap(), None);
        assert_eq!(
            Config::from_lookup(&lookup(&[
                ("LAYER_ARCHIVE_ENABLED", "false"),
                ("LAYER_ARCHIVE_URL", "s3://b/layer"),
            ]))
            .unwrap(),
            None
        );
        assert!(Config::from_lookup(&lookup(&[("LAYER_ARCHIVE_ENABLED", "yes")])).is_err());
    }

    #[test]
    fn the_url_defaults_under_the_object_store() {
        let config = Config::from_lookup(&lookup(&[
            ("LAYER_ARCHIVE_ENABLED", "true"),
            ("OBJECT_STORE_URL", "az://layer/state/"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(config.url, "az://layer/state/layer/");
        assert_eq!(config.namespaces, vec!["*"]);
        assert_eq!(config.mode, Mode::Snapshot);
        assert_eq!(config.job_template, None);
        assert_eq!(
            (
                config.export_page_size,
                config.restore_parallelism,
                config.restore_batch_rows
            ),
            (5_000, 4, 5_000)
        );
        let config = Config::from_lookup(&lookup(&[
            ("LAYER_ARCHIVE_ENABLED", "true"),
            ("S3_BUCKET", "bucket"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(config.url, "s3://bucket/layer/");
        // No object store and no URL: nowhere to put the archive.
        assert!(Config::from_lookup(&lookup(&[("LAYER_ARCHIVE_ENABLED", "true")])).is_err());
    }

    #[test]
    fn explicit_settings_are_read_and_checked() {
        let config = Config::from_lookup(&lookup(&[
            ("LAYER_ARCHIVE_ENABLED", "true"),
            ("LAYER_ARCHIVE_URL", "az://layer-archive"),
            ("LAYER_ARCHIVE_NAMESPACES", "contracts, bcc-*"),
            ("LAYER_ARCHIVE_MODE", "snapshot"),
            ("LAYER_ARCHIVE_ENGINE_VERSION", "0.1.0"),
            ("LAYER_ARCHIVE_JOB_TEMPLATE", "kind: Job"),
            ("LAYER_ARCHIVE_RESTORE_PARALLELISM", "8"),
            ("LAYER_ARCHIVE_RESTORE_BATCH_ROWS", "2000"),
            ("LAYER_ARCHIVE_EXPORT_PAGE_SIZE", "10000"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(config.url, "az://layer-archive");
        assert!(config.applies_to("contracts"));
        assert!(config.applies_to("bcc-2026"));
        assert!(!config.applies_to("scratch"));
        assert_eq!(config.engine_version.as_deref(), Some("0.1.0"));
        assert_eq!(config.job_template.as_deref(), Some("kind: Job"));
        assert_eq!(
            (
                config.export_page_size,
                config.restore_parallelism,
                config.restore_batch_rows
            ),
            (10_000, 8, 2_000)
        );
        for (name, value) in [
            ("LAYER_ARCHIVE_URL", "gs://bucket"),
            ("LAYER_ARCHIVE_MODE", "mirror"),
            ("LAYER_ARCHIVE_RESTORE_PARALLELISM", "0"),
            ("LAYER_ARCHIVE_NAMESPACES", " , "),
        ] {
            let result = Config::from_lookup(&lookup(&[
                ("LAYER_ARCHIVE_ENABLED", "true"),
                ("LAYER_ARCHIVE_URL", "s3://b/layer"),
                (name, value),
            ]));
            assert!(result.is_err(), "{name}={value}");
        }
    }


    #[test]
    fn count_aggregations_accepts_plain_count() {
        let body = json!({
            "aggregate_by": {"total": ["Count"]},
            "top_k": 0
        });
        let (agg, filters) = count_aggregations(&body).unwrap();
        assert!(agg.contains_key("total"));
        assert!(filters.is_none());
    }

    #[test]
    fn count_aggregations_accepts_filtered_count() {
        let body = json!({
            "aggregate_by": {"total": ["Count"]},
            "top_k": 0,
            "filters": ["status", "Eq", "active"]
        });
        let (agg, filters) = count_aggregations(&body).unwrap();
        assert!(agg.contains_key("total"));
        assert!(filters.is_some());
    }

    #[test]
    fn count_aggregations_ignores_null_filters() {
        let body = json!({
            "aggregate_by": {"total": ["Count"]},
            "top_k": 0,
            "filters": null
        });
        let (_, filters) = count_aggregations(&body).unwrap();
        assert!(filters.is_none());
    }

    #[test]
    fn count_aggregations_rejects_unknown_keys() {
        let body = json!({
            "aggregate_by": {"total": ["Count"]},
            "unknown_key": true
        });
        assert!(count_aggregations(&body).is_none());
    }
}
