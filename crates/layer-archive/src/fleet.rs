//! Aggregate health from durable run records, shared by inline and Job runners.
//! No namespace names, paths, run ids or error text enter the metrics output.
use std::collections::BTreeSet;

use crate::runs::{RunKind, RunRecord, RunState};
use crate::{ArchiveError, ArchiveStore};

pub const UNAVAILABLE: &str =
    "# TYPE layer_archive_health_scrape_success gauge\nlayer_archive_health_scrape_success 0\n";

/// Bound reads to ten recent runs per namespace and at most 100 namespaces.
/// Freshness is conservative: zero if any observed namespace has no successful
/// export in that window. Failed runs are a windowed gauge, never a counter.
pub async fn collect(
    store: &ArchiveStore,
    applies_to: impl Fn(&str) -> bool,
) -> Result<String, ArchiveError> {
    let keys = store.list("").await?;
    let namespaces: BTreeSet<_> = keys
        .iter()
        .filter_map(|key| key.split_once('/'))
        .filter(|(namespace, path)| {
            applies_to(namespace) && (*path == "_layer.json" || path.starts_with("_runs/"))
        })
        .map(|(namespace, _)| namespace.to_string())
        .collect();
    if namespaces.len() > 100 {
        return Err(ArchiveError::Invalid(
            "fleet health namespace budget exceeded".into(),
        ));
    }
    let mut oldest_success = i64::MAX;
    let mut failed = 0;
    for namespace in &namespaces {
        let prefix = format!("{namespace}/_runs/");
        let mut run_keys: Vec<_> = keys
            .iter()
            .filter(|key| key.starts_with(&prefix) && key.ends_with(".json"))
            .collect();
        run_keys.sort_by_key(|key| std::cmp::Reverse(key.rsplit('-').next().unwrap_or("")));
        let mut runs = Vec::new();
        for key in run_keys.into_iter().take(10) {
            let bytes = store.get(key).await?.ok_or_else(|| {
                ArchiveError::Corrupt("fleet run disappeared during observation".into())
            })?;
            let record: RunRecord = serde_json::from_slice(&bytes)
                .map_err(|_| ArchiveError::Corrupt("fleet run record is invalid".into()))?;
            if record.namespace != *namespace {
                return Err(ArchiveError::Corrupt("fleet run namespace mismatch".into()));
            }
            runs.push(record);
        }
        let mut latest_success = 0;
        for run in runs {
            if run.state == RunState::Failed {
                failed += 1;
            }
            if run.kind == RunKind::Export && run.state == RunState::Succeeded {
                let timestamp = run
                    .finished_at
                    .as_deref()
                    .and_then(|time| chrono::DateTime::parse_from_rfc3339(time).ok())
                    .map_or(0, |time| time.timestamp());
                latest_success = latest_success.max(timestamp);
            }
        }
        oldest_success = oldest_success.min(latest_success);
    }
    if namespaces.is_empty() {
        oldest_success = 0;
    }
    Ok(format!(
        "# TYPE layer_archive_health_scrape_success gauge\nlayer_archive_health_scrape_success 1\n\
         # TYPE layer_archive_oldest_success_timestamp_seconds gauge\nlayer_archive_oldest_success_timestamp_seconds {oldest_success}\n\
         # TYPE layer_archive_recent_failed_runs gauge\nlayer_archive_recent_failed_runs {failed}\n"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runs::{new_run_id, Run};
    use std::sync::Arc;
    use vectorstore_core::s3::MockS3Client;

    #[tokio::test]
    async fn fleet_health_reads_durable_runs_without_identity_or_error_leakage() {
        let store = ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://fixture/layer");
        let mut success = Run::new(
            &store,
            &new_run_id(RunKind::Export),
            RunKind::Export,
            "private-a",
            "private-store",
        );
        success.succeed(serde_json::json!({})).await.unwrap();
        let mut failure = Run::new(
            &store,
            &new_run_id(RunKind::Export),
            RunKind::Export,
            "private-b",
            "private-store",
        );
        failure
            .fail(&ArchiveError::Engine("sensitive error".into()))
            .await;
        let output = collect(&store, |_| true).await.unwrap();
        assert!(output.contains("layer_archive_health_scrape_success 1\n"));
        assert!(output.contains("layer_archive_recent_failed_runs 1\n"));
        assert!(output.contains("layer_archive_oldest_success_timestamp_seconds 0\n"));
        assert!(!output.contains("private") && !output.contains("sensitive"));
        let filtered = collect(&store, |namespace| namespace == "private-a")
            .await
            .unwrap();
        assert!(filtered.contains("layer_archive_recent_failed_runs 0\n"));
        assert!(!filtered.contains("layer_archive_oldest_success_timestamp_seconds 0\n"));
        // Another reader (the gateway) sees Job-written records from the same store.
        assert_eq!(output, collect(&store.clone(), |_| true).await.unwrap());
    }

    #[tokio::test]
    async fn freshness_uses_latest_export_per_namespace_and_corruption_fails_closed() {
        let store = ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://fixture/layer");
        for (namespace, timestamp) in [
            ("a", "2026-01-01T00:00:00Z"),
            ("a", "2026-01-03T00:00:00Z"),
            ("b", "2026-01-02T00:00:00Z"),
        ] {
            let mut run = Run::new(
                &store,
                &new_run_id(RunKind::Export),
                RunKind::Export,
                namespace,
                "fixture",
            );
            run.record.state = RunState::Succeeded;
            run.record.finished_at = Some(timestamp.into());
            run.save().await.unwrap();
        }
        let output = collect(&store, |_| true).await.unwrap();
        let expected = chrono::DateTime::parse_from_rfc3339("2026-01-02T00:00:00Z")
            .unwrap()
            .timestamp();
        assert!(output.contains(&format!(
            "layer_archive_oldest_success_timestamp_seconds {expected}\n"
        )));
        store
            .put("a/_runs/exp-zzzz.json", b"not JSON".to_vec())
            .await
            .unwrap();
        assert!(collect(&store, |_| true).await.is_err());
        assert!(!UNAVAILABLE.contains("timestamp") && !UNAVAILABLE.contains("failed_runs"));
    }

    #[tokio::test]
    async fn empty_archive_has_no_success_and_large_fleets_fail_closed() {
        let store = ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://fixture/layer");
        assert!(collect(&store, |_| true)
            .await
            .unwrap()
            .contains("layer_archive_oldest_success_timestamp_seconds 0\n"));
        for n in 0..101 {
            store
                .put(&format!("ns-{n}/_layer.json"), b"{}".to_vec())
                .await
                .unwrap();
        }
        assert!(collect(&store, |_| true).await.is_err());
    }
}
