//! Run records: what an export or restore did, phase by phase.
//!
//! One JSON object per run at `<namespace>/_runs/<run-id>.json`, rewritten by
//! its single writer as the run advances. It is the durable answer to "how
//! long did each phase take" and holds the checkpoint an interrupted export
//! resumes from. It is not part of the table and no reader depends on it.
use std::time::Instant;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::store::{now_rfc3339, ArchiveError, ArchiveStore, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunKind {
    Export,
    Restore,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunState {
    Running,
    Succeeded,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Phase {
    pub name: String,
    /// Wall-clock seconds.
    pub seconds: f64,
    /// Phase-specific counts and sub-timings.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub detail: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunRecord {
    pub id: String,
    pub kind: RunKind,
    pub namespace: String,
    /// The VectorStore the run reads from (export) or loads into (restore).
    pub store: String,
    pub state: RunState,
    pub started_at: String,
    /// When the run last saved its record. A `running` run whose heartbeat
    /// is old has died.
    #[serde(default)]
    pub heartbeat_at: Option<String>,
    #[serde(default)]
    pub finished_at: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub phases: Vec<Phase>,
    /// Rows handled so far.
    #[serde(default)]
    pub rows: u64,
    /// Where an interrupted export resumes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<Value>,
    /// The finished run's report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
}

pub fn run_key(namespace: &str, id: &str) -> String {
    format!("{namespace}/_runs/{id}.json")
}

impl RunRecord {
    /// Whether the run is still making progress: `running`, with a heartbeat
    /// (or a start) no older than `stale_after`.
    pub fn is_live(&self, stale_after: chrono::Duration) -> bool {
        if self.state != RunState::Running {
            return false;
        }
        let last = self.heartbeat_at.as_deref().unwrap_or(&self.started_at);
        match chrono::DateTime::parse_from_rfc3339(last) {
            Ok(last) => chrono::Utc::now().signed_duration_since(last) <= stale_after,
            Err(_) => false,
        }
    }
}

/// A new run id: `exp-…` or `rst-…`, time-ordered.
pub fn new_run_id(kind: RunKind) -> String {
    let prefix = match kind {
        RunKind::Export => "exp",
        RunKind::Restore => "rst",
    };
    format!("{prefix}-{}", uuid::Uuid::now_v7().simple())
}

/// Run ids are path segments chosen by this module or echoed by a client.
pub fn check_run_id(id: &str) -> Result<()> {
    let ok = !id.is_empty()
        && id.len() <= 64
        && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
    if ok {
        Ok(())
    } else {
        Err(ArchiveError::Invalid(format!("invalid run id {id:?}")))
    }
}

/// A run in progress: the record plus where it is saved.
pub struct Run {
    store: ArchiveStore,
    pub record: RunRecord,
}

impl Run {
    pub fn new(
        store: &ArchiveStore,
        id: &str,
        kind: RunKind,
        namespace: &str,
        target: &str,
    ) -> Self {
        Self {
            store: store.clone(),
            record: RunRecord {
                id: id.to_string(),
                kind,
                namespace: namespace.to_string(),
                store: target.to_string(),
                state: RunState::Running,
                started_at: now_rfc3339(),
                heartbeat_at: None,
                finished_at: None,
                error: None,
                phases: Vec::new(),
                rows: 0,
                checkpoint: None,
                result: None,
            },
        }
    }

    /// Continue a saved run (an export resuming from its checkpoint).
    pub fn resume(store: &ArchiveStore, mut record: RunRecord) -> Self {
        record.state = RunState::Running;
        record.finished_at = None;
        record.error = None;
        Self {
            store: store.clone(),
            record,
        }
    }

    pub async fn save(&mut self) -> Result<()> {
        self.record.heartbeat_at = Some(now_rfc3339());
        let bytes = serde_json::to_vec_pretty(&self.record).expect("run record serializes");
        self.store
            .put(&run_key(&self.record.namespace, &self.record.id), bytes)
            .await
    }

    /// Record a finished phase and save.
    pub async fn phase(&mut self, name: &str, started: Instant, detail: Value) -> Result<()> {
        self.record.phases.push(Phase {
            name: name.to_string(),
            seconds: started.elapsed().as_secs_f64(),
            detail: detail.as_object().cloned().unwrap_or_default(),
        });
        self.save().await
    }

    pub async fn succeed(&mut self, result: Value) -> Result<()> {
        self.record.state = RunState::Succeeded;
        self.record.finished_at = Some(now_rfc3339());
        self.record.checkpoint = None;
        self.record.result = Some(result);
        self.save().await
    }

    /// Best effort: the failure is what matters, not the record of it.
    pub async fn fail(&mut self, error: &ArchiveError) {
        self.record.state = RunState::Failed;
        self.record.finished_at = Some(now_rfc3339());
        self.record.error = Some(error.to_string());
        if let Err(save_error) = self.save().await {
            tracing::warn!(%save_error, run = %self.record.id, "archive: run record was not saved");
        }
    }
}

pub async fn read_run(
    store: &ArchiveStore,
    namespace: &str,
    id: &str,
) -> Result<Option<RunRecord>> {
    check_run_id(id)?;
    match store.get(&run_key(namespace, id)).await? {
        Some(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|error| ArchiveError::Corrupt(format!("run record {id}: {error}"))),
        None => Ok(None),
    }
}

/// The namespace's runs, newest first (run ids are time-ordered).
pub async fn list_runs(
    store: &ArchiveStore,
    namespace: &str,
    limit: usize,
) -> Result<Vec<RunRecord>> {
    let prefix = format!("{namespace}/_runs/");
    let mut keys = store.list(&prefix).await?;
    // exp-/rst- prefixes sort by kind first; order by the time-ordered suffix.
    keys.sort_by(|a, b| {
        let stamp = |key: &str| key.rsplit('-').next().unwrap_or("").to_string();
        stamp(b).cmp(&stamp(a))
    });
    let mut runs = Vec::new();
    for key in keys.into_iter().take(limit) {
        if let Some(bytes) = store.get(&key).await? {
            if let Ok(record) = serde_json::from_slice::<RunRecord>(&bytes) {
                runs.push(record);
            }
        }
    }
    Ok(runs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;
    use vectorstore_core::s3::MockS3Client;

    #[tokio::test]
    async fn runs_record_phases_and_list_newest_first() {
        let store = ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://b/layer");
        let first = new_run_id(RunKind::Restore);
        let mut run = Run::new(&store, &first, RunKind::Restore, "ns", "luxir");
        run.phase("load", Instant::now(), json!({"rows": 3}))
            .await
            .unwrap();
        run.succeed(json!({"rows": 3})).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let second = new_run_id(RunKind::Export);
        let mut run = Run::new(&store, &second, RunKind::Export, "ns", "luxir");
        run.save().await.unwrap();
        assert!(run.record.is_live(chrono::Duration::minutes(15)));
        assert!(!run.record.is_live(chrono::Duration::seconds(-1)));
        run.fail(&ArchiveError::Engine("down".into())).await;

        let saved = read_run(&store, "ns", &first).await.unwrap().unwrap();
        assert_eq!(saved.state, RunState::Succeeded);
        assert!(saved.heartbeat_at.is_some());
        assert!(!saved.is_live(chrono::Duration::minutes(15)));
        assert_eq!(saved.phases[0].name, "load");
        assert_eq!(saved.phases[0].detail["rows"], 3);
        let value = serde_json::to_value(&saved).unwrap();
        assert_eq!(value["kind"], "restore");
        assert_eq!(value["startedAt"], saved.started_at.as_str());

        let runs = list_runs(&store, "ns", 10).await.unwrap();
        assert_eq!(
            runs.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            vec![second.as_str(), first.as_str()]
        );
        assert_eq!(runs[0].state, RunState::Failed);
        assert_eq!(runs[0].error.as_deref(), Some("engine: down"));
        assert!(read_run(&store, "ns", "exp-missing")
            .await
            .unwrap()
            .is_none());
        assert!(read_run(&store, "ns", "../x").await.is_err());
    }
}
