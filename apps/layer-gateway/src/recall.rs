//! Continuous production recall sampler.
//!
//! A small fraction of live ANN queries (`LAYER_RECALL_SAMPLE_RATE`) is copied
//! into a bounded queue together with the ids the approximate path returned.
//! A background worker re-runs each sampled query exactly (a strong, filtered
//! scan of the namespace with brute-force distance) and records `recall@k`.
//!
//! The hot path only ever calls [`RecallSampler::maybe_sample`]. With the rate
//! at `0.0` that is one float comparison; with sampling on, a skipped query
//! costs one atomic increment and a hash, and a sampled query one `try_send`.
//! A full queue drops the sample and counts it. Nothing here can block or add
//! tail latency to a query.
//!
//! Exact recall: `recall@k = |approx[..k] ∩ exact_top_k| / |exact_top_k|`,
//! where the exact top-k orders by `(distance, id)` ascending, so ties at the
//! k-th distance resolve deterministically by id.

use std::collections::{BinaryHeap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use dashmap::DashMap;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::mpsc;
use tracing::{debug, warn};
use vectorstore_core::turbopuffer::TurbopufferClient;

use crate::metrics::LayerMetrics;

pub const DEFAULT_QUEUE_CAPACITY: usize = 256;
pub const DEFAULT_THRESHOLD: f64 = 0.90;
pub const DEFAULT_WINDOW: usize = 1000;
pub const DEFAULT_MAX_SCAN_ROWS: u64 = 2_000_000;
const SCAN_PAGE_SIZE: u32 = 5_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistanceMetric {
    Cosine,
    EuclideanSquared,
}

#[derive(Debug, Clone)]
pub struct RecallConfig {
    /// Fraction of ANN queries to sample, clamped to `[0, 1]`. `0.0` is off.
    pub sample_rate: f64,
    pub queue_capacity: usize,
    /// Samples with recall strictly below this count as regressions.
    pub threshold: f64,
    /// Samples kept per namespace for the rolling summary.
    pub window: usize,
    /// Exact scans reading more rows than this are abandoned (`skipped`).
    pub max_scan_rows: u64,
    pub metric: DistanceMetric,
}

impl Default for RecallConfig {
    fn default() -> Self {
        Self {
            sample_rate: 0.0,
            queue_capacity: DEFAULT_QUEUE_CAPACITY,
            threshold: DEFAULT_THRESHOLD,
            window: DEFAULT_WINDOW,
            max_scan_rows: DEFAULT_MAX_SCAN_ROWS,
            metric: DistanceMetric::Cosine,
        }
    }
}

impl RecallConfig {
    pub fn from_env() -> Self {
        fn var<T: std::str::FromStr>(name: &str) -> Option<T> {
            std::env::var(name).ok()?.trim().parse().ok()
        }
        let defaults = Self::default();
        Self {
            sample_rate: var::<f64>("LAYER_RECALL_SAMPLE_RATE")
                .filter(|rate| rate.is_finite())
                .map(|rate| rate.clamp(0.0, 1.0))
                .unwrap_or(defaults.sample_rate),
            queue_capacity: var::<usize>("LAYER_RECALL_QUEUE_CAPACITY")
                .filter(|n| *n > 0)
                .unwrap_or(defaults.queue_capacity),
            threshold: var::<f64>("LAYER_RECALL_THRESHOLD")
                .filter(|t| (0.0..=1.0).contains(t))
                .unwrap_or(defaults.threshold),
            window: var::<usize>("LAYER_RECALL_WINDOW")
                .filter(|n| *n > 0)
                .unwrap_or(defaults.window),
            max_scan_rows: var::<u64>("LAYER_RECALL_MAX_SCAN_ROWS")
                .filter(|n| *n > 0)
                .unwrap_or(defaults.max_scan_rows),
            metric: match std::env::var("LAYER_RECALL_DISTANCE_METRIC")
                .ok()
                .as_deref()
                .map(str::trim)
            {
                Some("euclidean_squared") => DistanceMetric::EuclideanSquared,
                _ => DistanceMetric::Cosine,
            },
        }
    }
}

/// One sampled query: what was asked and what the approximate path returned.
#[derive(Debug, Clone)]
pub struct RecallSample {
    pub namespace: String,
    pub vector: Vec<f64>,
    pub top_k: usize,
    pub filters: Option<Value>,
    /// Ids the live query returned, in rank order.
    pub approx_ids: Vec<String>,
}

#[derive(Debug, Default)]
struct Window {
    recalls: VecDeque<f64>,
    below: VecDeque<bool>,
}

#[derive(Debug, Default)]
struct NamespaceStats {
    window: Mutex<Window>,
    dropped: AtomicU64,
    skipped: AtomicU64,
}

/// Rolling recall summary served by `GET /v2/namespaces/{ns}/recall`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RecallSummary {
    pub namespace: String,
    pub enabled: bool,
    pub sample_rate: f64,
    pub threshold: f64,
    pub window: usize,
    pub samples: u64,
    pub mean_recall: Option<f64>,
    pub p10_recall: Option<f64>,
    pub min_recall: Option<f64>,
    pub below_threshold_count: u64,
    pub dropped_samples: u64,
    pub skipped_samples: u64,
}

pub struct RecallSampler {
    config: RecallConfig,
    metrics: Arc<LayerMetrics>,
    tx: Option<mpsc::Sender<RecallSample>>,
    rx: Mutex<Option<mpsc::Receiver<RecallSample>>>,
    stats: DashMap<String, Arc<NamespaceStats>>,
    counter: AtomicU64,
}

impl std::fmt::Debug for RecallSampler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecallSampler")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl RecallSampler {
    pub fn new(config: RecallConfig, metrics: Arc<LayerMetrics>) -> Self {
        let enabled = config.sample_rate > 0.0;
        let (tx, rx) = if enabled {
            let (tx, rx) = mpsc::channel(config.queue_capacity.max(1));
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        Self {
            config,
            metrics,
            tx,
            rx: Mutex::new(rx),
            stats: DashMap::new(),
            counter: AtomicU64::new(0),
        }
    }

    pub fn disabled(metrics: Arc<LayerMetrics>) -> Self {
        Self::new(RecallConfig::default(), metrics)
    }

    pub fn config(&self) -> &RecallConfig {
        &self.config
    }

    pub fn enabled(&self) -> bool {
        self.tx.is_some()
    }

    fn stats_for(&self, namespace: &str) -> Arc<NamespaceStats> {
        if let Some(stats) = self.stats.get(namespace) {
            return Arc::clone(&stats);
        }
        Arc::clone(&self.stats.entry(namespace.to_string()).or_default())
    }

    /// Lock-free uniform decision; no allocation and no RNG state to contend.
    fn should_sample(&self) -> bool {
        let rate = self.config.sample_rate;
        if rate <= 0.0 {
            return false;
        }
        if rate >= 1.0 {
            return true;
        }
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let mut x = n.wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^= x >> 31;
        ((x >> 11) as f64 / (1u64 << 53) as f64) < rate
    }

    /// Hot-path hook. Never awaits, never blocks. Returns whether the sample
    /// was enqueued.
    pub fn maybe_sample(
        &self,
        namespace: &str,
        vector: &[f64],
        top_k: usize,
        filters: impl FnOnce() -> Option<Value>,
        approx_ids: impl FnOnce() -> Vec<String>,
    ) -> bool {
        let Some(tx) = self.tx.as_ref() else {
            return false;
        };
        if top_k == 0 || vector.is_empty() || !self.should_sample() {
            return false;
        }
        let sample = RecallSample {
            namespace: namespace.to_string(),
            vector: vector.to_vec(),
            top_k,
            filters: filters(),
            approx_ids: approx_ids(),
        };
        match tx.try_send(sample) {
            Ok(()) => true,
            Err(_) => {
                self.stats_for(namespace)
                    .dropped
                    .fetch_add(1, Ordering::Relaxed);
                self.metrics.observe_recall_dropped(namespace);
                false
            }
        }
    }

    /// Record one measured recall into the namespace window and metrics.
    pub fn record(&self, namespace: &str, recall: f64) {
        let below = recall < self.config.threshold;
        let stats = self.stats_for(namespace);
        {
            let mut window = stats.window.lock().unwrap_or_else(|e| e.into_inner());
            window.recalls.push_back(recall);
            window.below.push_back(below);
            while window.recalls.len() > self.config.window {
                window.recalls.pop_front();
                window.below.pop_front();
            }
        }
        self.metrics.observe_recall(namespace, recall, below);
    }

    fn record_skipped(&self, namespace: &str) {
        self.stats_for(namespace)
            .skipped
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn summary(&self, namespace: &str) -> RecallSummary {
        let stats = self.stats.get(namespace).map(|s| Arc::clone(&s));
        let mut summary = RecallSummary {
            namespace: namespace.to_string(),
            enabled: self.enabled(),
            sample_rate: self.config.sample_rate,
            threshold: self.config.threshold,
            window: self.config.window,
            samples: 0,
            mean_recall: None,
            p10_recall: None,
            min_recall: None,
            below_threshold_count: 0,
            dropped_samples: 0,
            skipped_samples: 0,
        };
        let Some(stats) = stats else {
            return summary;
        };
        summary.dropped_samples = stats.dropped.load(Ordering::Relaxed);
        summary.skipped_samples = stats.skipped.load(Ordering::Relaxed);
        let window = stats.window.lock().unwrap_or_else(|e| e.into_inner());
        summary.samples = window.recalls.len() as u64;
        summary.below_threshold_count = window.below.iter().filter(|b| **b).count() as u64;
        let mut sorted: Vec<f64> = window.recalls.iter().copied().collect();
        drop(window);
        if sorted.is_empty() {
            return summary;
        }
        sorted.sort_by(|a, b| a.total_cmp(b));
        summary.mean_recall = Some(sorted.iter().sum::<f64>() / sorted.len() as f64);
        summary.min_recall = Some(sorted[0]);
        // Nearest-rank percentile.
        let rank = ((0.1 * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len());
        summary.p10_recall = Some(sorted[rank - 1]);
        summary
    }

    /// Start the background worker. Idempotent; a no-op when sampling is off.
    pub fn spawn_worker(self: &Arc<Self>, store: Arc<dyn TurbopufferClient>) {
        let Some(mut rx) = self.rx.lock().unwrap_or_else(|e| e.into_inner()).take() else {
            return;
        };
        let sampler = Arc::clone(self);
        tokio::spawn(async move {
            while let Some(sample) = rx.recv().await {
                sampler.process(store.as_ref(), sample).await;
            }
        });
    }

    async fn process(&self, store: &dyn TurbopufferClient, sample: RecallSample) {
        match exact_top_k(
            store,
            &sample,
            self.config.metric,
            self.config.max_scan_rows,
        )
        .await
        {
            Ok(Some(exact)) => {
                if let Some(recall) = recall_at_k(&sample.approx_ids, &exact, sample.top_k) {
                    self.record(&sample.namespace, recall);
                }
            }
            Ok(None) => {
                debug!(namespace = %sample.namespace, "recall sample skipped: scan over row budget");
                self.record_skipped(&sample.namespace);
            }
            Err(error) => {
                warn!(namespace = %sample.namespace, %error, "recall sample failed");
                self.record_skipped(&sample.namespace);
            }
        }
    }
}

/// `|approx[..k] ∩ exact| / |exact|`. `None` when the exact set is empty
/// (an empty namespace or filter match has no recall to measure).
pub fn recall_at_k(approx_ids: &[String], exact_ids: &[String], k: usize) -> Option<f64> {
    let exact: HashSet<&str> = exact_ids.iter().take(k).map(String::as_str).collect();
    if exact.is_empty() {
        return None;
    }
    let hits = approx_ids
        .iter()
        .take(k)
        .map(String::as_str)
        .collect::<HashSet<_>>()
        .intersection(&exact)
        .count();
    Some(hits as f64 / exact.len() as f64)
}

pub fn distance(metric: DistanceMetric, a: &[f64], b: &[f64]) -> f64 {
    match metric {
        DistanceMetric::EuclideanSquared => a.iter().zip(b).map(|(x, y)| (x - y) * (x - y)).sum(),
        DistanceMetric::Cosine => {
            let (mut dot, mut na, mut nb) = (0.0, 0.0, 0.0);
            for (x, y) in a.iter().zip(b) {
                dot += x * y;
                na += x * x;
                nb += y * y;
            }
            if na == 0.0 || nb == 0.0 {
                return 1.0;
            }
            1.0 - dot / (na.sqrt() * nb.sqrt())
        }
    }
}

#[derive(Debug, PartialEq)]
struct Candidate {
    dist: f64,
    id: String,
}
impl Eq for Candidate {}
impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.dist
            .total_cmp(&other.dist)
            .then_with(|| self.id.cmp(&other.id))
    }
}

/// Bounded max-heap that keeps the `k` smallest `(distance, id)` pairs.
pub struct TopK {
    k: usize,
    heap: BinaryHeap<Candidate>,
}

impl TopK {
    pub fn new(k: usize) -> Self {
        Self {
            k,
            heap: BinaryHeap::with_capacity(k + 1),
        }
    }

    pub fn push(&mut self, id: String, dist: f64) {
        let candidate = Candidate { dist, id };
        if self.heap.len() < self.k {
            self.heap.push(candidate);
        } else if self.heap.peek().is_some_and(|worst| candidate < *worst) {
            self.heap.pop();
            self.heap.push(candidate);
        }
    }

    pub fn into_ids(self) -> Vec<String> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|c| c.id)
            .collect()
    }
}

/// Exact top-k ids by strong scan. `Ok(None)` when the scan exceeds
/// `max_rows` and is abandoned.
async fn exact_top_k(
    store: &dyn TurbopufferClient,
    sample: &RecallSample,
    metric: DistanceMetric,
    max_rows: u64,
) -> Result<Option<Vec<String>>, vectorstore_core::turbopuffer::TurbopufferError> {
    store.prepare_strong_scan(&sample.namespace).await?;
    let projection = ["vector".to_string()];
    let mut top = TopK::new(sample.top_k);
    let mut cursor: Option<String> = None;
    let mut rows = 0u64;
    loop {
        let page = store
            .scan_page_strong(
                &sample.namespace,
                cursor.as_deref(),
                SCAN_PAGE_SIZE,
                sample.filters.as_ref(),
                Some(&projection),
            )
            .await?;
        for doc in page.documents {
            rows += 1;
            let Some(vector) = doc.attributes.get("vector").and_then(vector_from_json) else {
                continue;
            };
            if vector.len() != sample.vector.len() {
                continue;
            }
            top.push(doc.id, distance(metric, &sample.vector, &vector));
        }
        if rows > max_rows {
            return Ok(None);
        }
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    Ok(Some(top.into_ids()))
}

fn vector_from_json(value: &Value) -> Option<Vec<f64>> {
    value
        .as_array()?
        .iter()
        .map(Value::as_f64)
        .collect::<Option<Vec<_>>>()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    fn sampler(rate: f64, capacity: usize) -> RecallSampler {
        RecallSampler::new(
            RecallConfig {
                sample_rate: rate,
                queue_capacity: capacity,
                ..RecallConfig::default()
            },
            Arc::new(LayerMetrics::new()),
        )
    }

    #[test]
    fn zero_rate_does_zero_work() {
        let s = sampler(0.0, 4);
        assert!(!s.enabled());
        for _ in 0..1000 {
            let sampled = s.maybe_sample(
                "ns",
                &[1.0],
                3,
                || None,
                || panic!("approx ids must not be materialized when sampling is off"),
            );
            assert!(!sampled);
        }
        assert_eq!(s.counter.load(Ordering::Relaxed), 0);
        assert!(s.stats.is_empty());
    }

    #[test]
    fn full_rate_samples_everything_and_partial_rate_is_close() {
        let s = sampler(1.0, 4096);
        for _ in 0..100 {
            assert!(s.maybe_sample("ns", &[1.0], 3, || None, || ids(&["a"])));
        }
        let s = sampler(0.1, 100_000);
        let hits = (0..20_000)
            .filter(|_| s.maybe_sample("ns", &[1.0], 3, || None, Vec::new))
            .count();
        assert!((1_500..2_500).contains(&hits), "hits={hits}");
    }

    #[test]
    fn full_queue_drops_without_blocking_and_counts() {
        let s = sampler(1.0, 2);
        let results: Vec<bool> = (0..5)
            .map(|_| s.maybe_sample("ns", &[1.0], 3, || None, || ids(&["a"])))
            .collect();
        assert_eq!(results, vec![true, true, false, false, false]);
        let summary = s.summary("ns");
        assert_eq!(summary.dropped_samples, 3);
        assert_eq!(summary.samples, 0);
    }

    #[test]
    fn recall_math_is_exact() {
        let exact = ids(&["a", "b", "c", "d"]);
        assert_eq!(
            recall_at_k(&ids(&["a", "b", "c", "d"]), &exact, 4),
            Some(1.0)
        );
        assert_eq!(
            recall_at_k(&ids(&["d", "c", "b", "a"]), &exact, 4),
            Some(1.0)
        );
        assert_eq!(
            recall_at_k(&ids(&["a", "x", "c", "y"]), &exact, 4),
            Some(0.5)
        );
        assert_eq!(recall_at_k(&ids(&["x", "y"]), &exact, 4), Some(0.0));
        // Only the first k approx ids count; duplicates cannot inflate recall.
        assert_eq!(
            recall_at_k(&ids(&["a", "a", "a", "a"]), &exact, 4),
            Some(0.25)
        );
        assert_eq!(recall_at_k(&ids(&["x", "a"]), &exact, 1), Some(0.0));
        // Fewer exact rows than k (small or filtered namespace).
        assert_eq!(recall_at_k(&ids(&["a"]), &ids(&["a", "b"]), 10), Some(0.5));
        assert_eq!(recall_at_k(&ids(&["a"]), &[], 10), None);
    }

    #[test]
    fn exact_top_k_dense_cosine_and_euclidean() {
        let query = [1.0, 0.0];
        let rows = [
            ("near", [1.0, 0.1]),
            ("far", [-1.0, 0.0]),
            ("mid", [1.0, 1.0]),
            ("scaled", [10.0, 0.0]),
        ];
        let mut cos = TopK::new(2);
        let mut euc = TopK::new(2);
        for (id, v) in rows {
            cos.push(id.into(), distance(DistanceMetric::Cosine, &query, &v));
            euc.push(
                id.into(),
                distance(DistanceMetric::EuclideanSquared, &query, &v),
            );
        }
        // Cosine ignores magnitude: `scaled` is an exact match.
        assert_eq!(cos.into_ids(), ids(&["scaled", "near"]));
        assert_eq!(euc.into_ids(), ids(&["near", "mid"]));
    }

    #[test]
    fn ties_break_by_id() {
        let mut top = TopK::new(2);
        for id in ["c", "a", "b"] {
            top.push(id.into(), 0.5);
        }
        assert_eq!(top.into_ids(), ids(&["a", "b"]));
    }

    #[test]
    fn summary_window_stats_and_threshold() {
        let s = RecallSampler::new(
            RecallConfig {
                sample_rate: 1.0,
                window: 5,
                ..RecallConfig::default()
            },
            Arc::new(LayerMetrics::new()),
        );
        // The first value falls out of the 5-wide window.
        for r in [0.0, 1.0, 1.0, 0.8, 0.9, 1.0] {
            s.record("ns", r);
        }
        let summary = s.summary("ns");
        assert_eq!(summary.samples, 5);
        assert_eq!(summary.min_recall, Some(0.8));
        assert_eq!(summary.p10_recall, Some(0.8));
        assert!((summary.mean_recall.unwrap() - 0.94).abs() < 1e-12);
        // 0.8 is below the 0.90 default; 0.9 itself is not.
        assert_eq!(summary.below_threshold_count, 1);
        let empty = s.summary("other");
        assert_eq!(empty.samples, 0);
        assert_eq!(empty.mean_recall, None);
    }
}
