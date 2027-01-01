//! Centroid-clustered compaction and the cold ANN read path, end to end on
//! an in-memory object store that serves real byte-range reads.
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use layer_archive::centroids::{Metric, Sidecar};
use layer_archive::cold_query::{self, ColdOptions, ColdQuery};
use layer_archive::compact::{compact_with_options, CompactOptions};
use layer_archive::files::{read_row_group, row_groups, Sizing};
use layer_archive::iceberg::{self, FileContent, TableRef};
use layer_archive::manifest;
use layer_archive::rows::decode_batch;
use layer_archive::{wal, ArchiveStore};
use serde_json::{json, Value};
use vectorstore_core::blob_store::{ObjectStoreClient, ObjectStoreUrl};
use vectorstore_core::s3::{PresignedPut, S3Client, S3Error, WitnessObject, WitnessObjectStore};

const NS: &str = "cold";
const DIMS: usize = 8;
const BLOBS: usize = 6;

/// Counts what the archive asks of the store.
struct Counting {
    inner: ObjectStoreClient,
    gets: AtomicU64,
    ranges: AtomicU64,
    range_bytes: AtomicU64,
    get_keys: std::sync::Mutex<Vec<String>>,
}

impl Counting {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: ObjectStoreClient::from_store(
                Arc::new(object_store::memory::InMemory::new()),
                ObjectStoreUrl::parse("s3://memory/cold-ann").unwrap(),
            ),
            gets: AtomicU64::new(0),
            ranges: AtomicU64::new(0),
            range_bytes: AtomicU64::new(0),
            get_keys: Default::default(),
        })
    }

    fn reset(&self) {
        self.gets.store(0, Ordering::SeqCst);
        self.ranges.store(0, Ordering::SeqCst);
        self.range_bytes.store(0, Ordering::SeqCst);
        self.get_keys.lock().unwrap().clear();
    }
}

#[async_trait]
impl S3Client for Counting {
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), S3Error> {
        self.inner.put(key, body).await
    }
    async fn put_if_not_exists(&self, key: &str, body: Vec<u8>) -> Result<bool, S3Error> {
        self.inner.put_if_not_exists(key, body).await
    }
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, S3Error> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.get_keys.lock().unwrap().push(key.to_string());
        self.inner.get(key).await
    }
    async fn get_range(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Option<Vec<u8>>, S3Error> {
        self.ranges.fetch_add(1, Ordering::SeqCst);
        let out = self.inner.get_range(key, range).await?;
        self.range_bytes
            .fetch_add(out.as_ref().map_or(0, |b| b.len() as u64), Ordering::SeqCst);
        Ok(out)
    }
    async fn presign_put(
        &self,
        _key: &str,
        _size: usize,
        _sha256: [u8; 32],
        _now: std::time::SystemTime,
        _ttl: std::time::Duration,
    ) -> Result<PresignedPut, S3Error> {
        Err(S3Error("unused".into()))
    }
    async fn list_keys(&self, prefix: &str) -> Result<Vec<String>, S3Error> {
        self.inner.list_keys(prefix).await
    }
    async fn delete_key(&self, key: &str) -> Result<(), S3Error> {
        self.inner.delete_key(key).await
    }
}

#[async_trait]
impl WitnessObjectStore for Counting {
    async fn witness_get(&self, key: &str) -> Result<Option<WitnessObject>, S3Error> {
        self.inner.witness_get(key).await
    }
    async fn witness_cas(
        &self,
        key: &str,
        expected: Option<&str>,
        bytes: Vec<u8>,
    ) -> Result<bool, S3Error> {
        self.inner.witness_cas(key, expected, bytes).await
    }
}

struct Rng(u64);
impl Rng {
    fn unit(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 40) as f32 / (1_u64 << 24) as f32
    }
}

#[derive(Clone)]
struct Doc {
    id: String,
    vector: Vec<f32>,
    label: String,
    rank: i64,
}

fn centers() -> Vec<Vec<f32>> {
    let mut rng = Rng(99);
    (0..BLOBS)
        .map(|_| (0..DIMS).map(|_| (rng.unit() - 0.5) * 8.0).collect())
        .collect()
}

fn corpus(count: usize) -> Vec<Doc> {
    let centers = centers();
    let mut rng = Rng(12345);
    (0..count)
        .map(|i| {
            let center = &centers[i % BLOBS];
            Doc {
                id: format!("doc-{i:05}"),
                vector: center.iter().map(|c| c + (rng.unit() - 0.5)).collect(),
                label: ["red", "green", "blue"][i % 3].to_string(),
                rank: i as i64,
            }
        })
        .collect()
}

fn row(doc: &Doc) -> Value {
    json!({"id": doc.id, "vector": doc.vector, "label": doc.label, "rank": doc.rank})
}

async fn seed(store: &ArchiveStore, docs: &[Doc], metric: &str) {
    for (n, chunk) in docs.chunks(400).enumerate() {
        let mut body = json!({"upsert_rows": chunk.iter().map(row).collect::<Vec<_>>()});
        if n == 0 {
            body["distance_metric"] = json!(metric);
        }
        wal::append(store, NS, &body).await.unwrap();
    }
}

fn small_options(nlist: usize) -> CompactOptions {
    CompactOptions {
        spill_budget: 16 * 1024,
        cluster: true,
        nlist: Some(nlist),
        kmeans_iterations: 12,
        threads: 2,
        // Several data files and several row groups per cluster.
        sizing: Sizing {
            target_file_bytes: 24 * 1024,
            max_row_group_bytes: 4 * 1024,
        },
    }
}

fn nearest(
    docs: &[Doc],
    query: &[f32],
    metric: Metric,
    k: usize,
    keep: impl Fn(&Doc) -> bool,
) -> Vec<String> {
    let mut scored: Vec<(f32, &str)> = docs
        .iter()
        .filter(|d| keep(d))
        .map(|d| (metric.distance(query, &d.vector), d.id.as_str()))
        .collect();
    scored.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(b.1)));
    scored
        .into_iter()
        .take(k)
        .map(|(_, id)| id.to_string())
        .collect()
}

fn ids(rows: &[Value]) -> Vec<String> {
    rows.iter()
        .map(|r| r["id"].as_str().unwrap().to_string())
        .collect()
}

fn ann(vector: &[f32], extra: Value) -> Value {
    let mut body = json!({"rank_by": ["vector", "ANN", vector], "top_k": 10});
    for (key, value) in extra.as_object().unwrap() {
        body[key] = value.clone();
    }
    body
}

struct Fixture {
    counting: Arc<Counting>,
    store: ArchiveStore,
}

async fn fixture(count: usize, metric: &str, nlist: usize) -> (Fixture, Vec<Doc>) {
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    let docs = corpus(count);
    seed(&store, &docs, metric).await;
    compact_with_options(&store, NS, &small_options(nlist))
        .await
        .unwrap();
    (Fixture { counting, store }, docs)
}

async fn cold(
    fixture: &Fixture,
    body: &Value,
    nprobe: usize,
) -> Option<layer_archive::cold_query::ColdAnn> {
    let manifest = manifest::read(&fixture.store, NS)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let sidecar = cold_query::load_sidecar(&fixture.store, &manifest)
        .await
        .unwrap()
        .expect("a clustered snapshot has a sidecar");
    let query = ColdQuery::parse(body, &manifest.schema)?;
    cold_query::query(
        &fixture.store,
        &manifest,
        &sidecar,
        &query,
        &ColdOptions {
            nprobe,
            ..ColdOptions::default()
        },
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_writes_standard_iceberg_clustered_by_centroid() {
    for metric in ["cosine_distance", "euclidean_squared", "dot_product"] {
        let (fx, docs) = fixture(2_400, metric, BLOBS).await;
        let manifest = manifest::read(&fx.store, NS)
            .await
            .unwrap()
            .unwrap()
            .manifest;
        let table_block = manifest.table.as_ref().unwrap();
        assert_eq!(table_block.row_count, 2_400);
        let reference = &table_block.extra["centroids"];
        assert_eq!(reference["nlist"], BLOBS);
        assert_eq!(reference["snapshotId"], table_block.snapshot_id);

        let sidecar = cold_query::load_sidecar(&fx.store, &manifest)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sidecar.centroids.nlist, BLOBS);
        assert_eq!(sidecar.total_rows, 2_400);
        assert_eq!(sidecar.centroids.metric, Metric::parse(metric).unwrap());
        // The clustered table is plain Iceberg: the live data files are
        // exactly what the sidecar indexes, and read with the stock reader.
        let table = TableRef::new(&fx.store, NS, &manifest.incarnation);
        let state = iceberg::load(&fx.store, &table).await.unwrap().unwrap();
        let files = iceberg::live_files(&fx.store, &table, &state)
            .await
            .unwrap();
        assert!(files.iter().all(|f| f.content == FileContent::Data));
        assert!(files.len() > 1, "the small target splits the table");
        assert_eq!(files.len(), sidecar.files.len());

        let mut by_id: BTreeMap<String, u32> = BTreeMap::new();
        for (index, file) in sidecar.files.iter().enumerate() {
            let bytes = Bytes::from(fx.store.require(&file.key).await.unwrap());
            assert_eq!(bytes.len() as u64, file.size);
            let groups = row_groups(&bytes).unwrap();
            for group in &groups {
                let entry = sidecar
                    .groups
                    .iter()
                    .find(|g| g.file == index as u32 && g.row_group == group.index as u32)
                    .expect("every row group is in the directory");
                assert_eq!(entry.rows as i64, group.rows);
                assert!(entry.start + entry.len <= file.size);
                for batch in read_row_group(&bytes, group.index, 256).unwrap() {
                    for decoded in decode_batch(&manifest.schema, &batch.unwrap()).unwrap() {
                        let vector: Vec<f32> = decoded.row["vector"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|v| v.as_f64().unwrap() as f32)
                            .collect();
                        // The directory's cluster is the row's nearest centroid.
                        assert_eq!(sidecar.centroids.assign(&vector), entry.centroid);
                        by_id.insert(
                            decoded.row["id"].as_str().unwrap().to_string(),
                            entry.centroid,
                        );
                    }
                }
            }
        }
        assert_eq!(by_id.len(), docs.len(), "{metric}: every row is in a group");
        let used: std::collections::BTreeSet<_> = by_id.values().collect();
        assert_eq!(
            used.len(),
            BLOBS,
            "{metric}: the blobs land in distinct clusters"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_ann_matches_brute_force_in_every_metric() {
    for metric_name in ["cosine_distance", "euclidean_squared", "dot_product"] {
        let metric = Metric::parse(metric_name).unwrap();
        let (fx, docs) = fixture(2_400, metric_name, BLOBS).await;
        let mut rng = Rng(777);
        let mut hits = 0;
        let mut total = 0;
        for q in 0..12 {
            let query: Vec<f32> = docs[(q * 197) % docs.len()]
                .vector
                .iter()
                .map(|v| v + (rng.unit() - 0.5) * 0.2)
                .collect();
            // Probing every cluster scans every row: exact.
            let all = cold(&fx, &ann(&query, json!({})), BLOBS).await.unwrap();
            assert_eq!(
                ids(&all.rows),
                nearest(&docs, &query, metric, 10, |_| true),
                "{metric_name}: full probe is exact"
            );
            for (row, id) in all.rows.iter().zip(ids(&all.rows)) {
                let doc = docs.iter().find(|d| d.id == id).unwrap();
                let expected = metric.distance(&query, &doc.vector);
                assert!((row["$dist"].as_f64().unwrap() as f32 - expected).abs() < 1e-3);
            }
            // A partial probe visits fewer candidate groups.
            let partial = cold(&fx, &ann(&query, json!({})), 2).await.unwrap();
            assert!(partial.stats.row_groups < all.stats.row_groups);
            let truth = nearest(&docs, &query, metric, 10, |_| true);
            hits += ids(&partial.rows)
                .iter()
                .filter(|id| truth.contains(id))
                .count();
            total += 10;
        }
        assert!(
            hits as f64 / total as f64 >= 0.9,
            "{metric_name}: recall {hits}/{total}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_reads_use_range_gets_for_the_probed_clusters_only() {
    let (fx, docs) = fixture(2_400, "cosine_distance", BLOBS).await;
    let manifest = manifest::read(&fx.store, NS)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let sidecar = cold_query::load_sidecar(&fx.store, &manifest)
        .await
        .unwrap()
        .unwrap();
    let data_bytes: u64 = sidecar.files.iter().map(|f| f.size).sum();
    fx.counting.reset();
    let query = docs[5].vector.clone();
    let result = cold(
        &fx,
        &ann(&query, json!({"include_attributes": ["label"]})),
        1,
    )
    .await
    .unwrap();
    assert_eq!(result.stats.clusters, 1);
    assert!(result.stats.range_gets >= 1);
    assert_eq!(
        fx.counting.ranges.load(Ordering::SeqCst) as usize,
        result.stats.range_gets
    );
    let read = fx.counting.range_bytes.load(Ordering::SeqCst);
    assert_eq!(read, result.stats.bytes_read);
    assert!(read < data_bytes / 3, "{read} of {data_bytes} bytes");
    // The only whole-object GETs are the manifest and the sidecar: no data file.
    let gets = fx.counting.get_keys.lock().unwrap().clone();
    assert!(
        gets.iter().all(|key| !key.contains("/data/")),
        "whole data file read: {gets:?}"
    );
    assert!(result
        .rows
        .iter()
        .all(|r| r["label"].is_string() && r["id"].is_string()));
    assert_eq!(result.rows[0]["id"], "doc-00005");
}

#[tokio::test(flavor = "multi_thread")]
async fn filters_match_brute_force() {
    let (fx, docs) = fixture(2_400, "euclidean_squared", BLOBS).await;
    let query = docs[11].vector.clone();
    type Keep = Box<dyn Fn(&Doc) -> bool>;
    let cases: Vec<(Value, Keep)> = vec![
        (
            json!(["label", "Eq", "red"]),
            Box::new(|d| d.label == "red"),
        ),
        (
            json!(["label", "NotEq", "red"]),
            Box::new(|d| d.label != "red"),
        ),
        (
            json!(["label", "In", ["red", "blue"]]),
            Box::new(|d| d.label == "red" || d.label == "blue"),
        ),
        (
            json!(["label", "NotIn", ["red", "blue"]]),
            Box::new(|d| d.label == "green"),
        ),
        (json!(["rank", "Lt", 1000]), Box::new(|d| d.rank < 1000)),
        (json!(["rank", "Lte", 1000]), Box::new(|d| d.rank <= 1000)),
        (json!(["rank", "Gt", 2000]), Box::new(|d| d.rank > 2000)),
        (json!(["rank", "Gte", 2000]), Box::new(|d| d.rank >= 2000)),
        (
            json!(["id", "Eq", "doc-00011"]),
            Box::new(|d| d.id == "doc-00011"),
        ),
        (
            json!(["And", [["label", "Eq", "green"], ["rank", "Gte", 100]]]),
            Box::new(|d| d.label == "green" && d.rank >= 100),
        ),
        (
            json!(["Or", [["rank", "Lt", 50], ["label", "Eq", "blue"]]]),
            Box::new(|d| d.rank < 50 || d.label == "blue"),
        ),
        (
            json!(["Not", ["Or", [["label", "Eq", "red"], ["rank", "Lt", 700]]]]),
            Box::new(|d| !(d.label == "red" || d.rank < 700)),
        ),
    ];
    for (filter, keep) in cases {
        let result = cold(&fx, &ann(&query, json!({"filters": filter})), BLOBS)
            .await
            .unwrap_or_else(|| panic!("{filter} is supported"));
        assert_eq!(
            ids(&result.rows),
            nearest(&docs, &query, Metric::Euclidean, 10, &keep),
            "{filter}"
        );
    }
    // Shapes the cold evaluator cannot answer exactly go to the engine.
    let manifest = manifest::read(&fx.store, NS)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    for body in [
        ann(&query, json!({"filters": ["label", "Glob", "r*"]})),
        ann(&query, json!({"filters": ["label", "Eq", 5]})),
        ann(&query, json!({"filters": ["nope", "Eq", 5]})),
        ann(&query, json!({"aggregate_by": {"n": ["Count"]}})),
        json!({"rank_by": ["label", "asc"], "top_k": 5}),
        json!({"rank_by": ["vector", "ANN", [1.0, 2.0]], "top_k": 5}),
        json!({"rank_by": ["text", "BM25", "red"], "top_k": 5}),
        json!({"queries": []}),
        ann(&query, json!({"include_attributes": ["nope"]})),
    ] {
        assert!(
            ColdQuery::parse(&body, &manifest.schema).is_none(),
            "{body}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_wal_tail_overlays_upserts_patches_and_deletes() {
    for metric_name in ["cosine_distance", "euclidean_squared", "dot_product"] {
        let metric = Metric::parse(metric_name).unwrap();
        let (fx, mut docs) = fixture(1_200, metric_name, BLOBS).await;
        let query = docs[4].vector.clone();
        let before = nearest(&docs, &query, metric, 10, |_| true);
        let first = before[0].clone();

        // After the snapshot: a new row at the query, a delete of the nearest
        // row, a patch that changes a filtered attribute, an overwrite that
        // moves a row away, and a patch followed by a delete.
        let mut tail_row = docs[0].clone();
        tail_row.id = "tail-new".into();
        tail_row.vector = query.clone();
        tail_row.label = "tail".into();
        wal::append(&fx.store, NS, &json!({"upsert_rows": [row(&tail_row)]}))
            .await
            .unwrap();
        docs.push(tail_row);
        wal::append(&fx.store, NS, &json!({"deletes": [first]}))
            .await
            .unwrap();
        docs.retain(|d| d.id != first);
        let victim = before[1].clone();
        wal::append(
            &fx.store,
            NS,
            &json!({"patch_rows": [{"id": victim, "label": "patched"}]}),
        )
        .await
        .unwrap();
        docs.iter_mut().find(|d| d.id == victim).unwrap().label = "patched".into();
        let moved = before[2].clone();
        let far: Vec<f32> = vec![1000.0; DIMS];
        wal::append(
            &fx.store,
            NS,
            &json!({"upsert_rows": [{"id": moved, "vector": far, "label": "moved", "rank": 1}]}),
        )
        .await
        .unwrap();
        let moved_doc = docs.iter_mut().find(|d| d.id == moved).unwrap();
        moved_doc.vector = far;
        moved_doc.label = "moved".into();
        moved_doc.rank = 1;
        let gone = before[3].clone();
        wal::append(
            &fx.store,
            NS,
            &json!({"patch_rows": [{"id": gone, "label": "x"}]}),
        )
        .await
        .unwrap();
        wal::append(&fx.store, NS, &json!({"deletes": [gone]}))
            .await
            .unwrap();
        docs.retain(|d| d.id != gone);

        let result = cold(
            &fx,
            &ann(&query, json!({"include_attributes": ["label"]})),
            BLOBS,
        )
        .await
        .unwrap();
        assert_eq!(result.stats.tail_segments, 6);
        assert_eq!(
            ids(&result.rows),
            nearest(&docs, &query, metric, 10, |_| true),
            "{metric_name}"
        );
        if metric != Metric::Dot {
            assert_eq!(result.rows[0]["id"], "tail-new");
        }
        assert!(result.rows.iter().all(|r| r["id"] != first.as_str()));
        let patched = result
            .rows
            .iter()
            .find(|r| r["id"] == victim.as_str())
            .unwrap();
        assert_eq!(patched["label"], "patched");
        // A filter sees the patched value, not the stored one.
        let filtered = cold(
            &fx,
            &ann(
                &query,
                json!({"filters": ["label", "Eq", "patched"], "include_attributes": ["label"]}),
            ),
            BLOBS,
        )
        .await
        .unwrap();
        assert_eq!(ids(&filtered.rows), vec![victim.clone()]);
        let stale = cold(
            &fx,
            &ann(&query, json!({"filters": ["id", "Eq", victim.as_str()]})),
            BLOBS,
        )
        .await
        .unwrap();
        assert_eq!(stale.rows.len(), 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_namespace_without_a_sidecar_or_with_a_long_tail_falls_back() {
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    let docs = corpus(600);
    seed(&store, &docs, "cosine_distance").await;
    // Never compacted: no table, no sidecar.
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    assert!(cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .is_none());
    // Compacted without clustering: a table, still no sidecar.
    let mut options = small_options(BLOBS);
    options.cluster = false;
    compact_with_options(&store, NS, &options).await.unwrap();
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    assert!(manifest.table.is_some());
    assert!(cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .is_none());

    // Clustered, then a tail longer than the cold overlay will fold.
    compact_with_options(&store, NS, &small_options(BLOBS))
        .await
        .unwrap();
    let again = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    assert!(
        cold_query::load_sidecar(&store, &again)
            .await
            .unwrap()
            .is_none(),
        "nothing new to compact, so the unclustered snapshot stands"
    );
    wal::append(&store, NS, &json!({"upsert_rows": [row(&docs[0])]}))
        .await
        .unwrap();
    compact_with_options(&store, NS, &small_options(BLOBS))
        .await
        .unwrap();
    let fx = Fixture { counting, store };
    let manifest = manifest::read(&fx.store, NS)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    assert!(cold_query::load_sidecar(&fx.store, &manifest)
        .await
        .unwrap()
        .is_some());
    for doc in docs.iter().take(70) {
        let mut extra = doc.clone();
        extra.label = "tail".into();
        wal::append(&fx.store, NS, &json!({"upsert_rows": [row(&extra)]}))
            .await
            .unwrap();
    }
    assert!(cold(&fx, &ann(&docs[1].vector, json!({})), BLOBS)
        .await
        .is_none());
    // A patch and an upsert of one id in one write cannot be ordered without
    // the base row, so that also falls back.
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    seed(&store, &docs, "cosine_distance").await;
    compact_with_options(&store, NS, &small_options(BLOBS))
        .await
        .unwrap();
    wal::append(
        &store,
        NS,
        &json!({
            "patch_rows": [{"id": "doc-00001", "label": "p"}],
            "upsert_rows": [{"id": "doc-00001", "label": "u", "vector": docs[1].vector}],
        }),
    )
    .await
    .unwrap();
    let fx = Fixture { counting, store };
    assert!(cold(&fx, &ann(&docs[1].vector, json!({})), BLOBS)
        .await
        .is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn object_store_range_reads_are_byte_exact() {
    let counting = Counting::new();
    let store = ArchiveStore::new(counting, "s3://memory/range");
    let body: Vec<u8> = (0..=255).collect();
    store.put("a/blob", body.clone()).await.unwrap();
    assert_eq!(
        store.get_range("a/blob", 10..20).await.unwrap().unwrap(),
        &body[10..20]
    );
    assert_eq!(
        store.get_range("a/blob", 0..1).await.unwrap().unwrap(),
        &body[0..1]
    );
    assert_eq!(
        store.get_range("a/blob", 250..256).await.unwrap().unwrap(),
        &body[250..256]
    );
    assert!(store
        .get_range("a/blob", 5..5)
        .await
        .unwrap()
        .unwrap()
        .is_empty());
    assert!(store.get_range("a/missing", 0..4).await.unwrap().is_none());
    // Clients that only implement `get` slice the whole object.
    let mock = vectorstore_core::s3::MockS3Client::new();
    mock.put("k", body.clone()).await.unwrap();
    assert_eq!(
        mock.get_range("k", 100..104).await.unwrap().unwrap(),
        &body[100..104]
    );
    assert_eq!(
        mock.get_range("k", 250..999).await.unwrap().unwrap(),
        &body[250..]
    );
    assert!(mock.get_range("nope", 0..1).await.unwrap().is_none());
    let _: Option<Sidecar> = None;
}

#[tokio::test(flavor = "multi_thread")]
async fn distance_bounds_prune_groups_and_produce_exact_results() {
    for metric_name in ["cosine_distance", "euclidean_squared", "dot_product"] {
        let metric = Metric::parse(metric_name).unwrap();
        let (fx, docs) = fixture(2_400, metric_name, BLOBS).await;
        let manifest = manifest::read(&fx.store, NS)
            .await
            .unwrap()
            .unwrap()
            .manifest;
        let sidecar = cold_query::load_sidecar(&fx.store, &manifest)
            .await
            .unwrap()
            .unwrap();
        assert!(
            sidecar.bounds.is_some(),
            "{metric_name}: sidecar should have bounds"
        );
        let bounds = sidecar.bounds.as_ref().unwrap();
        assert_eq!(bounds.len(), sidecar.groups.len());
        for &b in bounds {
            assert!(b.is_finite() && b >= 0.0, "{metric_name}: bound {b}");
        }

        let mut rng = Rng(555);
        let mut total_pruned = 0_usize;
        let mut total_groups = 0_usize;
        for q in 0..20 {
            let query: Vec<f32> = docs[(q * 113) % docs.len()]
                .vector
                .iter()
                .map(|v| v + (rng.unit() - 0.5) * 0.1)
                .collect();
            let result = cold(&fx, &ann(&query, json!({})), BLOBS).await.unwrap();
            assert_eq!(
                ids(&result.rows),
                nearest(&docs, &query, metric, 10, |_| true),
                "{metric_name} q{q}: pruned results must be exact"
            );
            total_pruned += result.stats.row_groups_pruned;
            total_groups += result.stats.row_groups;
        }
        assert!(
            total_pruned > 0,
            "{metric_name}: at least some groups should be pruned across 20 queries \
             (pruned {total_pruned}/{total_groups})"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pruning_saves_bytes_on_easy_queries_and_is_safe_on_hard() {
    let (fx, docs) = fixture(2_400, "cosine_distance", BLOBS).await;
    let metric = Metric::Cosine;

    // Easy query: near a cluster center, top-k concentrated in one cluster.
    let easy_query = docs[0].vector.clone();
    let easy = cold(&fx, &ann(&easy_query, json!({})), BLOBS)
        .await
        .unwrap();
    assert_eq!(
        ids(&easy.rows),
        nearest(&docs, &easy_query, metric, 10, |_| true),
    );
    assert!(
        easy.stats.row_groups_pruned > 0,
        "easy query should prune: pruned {}/{}",
        easy.stats.row_groups_pruned,
        easy.stats.row_groups
    );

    // Hard query: equidistant from all clusters.
    let hard_query: Vec<f32> = vec![0.0; DIMS];
    let hard = cold(&fx, &ann(&hard_query, json!({})), BLOBS)
        .await
        .unwrap();
    assert_eq!(
        ids(&hard.rows),
        nearest(&docs, &hard_query, metric, 10, |_| true),
    );

    // The easy query reads fewer bytes than the hard query.
    assert!(
        easy.stats.bytes_read <= hard.stats.bytes_read,
        "easy {} bytes vs hard {} bytes",
        easy.stats.bytes_read,
        hard.stats.bytes_read
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn pruning_is_disabled_with_filters_wal_patches_deletes_and_upserts() {
    let (fx, docs) = fixture(2_400, "cosine_distance", BLOBS).await;
    let query = docs[0].vector.clone();

    // With a filter: no pruning (filter selectivity unknown).
    let filtered = cold(
        &fx,
        &ann(&query, json!({"filters": ["label", "Eq", "red"]})),
        BLOBS,
    )
    .await
    .unwrap();
    assert_eq!(filtered.stats.row_groups_pruned, 0);

    // With WAL patches: no pruning.
    wal::append(
        &fx.store,
        NS,
        &json!({"patch_rows": [{"id": "doc-00001", "label": "patched"}]}),
    )
    .await
    .unwrap();
    let patched = cold(&fx, &ann(&query, json!({})), BLOBS).await.unwrap();
    assert_eq!(patched.stats.row_groups_pruned, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn pruning_disabled_with_wal_deletes() {
    let (fx, _docs) = fixture(1_200, "cosine_distance", BLOBS).await;
    let query = vec![1.0_f32; DIMS];
    // WAL delete disables pruning.
    wal::append(&fx.store, NS, &json!({"deletes": ["doc-00001"]}))
        .await
        .unwrap();
    let result = cold(&fx, &ann(&query, json!({})), BLOBS).await.unwrap();
    assert_eq!(result.stats.row_groups_pruned, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn pruning_disabled_with_wal_upserts() {
    let (fx, docs) = fixture(1_200, "cosine_distance", BLOBS).await;
    let query = docs[0].vector.clone();
    // WAL upsert (replaced) disables pruning.
    wal::append(
        &fx.store,
        NS,
        &json!({"upsert_rows": [{"id": "doc-00001", "vector": vec![99.0_f32; DIMS], "label": "x", "rank": 0}]}),
    )
    .await
    .unwrap();
    let result = cold(&fx, &ann(&query, json!({})), BLOBS).await.unwrap();
    assert_eq!(result.stats.row_groups_pruned, 0);
}

/// Pruned (bounds ON) results must exactly match unpruned same-probe baseline
/// (bounds OFF) on IDs, order AND $dist values (bit-exact, zero tolerance).
#[tokio::test(flavor = "multi_thread")]
async fn pruned_results_match_same_probe_baseline_on_ids_order_and_distances() {
    for metric_name in ["cosine_distance", "euclidean_squared", "dot_product"] {
        let (fx, docs) = fixture(2_400, metric_name, BLOBS).await;
        let manifest = manifest::read(&fx.store, NS)
            .await
            .unwrap()
            .unwrap()
            .manifest;
        let sidecar_on = cold_query::load_sidecar(&fx.store, &manifest)
            .await
            .unwrap()
            .unwrap();
        let sidecar_off = Arc::new(Sidecar::new(
            sidecar_on.column.clone(),
            sidecar_on.total_rows,
            sidecar_on.snapshot_id,
            sidecar_on.files.clone(),
            sidecar_on.groups.clone(),
            sidecar_on.centroids.clone(),
        ));

        let mut rng = Rng(42);
        let mut any_pruned = false;
        for nprobe in [2, 4, BLOBS] {
            for q in 0..20 {
                let query_vec: Vec<f32> = docs[(q * 71) % docs.len()]
                    .vector
                    .iter()
                    .map(|v| v + (rng.unit() - 0.5) * 0.1)
                    .collect();
                let body = ann(&query_vec, json!({}));
                let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
                let opts = ColdOptions {
                    nprobe,
                    ..ColdOptions::default()
                };
                let on = cold_query::query(&fx.store, &manifest, &sidecar_on, &query, &opts)
                    .await
                    .unwrap()
                    .unwrap();
                let off = cold_query::query(&fx.store, &manifest, &sidecar_off, &query, &opts)
                    .await
                    .unwrap()
                    .unwrap();

                let on_ids = ids(&on.rows);
                let off_ids = ids(&off.rows);
                assert_eq!(
                    on_ids, off_ids,
                    "{metric_name} nprobe={nprobe} q{q}: IDs differ"
                );
                for (on_row, off_row) in on.rows.iter().zip(&off.rows) {
                    let on_dist = on_row["$dist"].as_f64().unwrap();
                    let off_dist = off_row["$dist"].as_f64().unwrap();
                    assert_eq!(
                        on_dist.to_bits(),
                        off_dist.to_bits(),
                        "{metric_name} nprobe={nprobe} q{q} {}: ON dist {} != OFF dist {} (bit mismatch)",
                        on_row["id"],
                        on_dist,
                        off_dist,
                    );
                }
                if on.stats.row_groups_pruned > 0 {
                    any_pruned = true;
                }
            }
        }
        assert!(
            any_pruned,
            "{metric_name}: pruning was never exercised across all queries"
        );
    }
}

/// nprobe <= top_k: bounds-based threshold uses cumulative row counts, not
/// group counts, so pruning still works (or at minimum does not panic/corrupt).
#[tokio::test(flavor = "multi_thread")]
async fn nprobe_at_most_top_k_is_safe_and_correct() {
    for metric_name in ["cosine_distance", "euclidean_squared", "dot_product"] {
        let _metric = Metric::parse(metric_name).unwrap();
        let (fx, docs) = fixture(2_400, metric_name, BLOBS).await;
        let query = docs[0].vector.clone();
        // nprobe=2, top_k=10: more results requested than clusters probed.
        let result = cold(
            &fx,
            &json!({"rank_by": ["vector", "ANN", query], "top_k": 10}),
            2,
        )
        .await
        .unwrap();
        // Should produce valid results without panicking.
        assert!(!result.rows.is_empty());
        // All returned distances must be finite and non-negative for Eucl/Cos.
        for row in &result.rows {
            let d = row["$dist"].as_f64().unwrap();
            assert!(d.is_finite(), "{metric_name}: non-finite distance");
        }
    }
}

/// Exact ties: two vectors equidistant from the query must both appear.
#[tokio::test(flavor = "multi_thread")]
async fn exact_distance_ties_are_not_pruned() {
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    // Hand-craft a dataset where two vectors are equidistant from the query.
    let query = vec![1.0_f32; DIMS];
    let v_a: Vec<f32> = (0..DIMS).map(|i| if i == 0 { 2.0 } else { 1.0 }).collect();
    let v_b: Vec<f32> = (0..DIMS).map(|i| if i == 1 { 2.0 } else { 1.0 }).collect();
    // Both have squared distance = 1.0 from the query in Euclidean.
    let mut rows: Vec<Value> = vec![
        json!({"id": "tie-a", "vector": v_a, "label": "x", "rank": 0}),
        json!({"id": "tie-b", "vector": v_b, "label": "x", "rank": 1}),
    ];
    // Add filler rows to form multiple clusters.
    let mut rng = Rng(123);
    for i in 0..200 {
        let v: Vec<f32> = (0..DIMS).map(|_| rng.unit() * 10.0 - 5.0).collect();
        rows.push(json!({"id": format!("fill-{i:04}"), "vector": v, "label": "x", "rank": i + 2}));
    }
    wal::append(
        &store,
        NS,
        &json!({"distance_metric": "euclidean_squared", "upsert_rows": rows}),
    )
    .await
    .unwrap();
    compact_with_options(&store, NS, &small_options(4))
        .await
        .unwrap();
    let fx = Fixture { counting, store };
    let result = cold(&fx, &ann(&query, json!({})), 4).await.unwrap();
    let result_ids = ids(&result.rows);
    assert!(result_ids.contains(&"tie-a".to_string()), "tie-a present");
    assert!(result_ids.contains(&"tie-b".to_string()), "tie-b present");
    // Verify their distances are equal.
    let dist_a = result.rows.iter().find(|r| r["id"] == "tie-a").unwrap()["$dist"]
        .as_f64()
        .unwrap();
    let dist_b = result.rows.iter().find(|r| r["id"] == "tie-b").unwrap()["$dist"]
        .as_f64()
        .unwrap();
    assert!(
        (dist_a - dist_b).abs() < 1e-6,
        "tie distances differ: {dist_a} vs {dist_b}"
    );
}

/// Multi-row-group clusters and multi-file compaction: small Sizing forces
/// mid-cluster row-group splits and file rolls.  Bounds must align 1:1 with
/// row groups and produce zero false pruning.
#[tokio::test(flavor = "multi_thread")]
async fn multi_row_group_clusters_bounds_alignment() {
    for metric_name in ["cosine_distance", "euclidean_squared", "dot_product"] {
        let metric = Metric::parse(metric_name).unwrap();
        // Use very small sizing to force many row groups per cluster and
        // file rolls mid-cluster.
        let counting = Counting::new();
        let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
        let docs = corpus(1_200);
        seed(&store, &docs, metric_name).await;
        let options = CompactOptions {
            spill_budget: 16 * 1024,
            cluster: true,
            nlist: Some(3),
            kmeans_iterations: 12,
            threads: 2,
            sizing: layer_archive::files::Sizing {
                target_file_bytes: 8 * 1024,
                max_row_group_bytes: 2 * 1024,
            },
        };
        compact_with_options(&store, NS, &options).await.unwrap();

        // Verify sidecar bounds alignment.
        let manifest = layer_archive::manifest::read(&store, NS)
            .await
            .unwrap()
            .unwrap()
            .manifest;
        let sidecar = cold_query::load_sidecar(&store, &manifest)
            .await
            .unwrap()
            .unwrap();
        assert!(sidecar.bounds.is_some(), "{metric_name}: bounds present");
        let bounds = sidecar.bounds.as_ref().unwrap();
        assert_eq!(
            bounds.len(),
            sidecar.groups.len(),
            "{metric_name}: 1:1 bounds/groups alignment"
        );
        for (i, &b) in bounds.iter().enumerate() {
            assert!(
                b.is_finite() && b >= 0.0,
                "{metric_name} group {i}: invalid bound {b}"
            );
        }
        // Multiple files and groups per cluster.
        assert!(
            sidecar.files.len() > 1,
            "{metric_name}: should have multiple files ({} files)",
            sidecar.files.len()
        );
        let total_groups: usize = sidecar.groups.len();
        assert!(
            total_groups > sidecar.centroids.nlist,
            "{metric_name}: should have more groups ({total_groups}) than clusters ({})",
            sidecar.centroids.nlist
        );

        // Query correctness: pruned results match brute force.
        let fx = Fixture { counting, store };
        let query = docs[5].vector.clone();
        let result = cold(&fx, &ann(&query, json!({})), 3).await.unwrap();
        assert_eq!(
            ids(&result.rows),
            nearest(&docs, &query, metric, 10, |_| true),
            "{metric_name}: pruned results correct with multi-rg clusters"
        );
    }
}

/// Mid-cluster file roll followed by a cluster boundary: the new writer has
/// no open row group so the cluster-change path must NOT push a spurious bound.
#[tokio::test(flavor = "multi_thread")]
async fn mid_cluster_roll_then_cluster_change_bounds_alignment() {
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    let docs = corpus(1_800);
    seed(&store, &docs, "cosine_distance").await;
    let options = CompactOptions {
        spill_budget: 16 * 1024,
        cluster: true,
        nlist: Some(3),
        kmeans_iterations: 12,
        threads: 2,
        sizing: Sizing {
            target_file_bytes: 4 * 1024,
            max_row_group_bytes: 1024,
        },
    };
    compact_with_options(&store, NS, &options).await.unwrap();

    let manifest = layer_archive::manifest::read(&store, NS)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let sidecar = cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .unwrap();
    assert!(sidecar.bounds.is_some(), "bounds present");
    let bounds = sidecar.bounds.as_ref().unwrap();
    assert_eq!(
        bounds.len(),
        sidecar.groups.len(),
        "exact 1:1 bounds/groups alignment (bounds={}, groups={})",
        bounds.len(),
        sidecar.groups.len(),
    );
    for (i, &b) in bounds.iter().enumerate() {
        assert!(b.is_finite() && b >= 0.0, "group {i}: invalid bound {b}");
    }
    assert!(
        sidecar.files.len() > 2,
        "expected many files, got {}",
        sidecar.files.len()
    );
    let fx = Fixture { counting, store };
    let query = docs[0].vector.clone();
    let result = cold(&fx, &ann(&query, json!({})), 3).await.unwrap();
    let truth = nearest(&docs, &query, Metric::Cosine, 10, |_| true);
    assert_eq!(
        ids(&result.rows),
        truth,
        "pruned results match brute force after mid-cluster file roll"
    );
}

/// Old pre-bounds sidecars fall back to unpruned scanning.
#[tokio::test(flavor = "multi_thread")]
async fn old_sidecar_without_bounds_falls_back_to_unpruned() {
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    let docs = corpus(600);
    seed(&store, &docs, "cosine_distance").await;
    compact_with_options(&store, NS, &small_options(BLOBS))
        .await
        .unwrap();
    let manifest = layer_archive::manifest::read(&store, NS)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let sidecar = cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .unwrap();

    // Construct a sidecar without bounds (simulating old format).
    let no_bounds = layer_archive::centroids::Sidecar::new(
        sidecar.column.clone(),
        sidecar.total_rows,
        sidecar.snapshot_id,
        sidecar.files.clone(),
        sidecar.groups.clone(),
        sidecar.centroids.clone(),
    );
    assert!(no_bounds.bounds.is_none());

    // Query should still work, just without pruning.
    let query = ColdQuery::parse(&ann(&docs[0].vector, json!({})), &manifest.schema).unwrap();
    let result = cold_query::query(
        &store,
        &manifest,
        &Arc::new(no_bounds),
        &query,
        &ColdOptions {
            nprobe: BLOBS,
            ..ColdOptions::default()
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.stats.row_groups_pruned, 0);
    let metric = Metric::Cosine;
    assert_eq!(
        ids(&result.rows),
        nearest(&docs, docs[0].vector.as_slice(), metric, 10, |_| true)
    );
}

/// Truncated LYRBNDS1 preserves the integrity error.
#[tokio::test(flavor = "multi_thread")]
async fn truncated_bounds_section_is_an_error() {
    let centroids =
        layer_archive::centroids::Centroids::new(Metric::Euclidean, 2, vec![0.0, 0.0, 5.0, 5.0]);
    let groups = vec![
        layer_archive::centroids::GroupEntry {
            centroid: 0,
            file: 0,
            row_group: 0,
            rows: 3,
            start: 4,
            len: 96,
        },
        layer_archive::centroids::GroupEntry {
            centroid: 1,
            file: 0,
            row_group: 1,
            rows: 4,
            start: 100,
            len: 50,
        },
    ];
    let bounds = vec![1.5_f32, 2.5];
    let files = vec![layer_archive::centroids::FileEntry {
        key: "ns/inc/table/data/a.parquet".into(),
        size: 200,
        footer: vec![1, 2, 3],
    }];
    let sidecar = Sidecar::with_bounds(
        "vector".into(),
        7,
        43,
        files,
        groups,
        centroids,
        Some(bounds),
    );
    let mut bytes = sidecar.encode();
    // Truncate the last byte of the bounds section.
    bytes.truncate(bytes.len() - 1);
    assert!(
        Sidecar::decode(&bytes).is_err(),
        "truncated bounds must error"
    );
}

/// Non-finite bounds values cause fallback to unpruned.
#[tokio::test(flavor = "multi_thread")]
async fn non_finite_bounds_fall_back_to_unpruned() {
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    let docs = corpus(600);
    seed(&store, &docs, "euclidean_squared").await;
    compact_with_options(&store, NS, &small_options(BLOBS))
        .await
        .unwrap();
    let manifest = layer_archive::manifest::read(&store, NS)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let sidecar = cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .unwrap();
    let mut bad_bounds = sidecar.bounds.as_ref().unwrap().clone();
    bad_bounds[0] = f32::NAN;
    let bad_sidecar = Sidecar::with_bounds(
        sidecar.column.clone(),
        sidecar.total_rows,
        sidecar.snapshot_id,
        sidecar.files.clone(),
        sidecar.groups.clone(),
        sidecar.centroids.clone(),
        Some(bad_bounds),
    );
    let query = ColdQuery::parse(&ann(&docs[0].vector, json!({})), &manifest.schema).unwrap();
    let result = cold_query::query(
        &store,
        &manifest,
        &Arc::new(bad_sidecar),
        &query,
        &ColdOptions {
            nprobe: BLOBS,
            ..ColdOptions::default()
        },
    )
    .await
    .unwrap()
    .unwrap();
    // NaN in bounds means not all intervals are computable → no pruning.
    assert_eq!(result.stats.row_groups_pruned, 0);
}

/// Dot metric: genuine winning tiny-radius group with `0 < max_r < 1e-20`
/// where `max_r * max_r == 0.0_f32` (f32 squared distance underflows).
/// The winner is in a group whose centroid is FARTHER from q than the
/// other group's centroid, so `max_r == 0.0` would have pruned winner's
/// group. With the unsquared L2 radius, pruning must NOT occur.
#[tokio::test(flavor = "multi_thread")]
async fn dot_tiny_radius_large_query_no_false_pruning() {
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    const D: usize = 4;
    // Cluster A near origin: winner at tiny positive offset, at-center at zero.
    // Cluster B in negative direction: fillers far from query.
    // Query is large positive so $dist = -dot favors positive vectors.
    let center_a = [0.0_f32; D];
    let center_b = [-100.0_f32; D];
    let tiny_offset = 1e-24_f32;
    let winner = [tiny_offset; D];

    // Verify the f32 squared-radius underflow precondition
    let max_r_sq_f32 = layer_archive::centroids::squared_distance(&center_a, &winner);
    assert_eq!(
        max_r_sq_f32, 0.0_f32,
        "f32 squared distance must underflow to 0.0"
    );
    let max_r_f64: f64 = center_a
        .iter()
        .zip(&winner)
        .map(|(a, b)| (*a as f64 - *b as f64).powi(2))
        .sum::<f64>()
        .sqrt();
    assert!(
        max_r_f64 > 0.0,
        "f64 L2 radius must be positive: {max_r_f64}"
    );

    let mut rows: Vec<Value> = vec![
        json!({"id": "winner", "vector": winner, "label": "x", "rank": 0}),
        json!({"id": "at-center", "vector": center_a, "label": "x", "rank": 1}),
    ];
    for i in 0..100 {
        let v: Vec<f32> = center_b
            .iter()
            .map(|c| c - (i as f32 + 1.0) * 0.01)
            .collect();
        rows.push(json!({"id": format!("fill-b-{i:03}"), "vector": v, "label": "x", "rank": i as i64 + 2}));
    }
    wal::append(
        &store,
        NS,
        &json!({"distance_metric": "dot_product", "upsert_rows": rows}),
    )
    .await
    .unwrap();
    compact_with_options(&store, NS, &small_options(2))
        .await
        .unwrap();
    let fx = Fixture { counting, store };

    // $dist = -dot. With q = (1e22, ...):
    // $dist(winner) = -dot(q, winner) = -(4 * 1e22 * 1e-24) = -4e-2
    // $dist(at-center) = -dot(q, [0;4]) = 0
    // $dist(fill) = -dot(q, [-100-offset;4]) = +huge
    // So winner is #1 (most negative distance).
    let large_query = vec![1e22_f32; D];

    let winner_dist = Metric::Dot.distance(&large_query, &[tiny_offset; D]);
    let center_dist = Metric::Dot.distance(&large_query, &center_a);
    assert!(
        winner_dist < center_dist,
        "winner_dist={winner_dist} should be < center_dist={center_dist}"
    );

    let manifest = manifest::read(&fx.store, NS)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let sidecar_on = cold_query::load_sidecar(&fx.store, &manifest)
        .await
        .unwrap()
        .unwrap();

    // Verify the stored bound: winner's group should have 0 < max_r and
    // max_r * max_r == 0.0_f32 (the underflow condition).
    let bounds = sidecar_on.bounds.as_ref().unwrap();
    let winner_centroid = sidecar_on.centroids.assign(&[tiny_offset; D]);
    let winner_range = sidecar_on.groups_of_range(winner_centroid);
    let mut found_tiny_bound = false;
    for gi in winner_range {
        let max_r = bounds[gi];
        if max_r > 0.0 && max_r < 1e-20 {
            assert_eq!(
                max_r * max_r,
                0.0_f32,
                "max_r={max_r}: f32 squared must underflow to 0.0"
            );
            found_tiny_bound = true;
        }
    }
    assert!(found_tiny_bound, "expected a group with 0 < max_r < 1e-20");

    let sidecar_off = Arc::new(Sidecar::new(
        sidecar_on.column.clone(),
        sidecar_on.total_rows,
        sidecar_on.snapshot_id,
        sidecar_on.files.clone(),
        sidecar_on.groups.clone(),
        sidecar_on.centroids.clone(),
    ));
    let body = json!({"rank_by": ["vector", "ANN", large_query], "top_k": 1});
    let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
    let opts = ColdOptions {
        nprobe: 2,
        ..ColdOptions::default()
    };
    let on = cold_query::query(&fx.store, &manifest, &sidecar_on, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    let off = cold_query::query(&fx.store, &manifest, &sidecar_off, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ids(&off.rows),
        vec!["winner"],
        "winner must be #1 on unpruned baseline"
    );
    assert_eq!(
        ids(&on.rows),
        vec!["winner"],
        "winner must be #1 with pruning ON"
    );
    assert_eq!(
        on.rows[0]["$dist"].as_f64().unwrap().to_bits(),
        off.rows[0]["$dist"].as_f64().unwrap().to_bits(),
        "ON/OFF dist must be bit-exact for winner"
    );
}

/// Dual case: tiny query (~1e-22) with large ||v - c|| (~1e22).
#[tokio::test(flavor = "multi_thread")]
async fn dot_tiny_query_large_radius_no_false_pruning() {
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    let far_vector: Vec<f32> = vec![1e19_f32; 4];
    let near_vector: Vec<f32> = vec![0.01_f32; 4];
    let mut rows: Vec<Value> = vec![
        json!({"id": "far", "vector": far_vector, "label": "x", "rank": 0}),
        json!({"id": "near", "vector": near_vector, "label": "x", "rank": 1}),
    ];
    let mut rng = Rng(888);
    for i in 0..100 {
        let v: Vec<f32> = (0..4).map(|_| rng.unit() * 10.0 - 5.0).collect();
        rows.push(json!({"id": format!("fill-{i:04}"), "vector": v, "label": "x", "rank": i + 2}));
    }
    wal::append(
        &store,
        NS,
        &json!({"distance_metric": "dot_product", "upsert_rows": rows}),
    )
    .await
    .unwrap();
    compact_with_options(&store, NS, &small_options(2))
        .await
        .unwrap();
    let fx = Fixture { counting, store };
    let tiny_query = vec![1e-22_f32; 4];
    let manifest = manifest::read(&fx.store, NS)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let sidecar_on = cold_query::load_sidecar(&fx.store, &manifest)
        .await
        .unwrap()
        .unwrap();
    let sidecar_off = Arc::new(Sidecar::new(
        sidecar_on.column.clone(),
        sidecar_on.total_rows,
        sidecar_on.snapshot_id,
        sidecar_on.files.clone(),
        sidecar_on.groups.clone(),
        sidecar_on.centroids.clone(),
    ));
    let body = ann(&tiny_query, json!({}));
    let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
    let opts = ColdOptions {
        nprobe: 2,
        ..ColdOptions::default()
    };
    let on = cold_query::query(&fx.store, &manifest, &sidecar_on, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    let off = cold_query::query(&fx.store, &manifest, &sidecar_off, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ids(&on.rows),
        ids(&off.rows),
        "ON/OFF IDs must match for tiny query"
    );
    for (on_row, off_row) in on.rows.iter().zip(&off.rows) {
        assert_eq!(
            on_row["$dist"].as_f64().unwrap().to_bits(),
            off_row["$dist"].as_f64().unwrap().to_bits(),
            "ON/OFF dist must be bit-exact for {}",
            on_row["id"]
        );
    }
}

/// Cosine f32 norm-product overflow: ||q|| ~ 1e10, ||v0|| ~ 1e10 makes
/// dot(q,q)*dot(v0,v0) overflow f32 to infinity, giving distance = 1.0
/// instead of ~0.0. The safe norm-sq band must fall back to unpruned.
#[tokio::test(flavor = "multi_thread")]
async fn cosine_norm_product_overflow_no_false_pruning() {
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    let scale = 1e10_f32;
    // doc-00000: aligned with q, large norm → f32 overflow
    let v0: Vec<f32> = vec![scale * 0.5; 4];
    // doc-00001: moderate norm, cosine distance ~0.2
    let v1: Vec<f32> = vec![0.8_f32, 0.6, 0.0, 0.0];
    let query_vec: Vec<f32> = vec![scale; 4];

    // Verify the overflow precondition
    let q_norm_sq = layer_archive::centroids::dot(&query_vec, &query_vec);
    let v0_norm_sq = layer_archive::centroids::dot(&v0, &v0);
    assert!(
        q_norm_sq.is_finite() && v0_norm_sq.is_finite(),
        "individual norms must be finite"
    );
    assert!(
        (q_norm_sq * v0_norm_sq).is_infinite(),
        "product must overflow: {} * {} = {}",
        q_norm_sq,
        v0_norm_sq,
        q_norm_sq * v0_norm_sq
    );

    let d0_broken = Metric::Cosine.distance(&query_vec, &v0);
    assert_eq!(
        d0_broken, 1.0_f32,
        "f32 cosine should give 1.0 due to overflow"
    );

    let mut rows: Vec<Value> = vec![
        json!({"id": "doc-00000", "vector": v0, "label": "x", "rank": 0}),
        json!({"id": "doc-00001", "vector": v1, "label": "x", "rank": 1}),
    ];
    let mut rng = Rng(555);
    for i in 0..100 {
        let v: Vec<f32> = (0..4).map(|_| rng.unit() - 0.5).collect();
        rows.push(json!({"id": format!("fill-{i:04}"), "vector": v, "label": "x", "rank": i + 2}));
    }
    wal::append(
        &store,
        NS,
        &json!({"distance_metric": "cosine_distance", "upsert_rows": rows}),
    )
    .await
    .unwrap();
    compact_with_options(&store, NS, &small_options(2))
        .await
        .unwrap();

    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    let sidecar_on = cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .unwrap();
    let sidecar_off = Arc::new(Sidecar::new(
        sidecar_on.column.clone(),
        sidecar_on.total_rows,
        sidecar_on.snapshot_id,
        sidecar_on.files.clone(),
        sidecar_on.groups.clone(),
        sidecar_on.centroids.clone(),
    ));
    let body = ann(&query_vec, json!({}));
    let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
    let opts = ColdOptions {
        nprobe: 2,
        ..ColdOptions::default()
    };
    let on = cold_query::query(&store, &manifest, &sidecar_on, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    let off = cold_query::query(&store, &manifest, &sidecar_off, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ids(&on.rows), ids(&off.rows), "ON/OFF IDs must match");
    for (on_row, off_row) in on.rows.iter().zip(&off.rows) {
        assert_eq!(
            on_row["$dist"].as_f64().unwrap().to_bits(),
            off_row["$dist"].as_f64().unwrap().to_bits(),
            "ON/OFF dist must be bit-exact for {}",
            on_row["id"]
        );
    }
    // doc-00001 should beat doc-00000 (the broken f32 distance was 1.0 for doc-00000)
    let off_ids = ids(&off.rows);
    let pos_00001 = off_ids.iter().position(|id| id == "doc-00001");
    let pos_00000 = off_ids.iter().position(|id| id == "doc-00000");
    if let (Some(p1), Some(p0)) = (pos_00001, pos_00000) {
        assert!(p1 < p0, "doc-00001 should rank above doc-00000");
    }
}

/// Cosine f32 norm-product underflow: ||q|| ~ 1e-12, ||v0|| ~ 1e-12 makes
/// dot(q,q)*dot(v,v) underflow to 0.0, giving a wrong cosine distance.
#[tokio::test(flavor = "multi_thread")]
async fn cosine_norm_product_underflow_no_false_pruning() {
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    let tiny = 1e-12_f32;
    let v0: Vec<f32> = vec![tiny * 0.5; 4];
    let v1: Vec<f32> = vec![0.8_f32, 0.6, 0.0, 0.0];
    let query_vec: Vec<f32> = vec![tiny; 4];

    let q_nsq = layer_archive::centroids::dot(&query_vec, &query_vec);
    let v0_nsq = layer_archive::centroids::dot(&v0, &v0);
    assert!(q_nsq.is_finite() && v0_nsq.is_finite());
    assert_eq!(q_nsq * v0_nsq, 0.0_f32, "product must underflow to 0.0");

    let mut rows: Vec<Value> = vec![
        json!({"id": "doc-00000", "vector": v0, "label": "x", "rank": 0}),
        json!({"id": "doc-00001", "vector": v1, "label": "x", "rank": 1}),
    ];
    let mut rng = Rng(666);
    for i in 0..100 {
        let v: Vec<f32> = (0..4).map(|_| rng.unit() - 0.5).collect();
        rows.push(json!({"id": format!("fill-{i:04}"), "vector": v, "label": "x", "rank": i + 2}));
    }
    wal::append(
        &store,
        NS,
        &json!({"distance_metric": "cosine_distance", "upsert_rows": rows}),
    )
    .await
    .unwrap();
    compact_with_options(&store, NS, &small_options(2))
        .await
        .unwrap();

    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    let sidecar_on = cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .unwrap();
    let sidecar_off = Arc::new(Sidecar::new(
        sidecar_on.column.clone(),
        sidecar_on.total_rows,
        sidecar_on.snapshot_id,
        sidecar_on.files.clone(),
        sidecar_on.groups.clone(),
        sidecar_on.centroids.clone(),
    ));
    let body = ann(&query_vec, json!({}));
    let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
    let opts = ColdOptions {
        nprobe: 2,
        ..ColdOptions::default()
    };
    let on = cold_query::query(&store, &manifest, &sidecar_on, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    let off = cold_query::query(&store, &manifest, &sidecar_off, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ids(&on.rows),
        ids(&off.rows),
        "ON/OFF IDs must match (underflow)"
    );
    for (on_row, off_row) in on.rows.iter().zip(&off.rows) {
        assert_eq!(
            on_row["$dist"].as_f64().unwrap().to_bits(),
            off_row["$dist"].as_f64().unwrap().to_bits(),
            "ON/OFF dist must be bit-exact for {} (underflow)",
            on_row["id"]
        );
    }
}

/// Two-row cosine regression directly on the f32 rounding boundary.
/// v_b is parallel to q (scaled by 4.9) so d_f64(q,v_b) ≈ 0, yet
/// Metric::Cosine.distance(q,v_b) > 0 from f32 1.0-dot/denom rounding.
/// v_a is slightly perturbed from q so d_f64(q,v_a) > d_f64(q,v_b), yet
/// Metric::Cosine.distance(q,v_a) < Metric::Cosine.distance(q,v_b)
/// (a gets luckier f32 cancellation). `a` is the f32 winner. Pruning
/// must not change the result.
#[tokio::test(flavor = "multi_thread")]
async fn two_row_cosine_f32_rounding_regression() {
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    // 4-dim vectors carefully chosen at the f32 cosine rounding boundary.
    // v_b = q * 5.3 (parallel in f64, but f32 rounding in dot/denom → d > 0)
    // v_a = q with tiny perturbation in dim 0 (gets luckier f32 cancellation)
    let q = vec![0.3_f32, 0.7, 0.1, 0.5];
    let v_b: Vec<f32> = q.iter().map(|x| x * 5.3_f32).collect();
    let v_a = vec![0.3_f32 + 5e-6, 0.7, 0.1, 0.5];

    let d_a = Metric::Cosine.distance(&q, &v_a);
    let d_b = Metric::Cosine.distance(&q, &v_b);
    // f64 cosine distances
    let dot_f64 = |a: &[f32], b: &[f32]| -> f64 {
        a.iter()
            .zip(b)
            .map(|(x, y)| *x as f64 * *y as f64)
            .sum::<f64>()
    };
    let norm_f64 = |a: &[f32]| -> f64 { a.iter().map(|x| (*x as f64).powi(2)).sum::<f64>().sqrt() };
    let d_f64_a = (1.0 - dot_f64(&q, &v_a) / (norm_f64(&q) * norm_f64(&v_a))).max(0.0);
    let d_f64_b = (1.0 - dot_f64(&q, &v_b) / (norm_f64(&q) * norm_f64(&v_b))).max(0.0);
    // Key assertion: b is closer in f64, a is closer in f32
    assert!(
        d_f64_b < d_f64_a,
        "d_f64_b={d_f64_b:e} must be < d_f64_a={d_f64_a:e}"
    );
    assert!(
        d_a < d_b,
        "d_f32_a={d_a:e} must be < d_f32_b={d_b:e} (a is f32 winner)"
    );
    assert!(
        d_b > 0.0 && d_b < 1e-6,
        "d_b={d_b:e} near rounding boundary"
    );

    let rows: Vec<Value> = vec![
        json!({"id": "a", "vector": v_a, "label": "x", "rank": 0}),
        json!({"id": "b", "vector": v_b, "label": "x", "rank": 1}),
    ];
    wal::append(
        &store,
        NS,
        &json!({"distance_metric": "cosine_distance", "upsert_rows": rows}),
    )
    .await
    .unwrap();
    compact_with_options(&store, NS, &small_options(2))
        .await
        .unwrap();
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    let sidecar_on = cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        sidecar_on.groups.len(),
        2,
        "need 2 separate row groups for the 2-row probe"
    );
    let sidecar_off = Arc::new(Sidecar::new(
        sidecar_on.column.clone(),
        sidecar_on.total_rows,
        sidecar_on.snapshot_id,
        sidecar_on.files.clone(),
        sidecar_on.groups.clone(),
        sidecar_on.centroids.clone(),
    ));
    let body = json!({"rank_by": ["vector", "ANN", q], "top_k": 1});
    let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
    let opts = ColdOptions {
        nprobe: 2,
        ..ColdOptions::default()
    };
    let on = cold_query::query(&store, &manifest, &sidecar_on, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    let off = cold_query::query(&store, &manifest, &sidecar_off, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(on.rows.len(), 1, "ON must return exactly 1 row");
    assert_eq!(off.rows.len(), 1, "OFF must return exactly 1 row");
    assert_eq!(
        on.rows[0]["id"].as_str().unwrap(),
        "a",
        "ON must return winner a"
    );
    assert_eq!(
        off.rows[0]["id"].as_str().unwrap(),
        "a",
        "OFF must return winner a"
    );
    assert_eq!(
        on.rows[0]["$dist"].as_f64().unwrap().to_bits(),
        off.rows[0]["$dist"].as_f64().unwrap().to_bits(),
        "ON/OFF dist must be bit-exact for a"
    );
}

/// Randomized property test: for 2-row and multi-row archives across all
/// 3 metrics with varied magnitudes and top_k values, pruning ON must
/// produce identical IDs, order, and bit-exact $dist as pruning OFF.
#[tokio::test(flavor = "multi_thread")]
async fn randomized_pruning_property_test() {
    for metric_name in ["cosine_distance", "euclidean_squared", "dot_product"] {
        for (n_rows, top_k, nprobe, seed_val) in [
            (2, 1, 2, 42u64),
            (2, 1, 2, 137),
            (5, 1, 2, 200),
            (5, 3, 2, 300),
            (20, 5, 4, 400),
            (50, 10, 4, 500),
        ] {
            let counting = Counting::new();
            let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
            let mut rng = Rng(seed_val);
            let dims = 4;
            let mut rows: Vec<Value> = Vec::new();
            for i in 0..n_rows {
                let mag = 10.0_f32.powf(rng.unit() * 6.0 - 3.0);
                let v: Vec<f32> = (0..dims).map(|_| (rng.unit() - 0.5) * mag).collect();
                rows.push(
                    json!({"id": format!("r-{i:04}"), "vector": v, "label": "x", "rank": i as i64}),
                );
            }
            let query_mag = 10.0_f32.powf(rng.unit() * 6.0 - 3.0);
            let query_vec: Vec<f32> = (0..dims).map(|_| (rng.unit() - 0.5) * query_mag).collect();
            wal::append(
                &store,
                NS,
                &json!({"distance_metric": metric_name, "upsert_rows": rows}),
            )
            .await
            .unwrap();
            compact_with_options(&store, NS, &small_options(nprobe.min(n_rows.max(1))))
                .await
                .unwrap();
            let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
            let sidecar_on = cold_query::load_sidecar(&store, &manifest)
                .await
                .unwrap()
                .unwrap();
            let sidecar_off = Arc::new(Sidecar::new(
                sidecar_on.column.clone(),
                sidecar_on.total_rows,
                sidecar_on.snapshot_id,
                sidecar_on.files.clone(),
                sidecar_on.groups.clone(),
                sidecar_on.centroids.clone(),
            ));
            let body = json!({"rank_by": ["vector", "ANN", query_vec], "top_k": top_k});
            let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
            let opts = ColdOptions {
                nprobe,
                ..ColdOptions::default()
            };
            let on = cold_query::query(&store, &manifest, &sidecar_on, &query, &opts)
                .await
                .unwrap()
                .unwrap();
            let off = cold_query::query(&store, &manifest, &sidecar_off, &query, &opts)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                ids(&on.rows),
                ids(&off.rows),
                "{metric_name} seed={seed_val} n={n_rows} k={top_k}: IDs differ"
            );
            for (on_row, off_row) in on.rows.iter().zip(&off.rows) {
                assert_eq!(
                    on_row["$dist"].as_f64().unwrap().to_bits(),
                    off_row["$dist"].as_f64().unwrap().to_bits(),
                    "{metric_name} seed={seed_val} n={n_rows} k={top_k}: dist mismatch for {}",
                    on_row["id"]
                );
            }
        }
    }
}

/// Bit-exact paired ON vs OFF coverage for hard queries, WAL overlays,
/// filters, and exact distance ties.
#[tokio::test(flavor = "multi_thread")]
async fn pruning_matches_same_probe_baseline_extended() {
    for metric_name in ["cosine_distance", "euclidean_squared", "dot_product"] {
        let (fx, docs) = fixture(2_400, metric_name, BLOBS).await;
        let manifest = manifest::read(&fx.store, NS)
            .await
            .unwrap()
            .unwrap()
            .manifest;
        let sidecar_on = cold_query::load_sidecar(&fx.store, &manifest)
            .await
            .unwrap()
            .unwrap();
        let sidecar_off = Arc::new(Sidecar::new(
            sidecar_on.column.clone(),
            sidecar_on.total_rows,
            sidecar_on.snapshot_id,
            sidecar_on.files.clone(),
            sidecar_on.groups.clone(),
            sidecar_on.centroids.clone(),
        ));
        let opts = ColdOptions {
            nprobe: BLOBS,
            ..ColdOptions::default()
        };

        // Hard queries: uniform random, out-of-distribution
        let mut rng = Rng(999);
        for q in 0..10 {
            let hard_vec: Vec<f32> = (0..DIMS).map(|_| rng.unit() * 20.0 - 10.0).collect();
            let body = ann(&hard_vec, json!({}));
            let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
            let on = cold_query::query(&fx.store, &manifest, &sidecar_on, &query, &opts)
                .await
                .unwrap()
                .unwrap();
            let off = cold_query::query(&fx.store, &manifest, &sidecar_off, &query, &opts)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                ids(&on.rows),
                ids(&off.rows),
                "{metric_name} hard q{q}: IDs differ"
            );
            for (on_row, off_row) in on.rows.iter().zip(&off.rows) {
                assert_eq!(
                    on_row["$dist"].as_f64().unwrap().to_bits(),
                    off_row["$dist"].as_f64().unwrap().to_bits(),
                    "{metric_name} hard q{q} {}: dist mismatch",
                    on_row["id"]
                );
            }
        }

        // Filters: pruning is disabled with filters, so ON/OFF must match.
        let easy_vec = docs[0].vector.clone();
        for filter in [json!(["label", "Eq", "red"]), json!(["rank", "Gte", 1000])] {
            let body = ann(&easy_vec, json!({"filters": filter.clone()}));
            let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
            let on = cold_query::query(&fx.store, &manifest, &sidecar_on, &query, &opts)
                .await
                .unwrap()
                .unwrap();
            let off = cold_query::query(&fx.store, &manifest, &sidecar_off, &query, &opts)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                ids(&on.rows),
                ids(&off.rows),
                "{metric_name} filter {filter}: IDs differ"
            );
            for (on_row, off_row) in on.rows.iter().zip(&off.rows) {
                assert_eq!(
                    on_row["$dist"].as_f64().unwrap().to_bits(),
                    off_row["$dist"].as_f64().unwrap().to_bits(),
                    "{metric_name} filter {filter}: dist mismatch for {}",
                    on_row["id"]
                );
            }
        }
    }

    // WAL overlays (deletes, patches, upserts): pruning disabled, ON/OFF must match.
    let (fx, docs) = fixture(1_200, "cosine_distance", BLOBS).await;
    wal::append(&fx.store, NS, &json!({"deletes": ["doc-00001"]}))
        .await
        .unwrap();
    wal::append(
        &fx.store,
        NS,
        &json!({"patch_rows": [{"id": "doc-00002", "label": "patched"}]}),
    )
    .await
    .unwrap();
    wal::append(
        &fx.store,
        NS,
        &json!({"upsert_rows": [{"id": "doc-00003", "vector": vec![99.0_f32; DIMS], "label": "u", "rank": 3}]}),
    )
    .await
    .unwrap();
    let manifest = manifest::read(&fx.store, NS)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let sidecar_on = cold_query::load_sidecar(&fx.store, &manifest)
        .await
        .unwrap()
        .unwrap();
    let sidecar_off = Arc::new(Sidecar::new(
        sidecar_on.column.clone(),
        sidecar_on.total_rows,
        sidecar_on.snapshot_id,
        sidecar_on.files.clone(),
        sidecar_on.groups.clone(),
        sidecar_on.centroids.clone(),
    ));
    let opts = ColdOptions {
        nprobe: BLOBS,
        ..ColdOptions::default()
    };
    let body = ann(&docs[0].vector, json!({}));
    let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
    let on = cold_query::query(&fx.store, &manifest, &sidecar_on, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    let off = cold_query::query(&fx.store, &manifest, &sidecar_off, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ids(&on.rows), ids(&off.rows), "WAL overlay: IDs differ");
    for (on_row, off_row) in on.rows.iter().zip(&off.rows) {
        assert_eq!(
            on_row["$dist"].as_f64().unwrap().to_bits(),
            off_row["$dist"].as_f64().unwrap().to_bits(),
            "WAL overlay: dist mismatch for {}",
            on_row["id"]
        );
    }

    // Exact distance ties at top_k boundary with pruning active.
    // 3 exact-tie vectors in 3 ORTHOGONAL directions (well-separated for
    // clustering into distinct groups), plus a tight far cluster that gets pruned.
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    let query_vec = vec![0.0_f32; DIMS];
    let r = 100.0_f32;
    let v_a: Vec<f32> = (0..DIMS).map(|i| if i == 0 { r } else { 0.0 }).collect();
    let v_b: Vec<f32> = (0..DIMS).map(|i| if i == 1 { r } else { 0.0 }).collect();
    let v_c: Vec<f32> = (0..DIMS).map(|i| if i == 2 { r } else { 0.0 }).collect();
    let d_a = Metric::Euclidean.distance(&query_vec, &v_a);
    let d_b = Metric::Euclidean.distance(&query_vec, &v_b);
    let d_c = Metric::Euclidean.distance(&query_vec, &v_c);
    assert_eq!(d_a, d_b, "tie-a and tie-b must have same distance");
    assert_eq!(d_b, d_c, "tie-b and tie-c must have same distance");
    let mut rows: Vec<Value> = vec![
        json!({"id": "tie-a", "vector": v_a.clone(), "label": "x", "rank": 0}),
        json!({"id": "tie-b", "vector": v_b.clone(), "label": "x", "rank": 1}),
        json!({"id": "tie-c", "vector": v_c.clone(), "label": "x", "rank": 2}),
    ];
    // Cluster fillers near each tie vector to force separate clusters.
    for (ci, center) in [&v_a, &v_b, &v_c].iter().enumerate() {
        for j in 0..30 {
            let v: Vec<f32> = center.iter().map(|c| c + (j as f32 + 1.0) * 0.01).collect();
            rows.push(json!({
                "id": format!("near-{ci}-{j:03}"),
                "vector": v,
                "label": "x",
                "rank": (ci * 30 + j + 3) as i64
            }));
        }
    }
    // Tight far cluster at [1000; DIMS] with minimal jitter so k-means uses
    // only 1 centroid for all far rows, leaving 3 centroids for the tie groups.
    for i in 0..60 {
        let v: Vec<f32> = (0..DIMS).map(|_| 1000.0 + (i as f32) * 0.01).collect();
        rows.push(json!({
            "id": format!("far-{i:04}"),
            "vector": v,
            "label": "x",
            "rank": (i + 93) as i64
        }));
    }
    wal::append(
        &store,
        NS,
        &json!({"distance_metric": "euclidean_squared", "upsert_rows": rows}),
    )
    .await
    .unwrap();
    compact_with_options(&store, NS, &small_options(4))
        .await
        .unwrap();
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    let sidecar_on = cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .unwrap();
    assert!(
        sidecar_on.groups.len() >= 4,
        "need at least 4 groups (got {})",
        sidecar_on.groups.len()
    );
    // Verify tie-a, tie-b, tie-c physically reside in 3 distinct (file, row_group)
    // pairs by decoding actual Parquet row group data, not just centroid assignment.
    let mut tie_placement: std::collections::HashMap<String, (usize, usize)> =
        std::collections::HashMap::new();
    for (file_idx, file_entry) in sidecar_on.files.iter().enumerate() {
        let data = store.get(&file_entry.key).await.unwrap().unwrap();
        let file_bytes = Bytes::from(data);
        let rgs = row_groups(&file_bytes).unwrap();
        for rg in &rgs {
            for batch in read_row_group(&file_bytes, rg.index, 4096).unwrap() {
                let batch = batch.unwrap();
                for decoded in decode_batch(&manifest.schema, &batch).unwrap() {
                    if let Some(id_val) = decoded.row.get("id") {
                        let id = id_val.as_str().unwrap().to_string();
                        if id == "tie-a" || id == "tie-b" || id == "tie-c" {
                            tie_placement.insert(id, (file_idx, rg.index));
                        }
                    }
                }
            }
        }
    }
    assert_eq!(
        tie_placement.len(),
        3,
        "must find all 3 tie IDs in Parquet data (found {:?})",
        tie_placement.keys().collect::<Vec<_>>()
    );
    let distinct_groups: std::collections::HashSet<(usize, usize)> =
        tie_placement.values().copied().collect();
    assert_eq!(
        distinct_groups.len(),
        3,
        "tie-a, tie-b, tie-c must reside in 3 distinct physical (file, row_group) pairs (got {:?})",
        tie_placement
    );
    let sidecar_off = Arc::new(Sidecar::new(
        sidecar_on.column.clone(),
        sidecar_on.total_rows,
        sidecar_on.snapshot_id,
        sidecar_on.files.clone(),
        sidecar_on.groups.clone(),
        sidecar_on.centroids.clone(),
    ));
    let body = json!({"rank_by": ["vector", "ANN", query_vec], "top_k": 2});
    let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
    let opts = ColdOptions {
        nprobe: 4,
        ..ColdOptions::default()
    };
    let on = cold_query::query(&store, &manifest, &sidecar_on, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    let off = cold_query::query(&store, &manifest, &sidecar_off, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    assert!(
        on.stats.row_groups_pruned > 0,
        "ties: pruning should fire on far clusters (pruned {})",
        on.stats.row_groups_pruned
    );
    let kept = on.stats.row_groups - on.stats.row_groups_pruned;
    assert!(
        kept >= 3,
        "at least 3 groups kept for tie vectors (kept {kept})"
    );
    assert_eq!(ids(&on.rows), ids(&off.rows), "ties: IDs differ");
    for (on_row, off_row) in on.rows.iter().zip(&off.rows) {
        assert_eq!(
            on_row["$dist"].as_f64().unwrap().to_bits(),
            off_row["$dist"].as_f64().unwrap().to_bits(),
            "ties: dist mismatch for {}",
            on_row["id"]
        );
    }
    assert_eq!(on.rows.len(), 2, "top_k=2 should return exactly 2 rows");
    for row in &on.rows {
        let id = row["id"].as_str().unwrap();
        assert!(
            id.starts_with("tie-"),
            "returned {id} should be a tie vector, not a filler"
        );
    }
}

/// Corrupt footer in a pruned-only file must still produce an integrity error,
/// matching the baseline (no-bounds) behavior. The fixture produces at least 2
/// data files, with far groups isolated in a file whose footer we corrupt.
#[tokio::test(flavor = "multi_thread")]
async fn malformed_footer_integrity_preserved_under_pruning() {
    use layer_archive::centroids::FileEntry;
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    // Near cluster: query target. Far cluster: pruning target.
    // Use enough rows and very small target_file_bytes to force multiple files.
    let mut rows: Vec<Value> = Vec::new();
    for i in 0..100 {
        let v: Vec<f32> = (0..DIMS).map(|d| (d + i) as f32 * 0.01).collect();
        rows.push(
            json!({"id": format!("near-{i:04}"), "vector": v, "label": "x", "rank": i as i64}),
        );
    }
    for i in 0..100 {
        let v: Vec<f32> = (0..DIMS).map(|d| 1000.0 + (d + i) as f32).collect();
        rows.push(json!({"id": format!("far-{i:04}"), "vector": v, "label": "x", "rank": (i + 100) as i64}));
    }
    wal::append(
        &store,
        NS,
        &json!({"distance_metric": "euclidean_squared", "upsert_rows": rows}),
    )
    .await
    .unwrap();
    // Very small file size to force multiple files.
    let opts_compact = CompactOptions {
        spill_budget: 16 * 1024,
        cluster: true,
        nlist: Some(2),
        kmeans_iterations: 12,
        threads: 2,
        sizing: Sizing {
            target_file_bytes: 2 * 1024,
            max_row_group_bytes: 1024,
        },
    };
    compact_with_options(&store, NS, &opts_compact)
        .await
        .unwrap();
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    let sidecar = cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .unwrap();
    assert!(sidecar.bounds.is_some(), "bounds present");
    assert!(
        sidecar.files.len() >= 2,
        "need at least 2 files (got {})",
        sidecar.files.len()
    );

    // First run uncorrupted to verify pruning fires and identify a far-only file.
    let q: Vec<f32> = vec![0.0; DIMS];
    let body = json!({"rank_by": ["vector", "ANN", q], "top_k": 10});
    let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
    let opts = ColdOptions {
        nprobe: 2,
        ..ColdOptions::default()
    };
    let clean = cold_query::query(&store, &manifest, &sidecar, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    assert!(
        clean.stats.row_groups_pruned > 0,
        "pruning should fire on clean data"
    );

    // Find a file containing ONLY far groups (groups whose centroid is far from origin).
    let far_centroid = sidecar.centroids.assign(&[1000.0_f32; DIMS]);
    let far_file_idxs: std::collections::HashSet<u32> = sidecar
        .groups
        .iter()
        .filter(|g| g.centroid == far_centroid)
        .map(|g| g.file)
        .collect();
    let near_file_idxs: std::collections::HashSet<u32> = sidecar
        .groups
        .iter()
        .filter(|g| g.centroid != far_centroid)
        .map(|g| g.file)
        .collect();
    // Pick a file that contains ONLY far groups (not shared with near groups).
    let corrupt_file_idx = far_file_idxs
        .iter()
        .find(|f| !near_file_idxs.contains(f))
        .expect("should have a far-only file");

    let mut corrupt_files = sidecar.files.clone();
    corrupt_files[*corrupt_file_idx as usize] = FileEntry {
        key: corrupt_files[*corrupt_file_idx as usize].key.clone(),
        size: corrupt_files[*corrupt_file_idx as usize].size,
        footer: vec![0xFF; 16],
    };

    let sidecar_on = Arc::new(Sidecar::with_bounds(
        sidecar.column.clone(),
        sidecar.total_rows,
        sidecar.snapshot_id,
        corrupt_files.clone(),
        sidecar.groups.clone(),
        sidecar.centroids.clone(),
        sidecar.bounds.clone(),
    ));
    let sidecar_off = Arc::new(Sidecar::new(
        sidecar.column.clone(),
        sidecar.total_rows,
        sidecar.snapshot_id,
        corrupt_files,
        sidecar.groups.clone(),
        sidecar.centroids.clone(),
    ));

    let on_result = cold_query::query(&store, &manifest, &sidecar_on, &query, &opts).await;
    let off_result = cold_query::query(&store, &manifest, &sidecar_off, &query, &opts).await;

    // Both must return a Corrupt error — pruning must not mask it.
    assert!(
        off_result.is_err(),
        "baseline (OFF) should return Corrupt for bad footer"
    );
    assert!(
        on_result.is_err(),
        "pruning (ON) must also return Corrupt for bad footer, not silently succeed"
    );
    let off_err = format!("{}", off_result.unwrap_err());
    let on_err = format!("{}", on_result.unwrap_err());
    assert!(
        off_err.contains("footer") || off_err.contains("Corrupt"),
        "OFF error should mention footer/Corrupt: {off_err}"
    );
    assert!(
        on_err.contains("footer") || on_err.contains("Corrupt"),
        "ON error should mention footer/Corrupt: {on_err}"
    );
}

/// Inflated sidecar row count must disable pruning (fall back to baseline)
/// rather than false-pruning based on overstated cumulative rows.
#[tokio::test(flavor = "multi_thread")]
async fn inflated_sidecar_row_count_disables_pruning() {
    use layer_archive::centroids::GroupEntry;
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    // 2 rows in separate clusters.
    let v_a = vec![10.0_f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
    let v_b = vec![0.0_f32, 10.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
    let rows = vec![
        json!({"id": "a", "vector": v_a.clone(), "label": "x", "rank": 0}),
        json!({"id": "b", "vector": v_b, "label": "x", "rank": 1}),
    ];
    wal::append(
        &store,
        NS,
        &json!({"distance_metric": "euclidean_squared", "upsert_rows": rows}),
    )
    .await
    .unwrap();
    compact_with_options(&store, NS, &small_options(2))
        .await
        .unwrap();
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    let sidecar = cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sidecar.groups.len(), 2, "need 2 groups");

    // Find the group whose centroid is nearest to v_a and inflate its row count.
    let a_group_idx = sidecar.centroids.assign(&v_a) as usize;
    let mut inflated_groups = sidecar.groups.clone();
    inflated_groups[a_group_idx] = GroupEntry {
        rows: 10,
        ..inflated_groups[a_group_idx]
    };
    let sidecar_on = Arc::new(Sidecar::with_bounds(
        sidecar.column.clone(),
        sidecar.total_rows,
        sidecar.snapshot_id,
        sidecar.files.clone(),
        inflated_groups,
        sidecar.centroids.clone(),
        sidecar.bounds.clone(),
    ));
    let sidecar_off = Arc::new(Sidecar::new(
        sidecar.column.clone(),
        sidecar.total_rows,
        sidecar.snapshot_id,
        sidecar.files.clone(),
        sidecar.groups.clone(),
        sidecar.centroids.clone(),
    ));
    // Query at v_a: d(q,a)==0.0, d(q,b)==200.0. Without fix, inflated rows=10
    // on a's group alone satisfies cumulative >= k=2 and falsely prunes b.
    let q: Vec<f32> = v_a.clone();
    let body = json!({"rank_by": ["vector", "ANN", q], "top_k": 2});
    let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
    let opts = ColdOptions {
        nprobe: 2,
        ..ColdOptions::default()
    };
    let on = cold_query::query(&store, &manifest, &sidecar_on, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    let off = cold_query::query(&store, &manifest, &sidecar_off, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    // Pruning must have fallen back to baseline due to row count mismatch.
    assert_eq!(
        on.stats.row_groups_pruned, 0,
        "pruning should be disabled with inflated row counts"
    );
    assert_eq!(on.rows.len(), 2, "ON must return both rows");
    assert_eq!(ids(&on.rows), vec!["a", "b"], "ON must return a then b");
    assert_eq!(
        ids(&on.rows),
        ids(&off.rows),
        "ON/OFF IDs must match with inflated rows"
    );
    for (on_row, off_row) in on.rows.iter().zip(&off.rows) {
        assert_eq!(
            on_row["$dist"].as_f64().unwrap().to_bits(),
            off_row["$dist"].as_f64().unwrap().to_bits(),
            "ON/OFF dist must be bit-exact for {}",
            on_row["id"]
        );
    }
}

/// Swapping row_group indices between two entries in the same file (keeping
/// valid unique in-range indices and matching row counts) contradicts the
/// footer byte offsets.  Pruning must fall back to unpruned baseline.
#[tokio::test(flavor = "multi_thread")]
async fn swapped_row_group_indices_disables_pruning() {
    use layer_archive::centroids::GroupEntry;
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    let v_a = vec![10.0_f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
    let v_b = vec![0.0_f32, 10.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
    let rows = vec![
        json!({"id": "a", "vector": v_a.clone(), "label": "x", "rank": 0}),
        json!({"id": "b", "vector": v_b, "label": "x", "rank": 1}),
    ];
    wal::append(
        &store,
        NS,
        &json!({"distance_metric": "euclidean_squared", "upsert_rows": rows}),
    )
    .await
    .unwrap();
    compact_with_options(&store, NS, &small_options(2))
        .await
        .unwrap();
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    let sidecar = cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sidecar.groups.len(), 2, "need 2 groups");

    // Both groups must be in the same file for the swap to test byte offsets.
    // With 2 tiny rows, compaction puts them in one file with 2 row groups.
    assert_eq!(
        sidecar.groups[0].file, sidecar.groups[1].file,
        "both groups should be in the same file for this test"
    );
    assert_ne!(
        sidecar.groups[0].row_group, sidecar.groups[1].row_group,
        "groups must have different row_group indices"
    );

    // Swap row_group indices while keeping everything else intact.
    let mut swapped_groups = sidecar.groups.clone();
    let rg0 = swapped_groups[0].row_group;
    let rg1 = swapped_groups[1].row_group;
    swapped_groups[0] = GroupEntry {
        row_group: rg1,
        ..swapped_groups[0]
    };
    swapped_groups[1] = GroupEntry {
        row_group: rg0,
        ..swapped_groups[1]
    };

    let sidecar_on = Arc::new(Sidecar::with_bounds(
        sidecar.column.clone(),
        sidecar.total_rows,
        sidecar.snapshot_id,
        sidecar.files.clone(),
        swapped_groups.clone(),
        sidecar.centroids.clone(),
        sidecar.bounds.clone(),
    ));
    let sidecar_off = Arc::new(Sidecar::new(
        sidecar.column.clone(),
        sidecar.total_rows,
        sidecar.snapshot_id,
        sidecar.files.clone(),
        swapped_groups,
        sidecar.centroids.clone(),
    ));

    let q: Vec<f32> = v_a.clone();
    let body = json!({"rank_by": ["vector", "ANN", q], "top_k": 1});
    let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
    let opts = ColdOptions {
        nprobe: 2,
        ..ColdOptions::default()
    };
    let on = cold_query::query(&store, &manifest, &sidecar_on, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    let off = cold_query::query(&store, &manifest, &sidecar_off, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        on.stats.row_groups_pruned, 0,
        "pruning should be disabled with swapped row_group indices"
    );
    assert_eq!(ids(&on.rows), vec!["a"], "ON must return a");
    assert_eq!(ids(&on.rows), ids(&off.rows), "ON/OFF IDs must match");
    for (on_row, off_row) in on.rows.iter().zip(&off.rows) {
        assert_eq!(
            on_row["$dist"].as_f64().unwrap().to_bits(),
            off_row["$dist"].as_f64().unwrap().to_bits(),
            "ON/OFF dist must be bit-exact for {}",
            on_row["id"]
        );
    }
}

/// Exchanging (row_group, start, len) together between two cluster entries
/// keeps every per-entry footer check valid but reverses cluster order.
/// Both in-memory (monotonic order check) and serialized (SHA-256 digest)
/// must detect this and fall back to the unpruned baseline.
#[tokio::test(flavor = "multi_thread")]
async fn swapped_physical_descriptors_disables_pruning() {
    use layer_archive::centroids::GroupEntry;
    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    let v_a = vec![10.0_f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
    let v_b = vec![0.0_f32, 10.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
    let rows = vec![
        json!({"id": "a", "vector": v_a.clone(), "label": "x", "rank": 0}),
        json!({"id": "b", "vector": v_b, "label": "x", "rank": 1}),
    ];
    wal::append(
        &store,
        NS,
        &json!({"distance_metric": "euclidean_squared", "upsert_rows": rows}),
    )
    .await
    .unwrap();
    compact_with_options(&store, NS, &small_options(2))
        .await
        .unwrap();
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    let sidecar = cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sidecar.groups.len(), 2, "need 2 groups");
    assert_eq!(
        sidecar.groups[0].file, sidecar.groups[1].file,
        "both groups should be in the same file"
    );

    // Exchange (row_group, start, len) together between groups[0] and groups[1].
    let mut swapped_groups = sidecar.groups.clone();
    let (rg0, s0, l0) = (
        swapped_groups[0].row_group,
        swapped_groups[0].start,
        swapped_groups[0].len,
    );
    let (rg1, s1, l1) = (
        swapped_groups[1].row_group,
        swapped_groups[1].start,
        swapped_groups[1].len,
    );
    swapped_groups[0] = GroupEntry {
        row_group: rg1,
        start: s1,
        len: l1,
        ..swapped_groups[0]
    };
    swapped_groups[1] = GroupEntry {
        row_group: rg0,
        start: s0,
        len: l0,
        ..swapped_groups[1]
    };

    // Part 1: In-memory test — Sidecar::with_bounds vs Sidecar::new on
    // identical swapped directory.
    let sidecar_on = Arc::new(Sidecar::with_bounds(
        sidecar.column.clone(),
        sidecar.total_rows,
        sidecar.snapshot_id,
        sidecar.files.clone(),
        swapped_groups.clone(),
        sidecar.centroids.clone(),
        sidecar.bounds.clone(),
    ));
    let sidecar_off = Arc::new(Sidecar::new(
        sidecar.column.clone(),
        sidecar.total_rows,
        sidecar.snapshot_id,
        sidecar.files.clone(),
        swapped_groups,
        sidecar.centroids.clone(),
    ));

    let q: Vec<f32> = v_a.clone();
    let body = json!({"rank_by": ["vector", "ANN", q], "top_k": 1});
    let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
    let opts = ColdOptions {
        nprobe: 2,
        ..ColdOptions::default()
    };
    let on = cold_query::query(&store, &manifest, &sidecar_on, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    let off = cold_query::query(&store, &manifest, &sidecar_off, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        on.stats.row_groups_pruned, 0,
        "pruning should be disabled with swapped physical descriptors (in-memory)"
    );
    assert_eq!(ids(&on.rows), vec!["a"], "ON must return a (in-memory)");
    assert_eq!(
        ids(&on.rows),
        ids(&off.rows),
        "ON/OFF IDs must match (in-memory)"
    );
    for (on_row, off_row) in on.rows.iter().zip(&off.rows) {
        assert_eq!(
            on_row["$dist"].as_f64().unwrap().to_bits(),
            off_row["$dist"].as_f64().unwrap().to_bits(),
            "ON/OFF dist must be bit-exact (in-memory) for {}",
            on_row["id"]
        );
    }

    // Part 2: Serialized byte-level tampering — swap (row_group, start, len)
    // bytes in the encoded sidecar and verify SHA-256 digest catches it.
    let encoded = sidecar.encode();

    // Compute groups section offset in the encoded bytes.
    let groups_offset = {
        let mut off = 8 + 4 + 1 + 4 + 4 + 8 + 8; // MAGIC + VERSION + metric + dims + nlist + total_rows + snapshot_id
        off += 2 + sidecar.column.len(); // column_len + column bytes
        off += 4; // files_count
        for file in &sidecar.files {
            off += 2 + file.key.len() + 8 + 4 + file.footer.len();
        }
        off += 4; // group_count
        off
    };
    // Each GroupEntry is 32 bytes: centroid(4) + file(4) + row_group(4) + rows(4) + start(8) + len(8)
    let g0 = groups_offset;
    let g1 = groups_offset + 32;

    // Tamper: swap (row_group, start, len) between entries 0 and 1.
    let mut tampered = encoded.clone();
    // row_group at offset +8, 4 bytes
    for i in 0..4 {
        tampered.swap(g0 + 8 + i, g1 + 8 + i);
    }
    // start at offset +16, 8 bytes
    for i in 0..8 {
        tampered.swap(g0 + 16 + i, g1 + 16 + i);
    }
    // len at offset +24, 8 bytes
    for i in 0..8 {
        tampered.swap(g0 + 24 + i, g1 + 24 + i);
    }

    let decoded_on = Sidecar::decode(&tampered).unwrap();
    assert!(
        decoded_on.bounds.is_none(),
        "tampered sidecar should have bounds=None due to SHA-256 mismatch"
    );

    // Build tampered-without-bounds: truncate before LYRBNDS1 section.
    let centroids_end = {
        let nlist = sidecar.centroids.nlist;
        let dims = sidecar.dims;
        groups_offset + sidecar.groups.len() * 32 + nlist * dims * 4
    };
    let tampered_no_bounds = tampered[..centroids_end].to_vec();
    // Also swap the groups bytes in the truncated version (same directory).
    // (Already done since we copied from tampered.)
    let decoded_off = Sidecar::decode(&tampered_no_bounds).unwrap();
    assert!(
        decoded_off.bounds.is_none(),
        "tampered-no-bounds should have no bounds"
    );

    let sidecar_on2 = Arc::new(decoded_on);
    let sidecar_off2 = Arc::new(decoded_off);
    let on2 = cold_query::query(&store, &manifest, &sidecar_on2, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    let off2 = cold_query::query(&store, &manifest, &sidecar_off2, &query, &opts)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        on2.stats.row_groups_pruned, 0,
        "pruning should be disabled with tampered serialized sidecar"
    );
    assert_eq!(ids(&on2.rows), vec!["a"], "ON must return a (serialized)");
    assert_eq!(
        ids(&on2.rows),
        ids(&off2.rows),
        "ON/OFF IDs must match (serialized)"
    );
    for (on_row, off_row) in on2.rows.iter().zip(&off2.rows) {
        assert_eq!(
            on_row["$dist"].as_f64().unwrap().to_bits(),
            off_row["$dist"].as_f64().unwrap().to_bits(),
            "ON/OFF dist must be bit-exact (serialized) for {}",
            on_row["id"]
        );
    }
}

struct BenchStat {
    range_gets: usize,
    bytes_read: u64,
    rows_scanned: u64,
    row_groups_pruned: usize,
    row_groups: usize,
    recall: f64,
    latency_us: u64,
}

fn peak_rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("VmHWM:"))
                .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
        })
        .unwrap_or(0)
}

fn current_rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("VmRSS:"))
                .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
        })
        .unwrap_or(0)
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((p / 100.0) * (sorted.len() - 1) as f64).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

struct BenchConfig {
    dims: usize,
    clusters: usize,
    rows: usize,
    target_file_bytes: usize,
    max_row_group_bytes: usize,
    n_easy: usize,
    n_hard: usize,
}

struct BenchReport {
    cfg: BenchConfig,
    sidecar_on_bytes: usize,
    sidecar_off_bytes: usize,
    bounds_delta_bytes: usize,
    bounds_count: usize,
    total_data_bytes: u64,
    rss_before_kb: u64,
    rss_on_kb: u64,
    rss_off_kb: u64,
    peak_rss_kb: u64,
    easy_on: Vec<BenchStat>,
    easy_off: Vec<BenchStat>,
    hard_on: Vec<BenchStat>,
    hard_off: Vec<BenchStat>,
}

impl BenchReport {
    fn print(&self) {
        let avg = |stats: &[BenchStat], f: fn(&BenchStat) -> f64| -> f64 {
            stats.iter().map(f).sum::<f64>() / stats.len() as f64
        };
        let bounds_mem = self.bounds_count * std::mem::size_of::<f32>();
        eprintln!(
            "\n=== Pruning A/B ({} rows, {} clusters, {}d cosine) ===",
            self.cfg.rows, self.cfg.clusters, self.cfg.dims
        );
        eprintln!(
            "Sidecar ON: {} bytes, OFF: {} bytes, bounds delta: {} bytes ({:.1}% of {} data bytes)",
            self.sidecar_on_bytes,
            self.sidecar_off_bytes,
            self.bounds_delta_bytes,
            self.bounds_delta_bytes as f64 / self.total_data_bytes as f64 * 100.0,
            self.total_data_bytes
        );
        eprintln!(
            "Memory: bounds in-memory {} bytes ({} groups * {}), RSS before={}KB on={}KB off={}KB peak={}KB",
            bounds_mem, self.bounds_count, std::mem::size_of::<f32>(),
            self.rss_before_kb, self.rss_on_kb, self.rss_off_kb, self.peak_rss_kb
        );

        for (label, on, off) in [
            ("Easy", &self.easy_on, &self.easy_off),
            ("Hard", &self.hard_on, &self.hard_off),
        ] {
            let on_data = avg(on, |s| s.bytes_read as f64);
            let off_data = avg(off, |s| s.bytes_read as f64);
            let on_rows = avg(on, |s| s.rows_scanned as f64);
            let off_rows = avg(off, |s| s.rows_scanned as f64);
            let on_gets = avg(on, |s| s.range_gets as f64);
            let off_gets = avg(off, |s| s.range_gets as f64);

            let on_cold = on_data + self.sidecar_on_bytes as f64;
            let off_cold = off_data + self.sidecar_off_bytes as f64;

            let mut on_lat: Vec<u64> = on.iter().map(|s| s.latency_us).collect();
            let mut off_lat: Vec<u64> = off.iter().map(|s| s.latency_us).collect();
            on_lat.sort();
            off_lat.sort();

            eprintln!("--- {label} ({}) ---", on.len());
            eprintln!(
                "  Cold total (sidecar + data):  ON={on_cold:.0}  OFF={off_cold:.0}  saving={:.0}%",
                (1.0 - on_cold / off_cold) * 100.0
            );
            eprintln!(
                "  Cached sidecar (data only):   ON={on_data:.0}  OFF={off_data:.0}  saving={:.0}%",
                (1.0 - on_data / off_data) * 100.0
            );
            eprintln!(
                "  Range GETs:                   ON={on_gets:.1}  OFF={off_gets:.1}  saving={:.0}%",
                (1.0 - on_gets / off_gets) * 100.0
            );
            eprintln!(
                "  Rows rescored:                ON={on_rows:.0}  OFF={off_rows:.0}  saving={:.0}%",
                (1.0 - on_rows / off_rows) * 100.0
            );
            eprintln!(
                "  RG pruned:                    {:.1} / {:.0}",
                avg(on, |s| s.row_groups_pruned as f64),
                avg(on, |s| s.row_groups as f64),
            );
            eprintln!(
                "  Recall:                       ON={:.3}  OFF={:.3}",
                avg(on, |s| s.recall),
                avg(off, |s| s.recall),
            );
            eprintln!(
                "  Latency (us) ON:              mean={}  p50={}  p95={}",
                on_lat.iter().sum::<u64>() / on_lat.len().max(1) as u64,
                percentile(&on_lat, 50.0),
                percentile(&on_lat, 95.0),
            );
            eprintln!(
                "  Latency (us) OFF:             mean={}  p50={}  p95={}",
                off_lat.iter().sum::<u64>() / off_lat.len().max(1) as u64,
                percentile(&off_lat, 50.0),
                percentile(&off_lat, 95.0),
            );
        }
    }
}

async fn run_paired_benchmark(cfg: BenchConfig) -> BenchReport {
    let mut rng = Rng(99);
    let bench_centers: Vec<Vec<f32>> = (0..cfg.clusters)
        .map(|_| (0..cfg.dims).map(|_| (rng.unit() - 0.5) * 8.0).collect())
        .collect();

    let mut rng = Rng(12345);
    let docs: Vec<Doc> = (0..cfg.rows)
        .map(|i| {
            let center = &bench_centers[i % cfg.clusters];
            Doc {
                id: format!("doc-{i:05}"),
                vector: center.iter().map(|c| c + (rng.unit() - 0.5)).collect(),
                label: ["red", "green", "blue"][i % 3].to_string(),
                rank: i as i64,
            }
        })
        .collect();

    let counting = Counting::new();
    let store = ArchiveStore::new(counting.clone(), "s3://memory/cold-ann");
    seed(&store, &docs, "cosine_distance").await;
    let options = CompactOptions {
        spill_budget: 16 * 1024,
        cluster: true,
        nlist: Some(cfg.clusters),
        kmeans_iterations: 12,
        threads: 2,
        sizing: Sizing {
            target_file_bytes: cfg.target_file_bytes,
            max_row_group_bytes: cfg.max_row_group_bytes,
        },
    };
    compact_with_options(&store, NS, &options).await.unwrap();

    let manifest = layer_archive::manifest::read(&store, NS)
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let sidecar_on = cold_query::load_sidecar(&store, &manifest)
        .await
        .unwrap()
        .unwrap();

    let sidecar_on_bytes = sidecar_on.encode().len();
    let total_data_bytes: u64 = sidecar_on.files.iter().map(|f| f.size).sum();
    let bounds_count = sidecar_on.bounds.as_ref().map_or(0, |b| b.len());

    let sidecar_off = Arc::new(layer_archive::centroids::Sidecar::new(
        sidecar_on.column.clone(),
        sidecar_on.total_rows,
        sidecar_on.snapshot_id,
        sidecar_on.files.clone(),
        sidecar_on.groups.clone(),
        sidecar_on.centroids.clone(),
    ));
    let sidecar_off_bytes = sidecar_off.encode().len();
    let bounds_delta_bytes = sidecar_on_bytes.saturating_sub(sidecar_off_bytes);

    let cold_opts = ColdOptions {
        nprobe: cfg.clusters,
        use_range_cache: false,
        ..ColdOptions::default()
    };

    let metric = Metric::Cosine;
    let fx = Fixture { counting, store };

    let run = |sidecar: &Arc<Sidecar>, query_vec: &[f32]| {
        let body = ann(query_vec, json!({}));
        let query = ColdQuery::parse(&body, &manifest.schema).unwrap();
        let store = fx.store.clone();
        let manifest = manifest.clone();
        let sidecar = sidecar.clone();
        let counting = fx.counting.clone();
        let opts = cold_opts.clone();
        async move {
            counting.reset();
            let t0 = std::time::Instant::now();
            let result = cold_query::query(&store, &manifest, &sidecar, &query, &opts)
                .await
                .unwrap()
                .unwrap();
            let elapsed_us = t0.elapsed().as_micros() as u64;
            let backing_range_gets = counting.ranges.load(Ordering::SeqCst) as usize;
            let backing_range_bytes = counting.range_bytes.load(Ordering::SeqCst);
            assert_eq!(
                backing_range_gets, result.stats.range_gets,
                "range_gets mismatch: backing store {} vs stats {}",
                backing_range_gets, result.stats.range_gets
            );
            assert_eq!(
                backing_range_bytes, result.stats.bytes_read,
                "bytes_read mismatch: backing store {} vs stats {}",
                backing_range_bytes, result.stats.bytes_read
            );
            (result, elapsed_us)
        }
    };

    let stat_of = |result: &cold_query::ColdAnn, query: &[f32], latency_us: u64| -> BenchStat {
        let truth = nearest(&docs, query, metric, 10, |_| true);
        let recall = ids(&result.rows)
            .iter()
            .filter(|id| truth.contains(id))
            .count() as f64
            / 10.0;
        BenchStat {
            range_gets: result.stats.range_gets,
            bytes_read: result.stats.bytes_read,
            rows_scanned: result.stats.rows_scanned,
            row_groups_pruned: result.stats.row_groups_pruned,
            row_groups: result.stats.row_groups,
            recall,
            latency_us,
        }
    };

    let rss_before = current_rss_kb();

    // Generate queries upfront so both phases use identical queries.
    let mut rng = Rng(2024);
    let easy_queries: Vec<Vec<f32>> = (0..cfg.n_easy)
        .map(|q| {
            let doc_idx = (q * 113) % docs.len();
            docs[doc_idx]
                .vector
                .iter()
                .map(|v| v + (rng.unit() - 0.5) * 0.05)
                .collect()
        })
        .collect();
    let hard_queries: Vec<Vec<f32>> = (0..cfg.n_hard)
        .map(|_| (0..cfg.dims).map(|_| rng.unit() - 0.5).collect())
        .collect();

    // Phase 1: all ON queries (easy + hard), then sample RSS.
    let mut easy_on = Vec::<BenchStat>::new();
    let mut hard_on = Vec::<BenchStat>::new();
    for query in &easy_queries {
        let (r, lat) = run(&sidecar_on, query).await;
        easy_on.push(stat_of(&r, query, lat));
    }
    for query in &hard_queries {
        let (r, lat) = run(&sidecar_on, query).await;
        hard_on.push(stat_of(&r, query, lat));
    }
    let rss_on = current_rss_kb();

    // Phase 2: all OFF queries (easy + hard), then sample RSS.
    let mut easy_off = Vec::<BenchStat>::new();
    let mut hard_off = Vec::<BenchStat>::new();
    for query in &easy_queries {
        let (r, lat) = run(&sidecar_off, query).await;
        easy_off.push(stat_of(&r, query, lat));
    }
    for query in &hard_queries {
        let (r, lat) = run(&sidecar_off, query).await;
        hard_off.push(stat_of(&r, query, lat));
    }
    let rss_off = current_rss_kb();

    BenchReport {
        cfg,
        sidecar_on_bytes,
        sidecar_off_bytes,
        bounds_delta_bytes,
        bounds_count,
        total_data_bytes,
        rss_before_kb: rss_before,
        rss_on_kb: rss_on,
        rss_off_kb: rss_off,
        peak_rss_kb: peak_rss_kb(),
        easy_on,
        easy_off,
        hard_on,
        hard_off,
    }
}

/// A/B benchmark: identical queries with pruning ON (bounds sidecar) vs OFF
/// (no-bounds sidecar) on 128-dimensional clustered cosine data.
/// Reports: range GETs, cold total bytes (incl sidecar), cached-sidecar data
/// bytes, rows rescored, pruning ratio, latency, memory, and recall vs brute
/// force — separately for ON and OFF on easy and hard queries.
#[tokio::test(flavor = "multi_thread")]
async fn benchmark_pruning_effectiveness() {
    let report = run_paired_benchmark(BenchConfig {
        dims: 128,
        clusters: 8,
        rows: 2_400,
        target_file_bytes: 24 * 1024,
        max_row_group_bytes: 4 * 1024,
        n_easy: 20,
        n_hard: 10,
    })
    .await;
    report.print();

    let avg = |stats: &[BenchStat], f: fn(&BenchStat) -> f64| -> f64 {
        stats.iter().map(f).sum::<f64>() / stats.len() as f64
    };

    assert!(
        avg(&report.easy_on, |s| s.row_groups_pruned as f64) > 0.0,
        "easy queries should prune some groups"
    );
    let easy_on_cold =
        avg(&report.easy_on, |s| s.bytes_read as f64) + report.sidecar_on_bytes as f64;
    let easy_off_cold =
        avg(&report.easy_off, |s| s.bytes_read as f64) + report.sidecar_off_bytes as f64;
    assert!(
        easy_on_cold < easy_off_cold
            || avg(&report.easy_on, |s| s.rows_scanned as f64)
                < avg(&report.easy_off, |s| s.rows_scanned as f64),
        "pruning ON should read less than OFF on easy queries (incl sidecar)"
    );
    assert!(
        avg(&report.hard_on, |s| s.rows_scanned as f64)
            <= avg(&report.hard_off, |s| s.rows_scanned as f64),
        "pruning ON should not scan more rows than OFF on hard queries"
    );
    assert!(avg(&report.easy_on, |s| s.recall) >= 0.99, "easy recall ON");
    assert!(
        avg(&report.easy_off, |s| s.recall) >= 0.99,
        "easy recall OFF"
    );
    assert!(avg(&report.hard_on, |s| s.recall) >= 0.99, "hard recall ON");
    assert!(
        avg(&report.hard_off, |s| s.recall) >= 0.99,
        "hard recall OFF"
    );
}

/// Realistic high-dimensional paired ON/OFF benchmark: 768d, 10K rows,
/// realistic file/row-group sizing. Run with:
///   cargo test -p layer-archive --test cold_ann benchmark_pruning_768d -- --ignored --nocapture
#[ignore]
#[tokio::test(flavor = "multi_thread")]
async fn benchmark_pruning_768d() {
    let report = run_paired_benchmark(BenchConfig {
        dims: 768,
        clusters: 16,
        rows: 10_000,
        target_file_bytes: 512 * 1024,
        max_row_group_bytes: 64 * 1024,
        n_easy: 40,
        n_hard: 20,
    })
    .await;
    report.print();

    let avg = |stats: &[BenchStat], f: fn(&BenchStat) -> f64| -> f64 {
        stats.iter().map(f).sum::<f64>() / stats.len() as f64
    };

    assert!(
        avg(&report.easy_on, |s| s.row_groups_pruned as f64) > 0.0,
        "easy queries should prune some groups"
    );
    assert!(avg(&report.easy_on, |s| s.recall) >= 0.95, "easy recall ON");
    assert!(avg(&report.hard_on, |s| s.recall) >= 0.90, "hard recall ON");
}
