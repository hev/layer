//! Opt-in replay of real MS MARCO queries over a synthetic, deterministic
//! corpus model, measuring cold BM25 object-store requests per query.
//!
//! The corpus text is not needed: every query term gets a posting list drawn
//! from a Zipf-like document-frequency model (calibrated to the Wave 13d layout
//! of 3,841 indexed terms at 10M documents), random document order, document
//! lengths with an exponential tail and BM25 term frequencies that grow with
//! length. Each query also plants a few "relevant" documents containing all of
//! its terms, so that top-k results have realistic term co-occurrence.
//!
//! LAYER_SYNTH_QUERIES=<jsonl of strings> LAYER_SYNTH_ROWS=10000000
//! LAYER_SYNTH_ORACLE=<number of queries checked against brute force>
use super::*;
use crate::bm25_sidecar::test_term_object_dense;
use crate::forward::{
    common_plan, encode_record, fixture, index_key, object_key, CommonBuilder, CommonTable,
    ForwardIndex, ForwardWriter,
};
use std::io::{BufRead, BufReader};
use std::sync::Mutex;

/// Counts live and peak heap bytes, so that the replay can report the peak
/// memory one query allocates (bodies fetched, postings decoded, candidates).
mod counting {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    pub static CURRENT: AtomicUsize = AtomicUsize::new(0);
    pub static PEAK: AtomicUsize = AtomicUsize::new(0);

    pub struct Counting;

    fn grow(bytes: usize) {
        let now = CURRENT.fetch_add(bytes, Relaxed) + bytes;
        PEAK.fetch_max(now, Relaxed);
    }

    // SAFETY: every method forwards to the system allocator unchanged.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let pointer = unsafe { System.alloc(layout) };
            if !pointer.is_null() {
                grow(layout.size());
            }
            pointer
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let pointer = unsafe { System.alloc_zeroed(layout) };
            if !pointer.is_null() {
                grow(layout.size());
            }
            pointer
        }

        unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
            unsafe { System.dealloc(pointer, layout) };
            CURRENT.fetch_sub(layout.size(), Relaxed);
        }

        unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            let moved = unsafe { System.realloc(pointer, layout, size) };
            if !moved.is_null() {
                if size >= layout.size() {
                    grow(size - layout.size());
                } else {
                    CURRENT.fetch_sub(layout.size() - size, Relaxed);
                }
            }
            moved
        }
    }
}

#[global_allocator]
static ALLOCATOR: counting::Counting = counting::Counting;

type Posting = (u32, u32, u16);

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn unit(x: u64) -> f64 {
    ((mix(x) >> 11) as f64 + 0.5) / (1u64 << 53) as f64
}

fn doc_len(doc: u32) -> u16 {
    (8.0 - 46.0 * unit(u64::from(doc) ^ 0x1234_5678_9ABC).ln()).min(400.0) as u16
}

#[derive(Default)]
struct Bench {
    objects: Arc<Mutex<HashMap<String, Arc<Vec<u8>>>>>,
    mock: MockS3Client,
    trace: Mutex<Vec<usize>>,
    /// Sleep 20 ms plus 10 ns per byte (100 MB/s) in every ranged read.
    simulate: bool,
}

impl Bench {
    /// A view of the same objects with its own request trace.
    fn view(&self) -> Self {
        Self {
            objects: self.objects.clone(),
            simulate: self.simulate,
            ..Self::default()
        }
    }
}

#[async_trait]
impl S3Client for Bench {
    async fn put(&self, key: &str, body: Vec<u8>) -> std::result::Result<(), S3Error> {
        self.objects
            .lock()
            .unwrap()
            .insert(key.to_owned(), Arc::new(body));
        Ok(())
    }
    async fn put_if_not_exists(
        &self,
        key: &str,
        body: Vec<u8>,
    ) -> std::result::Result<bool, S3Error> {
        self.put(key, body).await.map(|()| true)
    }
    async fn get(&self, key: &str) -> std::result::Result<Option<Vec<u8>>, S3Error> {
        Ok(self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .map(|object| object.to_vec()))
    }
    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
    ) -> std::result::Result<Option<Vec<u8>>, S3Error> {
        let Some(object) = self.objects.lock().unwrap().get(key).cloned() else {
            return Ok(None);
        };
        if key.contains("/fwd/") || range.end < object.len() as u64 {
            self.trace
                .lock()
                .unwrap()
                .push((range.end - range.start) as usize);
        }
        if self.simulate {
            tokio::time::sleep(std::time::Duration::from_micros(
                20_000 + (range.end - range.start).div_ceil(100),
            ))
            .await;
        }
        Ok(object
            .get(range.start as usize..range.end as usize)
            .map(<[u8]>::to_vec))
    }
    async fn list_keys(&self, _: &str) -> std::result::Result<Vec<String>, S3Error> {
        Ok(Vec::new())
    }
    async fn delete_key(&self, key: &str) -> std::result::Result<(), S3Error> {
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
}

#[async_trait]
impl WitnessObjectStore for Bench {
    async fn witness_get(&self, key: &str) -> std::result::Result<Option<WitnessObject>, S3Error> {
        self.mock.witness_get(key).await
    }
    async fn witness_cas(
        &self,
        key: &str,
        expected: Option<&str>,
        bytes: Vec<u8>,
    ) -> std::result::Result<bool, S3Error> {
        self.mock.witness_cas(key, expected, bytes).await
    }
}

struct Model {
    /// LAYER_SYNTH_TF scales how fast term frequencies grow with length. The
    /// default 1.0 gives the Wave 13d model, whose frequent terms repeat many
    /// times per document and so have flat impact distributions.
    tf_scale: f64,
    rows: u32,
    avg: f64,
    fractions: BTreeMap<String, f64>,
    planted: HashMap<String, Vec<(u32, u32)>>,
}

impl Model {
    fn postings(&self, word: &str) -> Vec<Posting> {
        let seed = word
            .bytes()
            .fold(0xCBF2_9CE4u64, |h, b| mix(h ^ u64::from(b)));
        let p = self.fractions[word].min(0.95);
        let step = (1.0 - p).ln();
        let mut random = Vec::new();
        let mut doc = -1i64;
        let mut n = 0u64;
        loop {
            n += 1;
            doc += 1 + (unit(seed ^ n).ln() / step).floor() as i64;
            if doc >= i64::from(self.rows) {
                break;
            }
            random.push(doc as u32);
        }
        let mut planted = self.planted.get(word).cloned().unwrap_or_default();
        planted.sort_unstable();
        let mut planted = planted.into_iter().peekable();
        let mut out = Vec::with_capacity(random.len() + 16);
        let push = |out: &mut Vec<Posting>, doc: u32, floor: u32, salt: u64| {
            let len = doc_len(doc);
            let lambda = f64::from(len) * p * 0.25 * self.tf_scale;
            let extra = (-unit(seed ^ (u64::from(doc) << 20) ^ salt).ln() * lambda) as u32;
            let tf = (1 + extra).max(floor).min(u32::from(len));
            out.push((doc, tf, len));
        };
        for doc in random {
            while let Some(&(candidate, floor)) = planted.peek().filter(|(d, _)| *d <= doc) {
                planted.next();
                if candidate < doc {
                    push(&mut out, candidate, floor, 7);
                }
            }
            if planted.peek().is_some_and(|(d, _)| *d == doc) {
                let (_, floor) = planted.next().unwrap();
                push(&mut out, doc, floor, 3);
            } else {
                push(&mut out, doc, 1, 3);
            }
        }
        for (doc, floor) in planted {
            if out.last().is_none_or(|last| last.0 < doc) {
                push(&mut out, doc, floor, 7);
            }
        }
        out.dedup_by_key(|p| p.0);
        out
    }
}

fn queries() -> Vec<String> {
    let path = std::env::var_os("LAYER_SYNTH_QUERIES").expect("set LAYER_SYNTH_QUERIES");
    BufReader::new(std::fs::File::open(path).unwrap())
        .lines()
        .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
        .collect()
}

fn percentile(samples: &mut [usize], p: usize) -> usize {
    samples.sort_unstable();
    samples[(p * samples.len()).div_ceil(100) - 1]
}

fn rss_mib(field: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix(field))
        .and_then(|rest| rest.split_whitespace().next()?.parse::<u64>().ok())
        .unwrap_or(0)
        / 1024
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "set LAYER_SYNTH_QUERIES to a JSONL file of query strings"]
async fn synthetic_msmarco_cold_bm25_replay() {
    let rows: u32 = std::env::var("LAYER_SYNTH_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000);
    let oracle: usize = std::env::var("LAYER_SYNTH_ORACLE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);
    let queries = queries();
    // LAYER_SYNTH_SAMPLE=10 replays every tenth query.
    let sample: usize = std::env::var("LAYER_SYNTH_SAMPLE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
        .max(1);
    let tokens: Vec<_> = queries
        .iter()
        .map(|query| frequencies(query).unwrap().0)
        .collect();
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for word in tokens.iter().flat_map(|t| t.keys()) {
        *counts.entry(word.as_str()).or_default() += 1;
    }
    let mut ranked: Vec<_> = counts.into_iter().collect();
    ranked.sort_unstable_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    let mut fractions = BTreeMap::new();
    for (rank, (word, _)) in ranked.iter().enumerate() {
        let mut p = 0.75 * ((rank + 1) as f64).powf(-0.65);
        if rank >= 500 {
            let seed = word.bytes().fold(77u64, |h, b| mix(h ^ u64::from(b)));
            p *= (-(50f64.ln()) * unit(seed)).exp();
        }
        fractions.insert((*word).to_owned(), p);
    }
    let mut planted: HashMap<String, Vec<(u32, u32)>> = HashMap::new();
    for (i, words) in tokens.iter().enumerate() {
        for j in 0..12u64 {
            let doc = (mix((i as u64) << 8 | j) % u64::from(rows)) as u32;
            for word in words.keys() {
                let floor = 1 + u32::from(mix(u64::from(doc) ^ i as u64) & 3 == 0);
                planted.entry(word.clone()).or_default().push((doc, floor));
            }
        }
    }
    let started = std::time::Instant::now();
    let avg = (0..rows).map(|d| f64::from(doc_len(d))).sum::<f64>() / f64::from(rows);
    let tf_scale = std::env::var("LAYER_SYNTH_TF")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1.0);
    let model = Arc::new(Model {
        tf_scale,
        rows,
        avg,
        fractions,
        planted,
    });
    let objects = Arc::new(Bench {
        simulate: std::env::var_os("LAYER_SYNTH_LATENCY").is_some(),
        ..Bench::default()
    });
    let store = ArchiveStore::new(objects.clone(), "s3://local/synthetic");
    let words: Vec<String> = model.fractions.keys().cloned().collect();
    // Term ids of the forward index, commonest term first, as the order of
    // first appearance in the compactor makes them.
    let vocabulary: Vec<String> = ranked.iter().map(|(word, _)| (*word).to_owned()).collect();
    let ids: HashMap<String, u32> = vocabulary
        .iter()
        .enumerate()
        .map(|(id, word)| (word.clone(), id as u32))
        .collect();
    let built: Vec<_> = std::thread::scope(|scope| {
        let handles: Vec<_> = words
            .chunks(words.len().div_ceil(28))
            .map(|chunk| {
                let model = model.clone();
                scope.spawn(move || {
                    chunk
                        .iter()
                        .map(|word| {
                            let postings = model.postings(word);
                            let (index, term) = test_term_object_dense(
                                word,
                                postings.iter().copied(),
                                model.avg,
                                None,
                            );
                            (word.clone(), index, term)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|handle| handle.join().unwrap())
            .collect()
    });
    let mut terms = HashMap::new();
    let mut total_bytes = 0usize;
    let mut indexed = 0;
    for (word, bytes, mut term) in built {
        if term.df == 0 {
            continue;
        }
        term.fwd = ids[&word];
        total_bytes += bytes.len();
        indexed += usize::from(term.skip_bytes > 0);
        let key = format!("synthetic/postings/{word}");
        store.put(&key, bytes).await.unwrap();
        terms.insert(word, (key, term));
    }
    eprintln!(
        "built {rows} rows avg_len {avg:.2}: {} terms ({indexed} with skip index), {} MiB postings in {:?}",
        terms.len(),
        total_bytes >> 20,
        started.elapsed()
    );
    let (forward, forward_bytes, common) = synthetic_forward(&model, &vocabulary, &store).await;
    eprintln!(
        "RESULT forward index {:.1} MiB for {rows} rows, {:.1} bytes per document, built by {:?}",
        forward_bytes as f64 / 1_048_576.0,
        forward_bytes as f64 / f64::from(rows),
        started.elapsed()
    );
    replay(Replay {
        rows,
        avg,
        sample,
        oracle,
        queries,
        tokens,
        terms: Arc::new(terms),
        objects,
        forward: Arc::new(forward),
        common,
        postings: Arc::new(move |word| model.postings(word)),
    })
    .await;
}

/// Distinct terms of a synthetic document beyond the query vocabulary, as a
/// share of its length: real passages have about 40 distinct terms in 53.
const FILLER_SHARE: f64 = 0.75;
const FILLER_IDS: u64 = 3_000_000;

/// Writes the forward index of the synthetic corpus. Every document holds the
/// query terms it contains, with their exact frequencies, plus filler terms
/// that no query mentions, so that its record is as long as a real one.
async fn synthetic_forward(
    model: &Arc<Model>,
    vocabulary: &[String],
    store: &ArchiveStore,
) -> (ForwardIndex, u64, Option<Arc<CommonTable>>) {
    const CHUNK: u32 = 1 << 18;
    let rows = model.rows;
    let lists: Vec<Vec<(u32, u32)>> = std::thread::scope(|scope| {
        let handles: Vec<_> = vocabulary
            .chunks(vocabulary.len().div_ceil(28).max(1))
            .map(|chunk| {
                let model = model.clone();
                scope.spawn(move || {
                    chunk
                        .iter()
                        .map(|word| {
                            model
                                .postings(word)
                                .into_iter()
                                .map(|(doc, tf, _)| (doc, tf))
                                .collect::<Vec<_>>()
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|handle| handle.join().unwrap())
            .collect()
    });
    let starts: Vec<u32> = (0..rows).step_by(CHUNK as usize).collect();
    let next = std::sync::atomic::AtomicUsize::new(0);
    let mut chunks: Vec<(usize, Vec<u8>, Vec<u32>)> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    let mut out = Vec::new();
                    loop {
                        let at = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let Some(&first) = starts.get(at) else { break };
                        let end = (first + CHUNK).min(rows);
                        let docs = (end - first) as usize;
                        // Query-term entries of the chunk, by document.
                        let mut counts = vec![0u32; docs + 1];
                        let slices: Vec<&[(u32, u32)]> = lists
                            .iter()
                            .map(|list| {
                                let low = list.partition_point(|p| p.0 < first);
                                let high = list.partition_point(|p| p.0 < end);
                                &list[low..high]
                            })
                            .collect();
                        for slice in &slices {
                            for &(doc, _) in *slice {
                                counts[(doc - first) as usize + 1] += 1;
                            }
                        }
                        for i in 0..docs {
                            counts[i + 1] += counts[i];
                        }
                        let mut fill = counts.clone();
                        let mut flat = vec![(0u32, 0u32); counts[docs] as usize];
                        for (id, slice) in slices.iter().enumerate() {
                            for &(doc, tf) in *slice {
                                let slot = &mut fill[(doc - first) as usize];
                                flat[*slot as usize] = (id as u32, tf);
                                *slot += 1;
                            }
                        }
                        let mut object = fixture::ObjectBuilder::default();
                        let mut record = Vec::new();
                        let mut entries: Vec<(u32, u32)> = Vec::new();
                        for doc in first..end {
                            let slot = (doc - first) as usize;
                            entries.clear();
                            entries.extend_from_slice(
                                &flat[counts[slot] as usize..counts[slot + 1] as usize],
                            );
                            let len = doc_len(doc);
                            let want = (f64::from(len) * FILLER_SHARE) as usize;
                            let base = vocabulary.len() as u64 + 1;
                            for j in 0..want.saturating_sub(entries.len()) {
                                let h = mix(u64::from(doc) << 12 | j as u64);
                                let id = (base + h % FILLER_IDS) as u32;
                                let tf = [1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 5]
                                    [(h >> 40) as usize & 15];
                                entries.push((id, tf));
                            }
                            entries.sort_unstable_by_key(|entry| entry.0);
                            entries.dedup_by_key(|entry| entry.0);
                            record.clear();
                            encode_record(len, &entries, &mut record);
                            object.push(&record);
                        }
                        let (bytes, offsets) = object.finish();
                        out.push((at, bytes, offsets));
                    }
                    out
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|handle| handle.join().unwrap())
            .collect()
    });
    chunks.sort_unstable_by_key(|chunk| chunk.0);
    let mut total = 0u64;
    let mut parts = Vec::new();
    for (at, bytes, offsets) in chunks {
        total += bytes.len() as u64;
        parts.push((bytes.len(), offsets));
        store
            .put(&object_key("synthetic", 0, at), bytes)
            .await
            .unwrap();
    }
    let terms = (vocabulary.len() as u64 + 1 + FILLER_IDS + 1) as u32;
    let (meta, table) = fixture::index(&parts, terms);
    store
        .put(&index_key("synthetic", 0), table.clone())
        .await
        .unwrap();
    // The densest query terms: their frequencies in every document.
    let dfs: Vec<u32> = lists.iter().map(|list| list.len() as u32).collect();
    let common = (std::env::var("LAYER_REPLAY_COMMON").map_or(true, |v| v != "0")).then(|| {
        let ids = common_plan(&dfs, rows);
        let mut builder = CommonBuilder::new(ids.clone(), rows);
        for (ordinal, &id) in ids.iter().enumerate() {
            for &(doc, tf) in &lists[id as usize] {
                builder.set(ordinal, doc, tf);
            }
        }
        let (meta, bytes) = builder.finish();
        eprintln!(
            "RESULT common table {} terms, {:.1} MiB resident, {} overflow entries",
            meta.ids.len(),
            bytes.len() as f64 / 1_048_576.0,
            meta.big
        );
        Arc::new(CommonTable::parse(&meta, rows, terms, bytes::Bytes::from(bytes)).unwrap())
    });
    (
        ForwardIndex::parse(&meta, rows, &table).unwrap(),
        total,
        common,
    )
}

struct Replay {
    rows: u32,
    avg: f64,
    sample: usize,
    oracle: usize,
    queries: Vec<String>,
    tokens: Vec<BTreeMap<String, u32>>,
    terms: Arc<HashMap<String, (String, Term)>>,
    objects: Arc<Bench>,
    forward: Arc<ForwardIndex>,
    /// The resident frequencies of the densest terms; LAYER_REPLAY_COMMON=0
    /// leaves them out.
    common: Option<Arc<CommonTable>>,
    /// Every posting of a term, for the brute-force oracle.
    postings: Arc<Oracle>,
}

type Oracle = dyn Fn(&str) -> Vec<Posting> + Send + Sync;

async fn replay(run: Replay) {
    let Replay {
        rows,
        avg,
        sample,
        oracle,
        queries,
        tokens,
        terms,
        objects,
        forward,
        common,
        postings: oracle_postings,
    } = run;
    let rss_before = (rss_mib("VmRSS:"), rss_mib("VmHWM:"));
    let k = 10;
    let (mut gets, mut bytes, mut waves) = (Vec::new(), Vec::new(), Vec::new());
    let stride = (queries.len() / oracle.max(1)).max(sample) / sample * sample;
    let mut checked = 0;
    let mut empty = 0;
    let replay = std::time::Instant::now();
    // LAYER_SYNTH_ONLY=3,17 replays just those queries (by line number).
    let only: Option<Vec<usize>> = std::env::var("LAYER_SYNTH_ONLY")
        .ok()
        .map(|list| list.split(',').filter_map(|n| n.parse().ok()).collect());
    let selected: Vec<usize> = (0..tokens.len())
        .filter(|n| n % sample == 0)
        .filter(|n| only.as_ref().is_none_or(|only| only.contains(n)))
        .collect();
    let outcomes: Vec<_> = stream::iter(selected)
        .map(|n| {
            let (postings, terms, objects) =
                (oracle_postings.clone(), terms.clone(), objects.clone());
            let (forward, common) = (forward.clone(), common.clone());
            let words = &tokens[n];
            let queries = &queries;
            async move {
                let view = Arc::new(objects.view());
                let store = ArchiveStore::new(view.clone(), "s3://local/synthetic");
                let input: Vec<_> = words
                    .keys()
                    .filter_map(|word| terms.get(word).cloned())
                    .collect();
                let started = std::time::Instant::now();
                let found = two_phase::search_forward(
                    &store,
                    input.clone(),
                    rows,
                    avg,
                    k,
                    false,
                    &two_phase::Full {
                        root: "synthetic",
                        field: 0,
                        index: &forward,
                        common,
                    },
                )
                .await
                .unwrap();
                let (hits, ranges, wave_count) = (found.hits, found.ranges, found.waves);
                let elapsed = started.elapsed().as_micros() as usize;
                let trace = std::mem::take(&mut *view.trace.lock().unwrap());
                assert_eq!(ranges, trace.len());
                if ranges > 64 {
                    eprintln!("OVER {ranges} GETs, query {n}: {:?}", queries[n]);
                }
                let mut exact = false;
                if oracle > 0 && n % stride == 0 {
                    let mut scores: HashMap<u32, f64> = HashMap::new();
                    for (_, term) in &input {
                        let idf = weight(rows, term.df);
                        for (doc, tf, len) in postings(&term.word) {
                            *scores.entry(doc).or_default() += score(tf, len, avg, idf);
                        }
                    }
                    let mut expected: Vec<_> = scores
                        .into_iter()
                        .filter(|&(_, s)| s > 0.0)
                        .map(|(doc, score)| Hit { doc, score })
                        .collect();
                    expected.sort_unstable_by(|a, b| b.cmp(a));
                    expected.truncate(k);
                    assert!(hits == expected, "query {n}: {:?}", queries[n]);
                    exact = true;
                }
                let first = input.len().min(trace.len());
                let wave1: usize = trace[..first].iter().sum();
                (
                    n,
                    hits.is_empty(),
                    trace.len(),
                    trace.iter().sum::<usize>(),
                    wave_count,
                    exact,
                    wave1,
                    elapsed,
                    {
                        let terms: Vec<_> = input
                            .iter()
                            .map(|(_, t)| {
                                format!(
                                    "{}:{}:{:.1}M",
                                    t.word,
                                    t.df,
                                    (t.end - t.start) as f64 / 1_048_576.0
                                )
                            })
                            .collect();
                        format!(
                            "{:?} waves={wave_count} gets={} terms={}",
                            queries[n],
                            trace.len(),
                            terms.join(" ")
                        )
                    },
                )
            }
        })
        .buffer_unordered(
            std::env::var("LAYER_REPLAY_CONCURRENCY")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(24),
        )
        .collect()
        .await;
    let analysed: Vec<usize> = outcomes.iter().map(|outcome| outcome.0).collect();
    let mut first_wave = Vec::new();
    let mut latency = Vec::new();
    let mut worst: Vec<(usize, String)> = Vec::new();
    let replayed = outcomes.len();
    for (n, was_empty, g, b, w, exact, wave1, elapsed, detail) in outcomes {
        if std::env::var_os("LAYER_REPLAY_DETAILS").is_some() {
            eprintln!(
                "QUERY {}",
                json!({
                    "index": n,
                    "query": queries[n],
                    "rows": rows,
                    "gets": g,
                    "bytes": b,
                    "waves": w,
                    "oracle_exact": exact,
                    "simulated_wall_us": elapsed,
                })
            );
        }
        latency.push(elapsed);
        worst.push((b, detail));
        first_wave.push(wave1);
        empty += usize::from(was_empty);
        gets.push(g);
        bytes.push(b);
        waves.push(w);
        checked += usize::from(exact);
    }
    worst.sort_unstable_by_key(|a| std::cmp::Reverse(a.0));
    for (b, detail) in worst
        .iter()
        .filter(|(_, detail)| {
            ["waves=5", "waves=6", "waves=7", "waves=8"]
                .iter()
                .any(|w| detail.contains(w))
        })
        .take(15)
    {
        eprintln!("MANYWAVES {:.1} MiB {detail}", *b as f64 / 1_048_576.0);
    }
    for (b, detail) in worst.iter().take(25) {
        eprintln!("TAIL {:.1} MiB {detail}", *b as f64 / 1_048_576.0);
    }
    let mean = bytes.iter().sum::<usize>() as f64 / bytes.len() as f64;
    let mib = |b: usize| b as f64 / 1_048_576.0;
    let (b50, b90, b99, bmax) = (
        percentile(&mut bytes.clone(), 50),
        percentile(&mut bytes.clone(), 90),
        percentile(&mut bytes.clone(), 99),
        percentile(&mut bytes.clone(), 100),
    );
    eprintln!(
        "RESULT rows={rows} queries={} oracle_exact={checked} empty={empty} replay={:?}",
        replayed,
        replay.elapsed()
    );
    eprintln!(
        "RESULT GETs/query mean={:.2} p50={} p90={} p99={} max={}",
        gets.iter().sum::<usize>() as f64 / gets.len() as f64,
        percentile(&mut gets.clone(), 50),
        percentile(&mut gets.clone(), 90),
        percentile(&mut gets.clone(), 99),
        percentile(&mut gets.clone(), 100)
    );
    eprintln!(
        "RESULT MiB/query mean={:.3} p50={:.3} p90={:.3} p99={:.3} max={:.3}",
        mean / 1_048_576.0,
        mib(b50),
        mib(b90),
        mib(b99),
        mib(bmax)
    );
    eprintln!(
        "RESULT first-wave MiB/query mean={:.3} p90={:.3}; later waves mean={:.3}",
        first_wave.iter().sum::<usize>() as f64 / first_wave.len() as f64 / 1_048_576.0,
        mib(percentile(&mut first_wave.clone(), 90)),
        (bytes.iter().sum::<usize>() - first_wave.iter().sum::<usize>()) as f64
            / bytes.len() as f64
            / 1_048_576.0
    );
    eprintln!(
        "RESULT RTT waves p50={} p90={} p99={} max={}",
        percentile(&mut waves.clone(), 50),
        percentile(&mut waves.clone(), 90),
        percentile(&mut waves.clone(), 99),
        percentile(&mut waves.clone(), 100)
    );
    eprintln!(
        "RESULT simulated S3 latency ms (20 ms + 100 MB/s per range, LAYER_REPLAY_CONCURRENCY-way) p50={:.1} p90={:.1} p99={:.1} max={:.1}",
        percentile(&mut latency.clone(), 50) as f64 / 1e3,
        percentile(&mut latency.clone(), 90) as f64 / 1e3,
        percentile(&mut latency.clone(), 99) as f64 / 1e3,
        percentile(&mut latency.clone(), 100) as f64 / 1e3
    );
    eprintln!(
        "RESULT RSS before replay VmRSS={} MiB (peak {} MiB); after 24-way concurrent replay VmHWM={} MiB VmRSS={} MiB (all include the in-memory synthetic corpus)",
        rss_before.0,
        rss_before.1,
        rss_mib("VmHWM:"),
        rss_mib("VmRSS:")
    );
    // LAYER_REPLAY_ALLOC=1: replay the queries one at a time, without
    // latency, and report the heap one query allocates at its peak: bodies
    // fetched, postings decoded and candidate state, whatever the corpus holds.
    if std::env::var_os("LAYER_REPLAY_ALLOC").is_some() {
        let quiet = Bench {
            objects: objects.objects.clone(),
            ..Bench::default()
        };
        let mut peaks: Vec<(usize, usize, u64, usize)> = Vec::new();
        for &n in &analysed {
            let view = Arc::new(quiet.view());
            let store = ArchiveStore::new(view, "s3://local/synthetic");
            let input: Vec<_> = tokens[n]
                .keys()
                .filter_map(|word| terms.get(word).cloned())
                .collect();
            let base = counting::CURRENT.load(std::sync::atomic::Ordering::Relaxed);
            counting::PEAK.store(base, std::sync::atomic::Ordering::Relaxed);
            let found = two_phase::search_forward(
                &store,
                input,
                rows,
                avg,
                k,
                false,
                &two_phase::Full {
                    root: "synthetic",
                    field: 0,
                    index: &forward,
                    common: common.clone(),
                },
            )
            .await
            .unwrap();
            let peak = counting::PEAK
                .load(std::sync::atomic::Ordering::Relaxed)
                .saturating_sub(base);
            peaks.push((peak, n, found.bytes, found.ranges));
        }
        let mut sorted: Vec<usize> = peaks.iter().map(|p| p.0).collect();
        sorted.sort_unstable();
        let at = |p: usize| sorted[(p * sorted.len()).div_ceil(100) - 1] as f64 / 1_048_576.0;
        let worst = peaks.iter().max_by_key(|p| p.0).unwrap();
        eprintln!(
            "RESULT per-query peak heap MiB (sequential, {} queries) p50={:.2} p90={:.2} p99={:.2} max={:.2} (query {}: {:.2} MiB read in {} requests)",
            peaks.len(),
            at(50),
            at(90),
            at(99),
            at(100),
            worst.1,
            worst.2 as f64 / 1_048_576.0,
            worst.3
        );
    }
    // LAYER_REPLAY_BOUND=<stride> analyses every stride-th query.
    if let Some(stride) = std::env::var("LAYER_REPLAY_BOUND")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
    {
        let mut analysed = analysed;
        analysed.sort_unstable();
        for &n in analysed.iter().filter(|n| *n % stride.max(1) == 0) {
            certificate_bound(
                n,
                &queries[n],
                &tokens[n],
                &terms,
                oracle_postings.as_ref(),
                rows,
                avg,
                k,
            );
        }
    }
}

/// Replays the real MS MARCO passages and queries: the exact posting lists
/// and forward index the compactor would produce (every term of every passage
/// is in the forward index), then every LAYER_REAL_SAMPLE-th query.
///
/// LAYER_MSMARCO_DOCUMENTS=<jsonl of passages> LAYER_MSMARCO_QUERIES=<jsonl>
/// LAYER_REAL_SAMPLE=7 LAYER_REAL_ORACLE=150 LAYER_REAL_ROWS=1000000
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "set LAYER_MSMARCO_DOCUMENTS and LAYER_MSMARCO_QUERIES to local JSONL string files"]
async fn real_msmarco_cold_bm25_replay() {
    let env = |name: &str, default: usize| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    };
    let max_rows = env("LAYER_REAL_ROWS", 1_000_000);
    let sample = env("LAYER_REAL_SAMPLE", 7).max(1);
    let oracle = env("LAYER_REAL_ORACLE", 150);
    let read = |var: &str| -> Vec<String> {
        let path = std::env::var_os(var).expect("set the benchmark input file");
        BufReader::new(std::fs::File::open(path).unwrap())
            .lines()
            .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
            .collect()
    };
    let queries = read("LAYER_MSMARCO_QUERIES");
    let tokens: Vec<_> = queries
        .iter()
        .map(|query| frequencies(query).unwrap().0)
        .collect();
    let mut lists: BTreeMap<String, Vec<Posting>> = tokens
        .iter()
        .flat_map(|terms| terms.keys())
        .map(|word| (word.clone(), Vec::new()))
        .collect();
    let objects = Arc::new(Bench {
        simulate: std::env::var("LAYER_REPLAY_SIMULATE").map_or(true, |v| v != "0"),
        ..Bench::default()
    });
    let store = ArchiveStore::new(objects.clone(), "s3://local/synthetic");
    let started = std::time::Instant::now();
    let mut rows = 0u32;
    let mut length = 0u64;
    let mut writer = ForwardWriter::new();
    for text in read("LAYER_MSMARCO_DOCUMENTS").into_iter().take(max_rows) {
        let (words, len) = frequencies(&text).unwrap();
        writer
            .add(&store, "synthetic", 0, &words, len)
            .await
            .unwrap();
        for (word, tf) in words {
            if let Some(postings) = lists.get_mut(&word) {
                postings.push((rows, tf, len));
            }
        }
        rows += 1;
        length += u64::from(len);
    }
    let avg = length as f64 / f64::from(rows);
    let meta = writer
        .finish(&store, "synthetic", 0)
        .await
        .unwrap()
        .unwrap();
    let table = store
        .get(&index_key("synthetic", 0))
        .await
        .unwrap()
        .unwrap();
    let forward = ForwardIndex::parse(&meta, rows, &table).unwrap();
    eprintln!(
        "analyzed {rows} real passages, average length {avg:.2}, {} query terms in {:?}",
        lists.len(),
        started.elapsed()
    );
    eprintln!(
        "RESULT forward index {:.1} MiB for {rows} rows, {:.1} bytes per document, {} distinct terms, {} objects",
        meta.bytes as f64 / 1_048_576.0,
        meta.bytes as f64 / f64::from(rows),
        meta.terms,
        meta.objects.len()
    );
    let mut terms = HashMap::new();
    let (mut total_bytes, mut indexed) = (0usize, 0);
    for (word, postings) in lists.iter().filter(|(_, postings)| !postings.is_empty()) {
        let (bytes, mut term) = test_term_object_dense(word, postings.iter().copied(), avg, None);
        term.fwd = writer.id(word).unwrap();
        total_bytes += bytes.len();
        indexed += usize::from(term.skip_bytes > 0);
        let key = format!("synthetic/postings/{word}");
        store.put(&key, bytes).await.unwrap();
        terms.insert(word.clone(), (key, term));
    }
    eprintln!(
        "RESULT sidecar {} terms ({indexed} with skip index), posting bytes {:.1} MiB",
        terms.len(),
        total_bytes as f64 / 1_048_576.0
    );
    // The table of the densest terms, from the lists of the query terms.
    let common = (std::env::var("LAYER_REPLAY_COMMON").map_or(true, |v| v != "0")).then(|| {
        let by_id: HashMap<u32, &String> = lists
            .keys()
            .filter_map(|word| writer.id(word).map(|id| (id, word)))
            .collect();
        let ids: Vec<u32> = common_plan(writer.dfs(), rows)
            .into_iter()
            .filter(|id| by_id.contains_key(id))
            .collect();
        let mut builder = CommonBuilder::new(ids.clone(), rows);
        for (ordinal, id) in ids.iter().enumerate() {
            for &(doc, tf, _) in &lists[by_id[id]] {
                builder.set(ordinal, doc, tf);
            }
        }
        let (meta, bytes) = builder.finish();
        eprintln!(
            "RESULT common table {} terms, {:.1} MiB resident, {} overflow entries",
            meta.ids.len(),
            bytes.len() as f64 / 1_048_576.0,
            meta.big
        );
        Arc::new(
            CommonTable::parse(
                &meta,
                rows,
                meta.ids.len() as u32 + u32::MAX / 2,
                bytes::Bytes::from(bytes),
            )
            .unwrap(),
        )
    });
    let lists = Arc::new(lists);
    replay(Replay {
        rows,
        avg,
        sample,
        oracle,
        queries,
        tokens,
        terms: Arc::new(terms),
        objects,
        forward: Arc::new(forward),
        common,
        postings: Arc::new(move |word| lists[word].clone()),
    })
    .await;
}

/// Builds the BM25 sidecar of the real MS MARCO passages through the same
/// builder the compactor uses, and reports its measured size, wall time and
/// peak memory. Every term of the corpus is indexed here, not only the query
/// terms.
///
/// LAYER_MSMARCO_DOCUMENTS=<jsonl of passages> LAYER_REAL_ROWS=1000000
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "set LAYER_MSMARCO_DOCUMENTS to a local JSONL string file"]
async fn real_msmarco_sidecar_build() {
    let max_rows: usize = std::env::var("LAYER_REAL_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000);
    let path = std::env::var_os("LAYER_MSMARCO_DOCUMENTS").expect("set the passages file");
    let schema = crate::schema::NamespaceSchema::from_wire(
        &json!({"text": {"type": "string", "full_text_search": true}}),
        None,
    )
    .unwrap();
    let objects = Arc::new(Bench::default());
    let store = ArchiveStore::new(objects.clone(), "s3://local/sidecar");
    // The compactor's default spill budget.
    let mut builder = crate::bm25_sidecar::Builder::new(&schema, 32 * 1024 * 1024)
        .unwrap()
        .unwrap();
    let before = rss_mib("VmRSS:");
    let started = std::time::Instant::now();
    for (n, line) in BufReader::new(std::fs::File::open(path).unwrap())
        .lines()
        .take(max_rows)
        .enumerate()
    {
        let text: String = serde_json::from_str(&line.unwrap()).unwrap();
        let row = json!({"id": n.to_string(), "text": text});
        builder
            .add(&store, "sidecar", &n.to_string(), row.as_object().unwrap())
            .await
            .unwrap();
    }
    let added = started.elapsed();
    builder.finish(&store, "sidecar").await.unwrap();
    let total = started.elapsed();
    let (mut postings, mut forward, mut common, mut other) = (0usize, 0usize, 0usize, 0usize);
    for (key, bytes) in objects.objects.lock().unwrap().iter() {
        if key.contains("/postings/") {
            postings += bytes.len();
        } else if key.contains("/fwd/") {
            forward += bytes.len();
        } else if key.contains("/common/") {
            common += bytes.len();
        } else {
            other += bytes.len();
        }
    }
    let mib = |bytes: usize| bytes as f64 / 1_048_576.0;
    let stored = postings + forward + common + other;
    eprintln!(
        "RESULT sidecar build rows={max_rows}: postings {:.1} MiB, forward index {:.1} MiB, resident common-term table {:.1} MiB, other (ids, dictionary) {:.1} MiB, total {:.1} MiB",
        mib(postings),
        mib(forward),
        mib(common),
        mib(other),
        mib(stored)
    );
    eprintln!(
        "RESULT sidecar build time: add {added:?}, finish {:?}, total {total:?}; RSS before {before} MiB, peak VmHWM {} MiB, of which the in-memory object store holds {:.0} MiB",
        total - added,
        rss_mib("VmHWM:"),
        mib(stored)
    );
}

/// What any plan that reads the cheap terms whole and leaves the rest to the
/// forward index must verify: for each read limit, the number of documents
/// whose upper bound still reaches the true k-th score, with perfect
/// knowledge of the threshold. A lower bound on that family of plans, reported
/// as `BOUND` lines for analysis.
#[allow(clippy::too_many_arguments)]
fn certificate_bound(
    n: usize,
    query: &str,
    words: &BTreeMap<String, u32>,
    terms: &HashMap<String, (String, Term)>,
    postings: &Oracle,
    rows: u32,
    avg: f64,
    k: usize,
) {
    let lists: Vec<(&Term, Vec<Posting>)> = words
        .keys()
        .filter_map(|word| terms.get(word).map(|(_, term)| (term, postings(word))))
        .collect();
    let mut exact = vec![0f64; rows as usize];
    for (term, list) in &lists {
        let idf = weight(rows, term.df);
        for &(doc, tf, len) in list {
            exact[doc as usize] += score(tf, len, avg, idf);
        }
    }
    let mut ranked: Vec<f64> = exact.into_iter().filter(|&s| s > 0.0).collect();
    ranked.sort_unstable_by(|a, b| b.total_cmp(a));
    let theta = ranked.get(k - 1).copied().unwrap_or(0.0);
    drop(ranked);
    // LAYER_BOUND_FREE=<n>: the n densest terms of the corpus cost nothing,
    // as if a resident table gave their exact frequencies.
    let free_terms: usize = std::env::var("LAYER_BOUND_FREE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut densest: Vec<u32> = terms.values().map(|(_, term)| term.df).collect();
    densest.sort_unstable_by(|a, b| b.cmp(a));
    let free_df = if free_terms == 0 {
        u32::MAX
    } else {
        densest.get(free_terms - 1).copied().unwrap_or(0)
    };
    let bytes_of = |term: &Term| {
        if term.df >= free_df {
            0
        } else {
            term.end - term.start + u64::from(term.skip_bytes)
        }
    };
    let mut partial = vec![0f64; rows as usize];
    let mut lengths = vec![0u16; rows as usize];
    let mut out = Vec::new();
    for limit in [
        0u64,
        16 << 10,
        64 << 10,
        256 << 10,
        1 << 20,
        4 << 20,
        u64::MAX,
    ] {
        let known: Vec<usize> = (0..lists.len())
            .filter(|&i| bytes_of(lists[i].0) <= limit)
            .collect();
        let unknown: Vec<usize> = (0..lists.len()).filter(|i| !known.contains(i)).collect();
        let bound = |i: usize, len: u16| {
            let term = lists[i].0;
            let idf = weight(rows, term.df);
            let cap = term.max_impact.map_or(f64::MAX, |impact| impact * idf);
            score(term.max_tf.min(u32::from(len)), len, avg, idf).min(cap)
        };
        let unseen: f64 = unknown
            .iter()
            .map(|&i| {
                let term = lists[i].0;
                term.max_impact
                    .map_or(0.0, |impact| impact * weight(rows, term.df))
            })
            .sum();
        let mut touched: Vec<u32> = Vec::new();
        for &i in &known {
            let idf = weight(rows, lists[i].0.df);
            for &(doc, tf, len) in &lists[i].1 {
                if partial[doc as usize] == 0.0 {
                    touched.push(doc);
                }
                partial[doc as usize] += score(tf, len, avg, idf);
                lengths[doc as usize] = len;
            }
        }
        let verify = if unknown.is_empty() {
            0
        } else {
            touched
                .iter()
                .filter(|&&doc| {
                    let len = lengths[doc as usize];
                    let slack: f64 = unknown.iter().map(|&i| bound(i, len)).sum();
                    partial[doc as usize] + slack >= theta
                })
                .count()
        };
        for &doc in &touched {
            partial[doc as usize] = 0.0;
        }
        let read: u64 = known.iter().map(|&i| bytes_of(lists[i].0)).sum();
        out.push(json!({
            "limit": limit.min(1 << 40),
            "read_terms": known.iter().filter(|&&i| lists[i].0.df < free_df).count(),
            "read_bytes": read,
            "unseen_ok": unknown.is_empty() || unseen < theta,
            "verify": verify,
        }));
    }
    eprintln!(
        "BOUND {}",
        json!({"index": n, "query": query, "terms": lists.len(), "theta": theta, "plans": out})
    );
}
