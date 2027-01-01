//! Opt-in, network-free posting trace over cached text and real MS MARCO queries.
use super::*;
use crate::bm25_sidecar::{encode_block, test_term_object};
use std::io::{BufRead, BufReader};
use std::time::{Duration, Instant};

const PRECHECKS: [&str; 5] = [
    "what is produced by muscle",
    "who recorded be my baby",
    "who said no one can make you feel inferior",
    "what is ptf",
    "At about what age do adults normally begin to lose bone mass?",
];

fn lines(var: &str) -> impl Iterator<Item = String> {
    let path = std::env::var_os(var).expect("set the benchmark input file");
    BufReader::new(std::fs::File::open(path).unwrap())
        .lines()
        .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
}

type Posting = (u32, u32, u16);

#[derive(Default)]
struct Measurements {
    gets: Vec<usize>,
    bytes: Vec<usize>,
    latency_us: Vec<usize>,
    max_waves: usize,
}

impl Measurements {
    fn record(&mut self, waves: &[&[usize]]) {
        self.max_waves = self
            .max_waves
            .max(waves.iter().filter(|wave| !wave.is_empty()).count());
        self.gets.push(waves.iter().map(|wave| wave.len()).sum());
        self.bytes
            .push(waves.iter().flat_map(|wave| wave.iter()).sum());
        // Independent connections within a wave, each at decimal 100 MB/s.
        self.latency_us.push(
            waves
                .iter()
                .filter_map(|wave| wave.iter().max())
                .map(|&largest| 20_000 + largest.div_ceil(100))
                .sum(),
        );
    }

    fn print(mut self, label: &str) {
        for (unit, samples) in [
            ("GETs", &mut self.gets),
            ("bytes", &mut self.bytes),
            ("simulated_us", &mut self.latency_us),
        ] {
            samples.sort_unstable();
            let percentiles =
                [50, 90, 99, 100].map(|p| samples[(p * samples.len()).div_ceil(100) - 1]);
            eprintln!("{label} {unit} p50/p90/p99/max {percentiles:?}");
        }
        eprintln!("{label} max_waves {}", self.max_waves);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
#[ignore = "set LAYER_MSMARCO_DOCUMENTS and LAYER_MSMARCO_QUERIES to local JSONL string files"]
async fn msmarco_uncached_posting_trace() {
    let queries: Vec<_> = lines("LAYER_MSMARCO_QUERIES").take(200).collect();
    assert_eq!(queries.len(), 200);
    let prechecks =
        PRECHECKS.map(|query| queries.iter().position(|sample| sample == query).unwrap());
    let tokens: Vec<_> = queries
        .iter()
        .map(|query| frequencies(query).unwrap().0)
        .collect();
    let mut docs: BTreeMap<_, Vec<Posting>> = tokens
        .iter()
        .flat_map(|terms| terms.keys())
        .map(|word| (word.clone(), Vec::new()))
        .collect();
    let mut rows = 0;
    let mut length = 0u64;
    for text in lines("LAYER_MSMARCO_DOCUMENTS").take(1_000_000) {
        let (words, len) = frequencies(&text).unwrap();
        for (word, tf) in words {
            if let Some(postings) = docs.get_mut(&word) {
                postings.push((rows, tf, len));
            }
        }
        rows += 1;
        length += u64::from(len);
    }
    assert_eq!(rows, 1_000_000);
    let avg = length as f64 / f64::from(rows);
    eprintln!(
        "Analyzed {rows} real documents, average length {avg}, {} query terms",
        docs.len()
    );
    for copies in [1, 10] {
        if copies == 10 && std::env::var_os("LAYER_MSMARCO_PROJECT_10M").is_none() {
            break;
        }
        let objects = Arc::new(Store::default());
        let store = ArchiveStore::new(objects.clone(), "s3://local/msmarco");
        let mut terms = BTreeMap::new();
        for (word, postings) in docs.iter().filter(|(_, postings)| !postings.is_empty()) {
            let repeat = || {
                (0..copies).flat_map(|copy| {
                    postings
                        .iter()
                        .map(move |&(doc, tf, len)| (doc + copy * rows, tf, len))
                })
            };
            let (index, term) = test_term_object(word, repeat(), avg);
            let key = format!("fixture/postings/{word}");
            store.put(&key, index).await.unwrap();
            let mut old = Vec::new();
            let mut block = Vec::with_capacity(BLOCK_DOCS);
            for posting in repeat() {
                block.push(posting);
                if block.len() == BLOCK_DOCS {
                    encode_block(&mut block, &mut old);
                }
            }
            if !block.is_empty() {
                encode_block(&mut block, &mut old);
            }
            terms.insert(word, (key, term, old.len()));
        }
        let mut measured = Measurements::default();
        let mut baseline = Measurements::default();
        let mut expected_prechecks = BTreeMap::new();
        for (iteration, words) in tokens.iter().enumerate() {
            let matched: Vec<_> = words.keys().filter_map(|word| terms.get(word)).collect();
            let input: Vec<_> = matched
                .iter()
                .map(|(key, term, _)| (key.clone(), term.clone()))
                .collect();
            let first = input.len();
            *objects.trace.lock().unwrap() = Some(Vec::new());
            let (hits, _, gets) = two_phase::search(&store, input, rows * copies, avg, 10, false)
                .await
                .unwrap();
            let trace = objects.trace.lock().unwrap().take().unwrap();
            assert_eq!(gets, trace.len());
            assert!(gets <= 64);
            let (wave1, wave2) = trace.split_at(first);
            if copies == 1 {
                let lists: Vec<_> = matched
                    .iter()
                    .map(|(_, term, _)| docs[&term.word].as_slice())
                    .collect();
                let expected = brute_postings(rows, avg, &lists);
                assert!(
                    hits == expected[..10.min(expected.len())],
                    "{:?}",
                    queries[iteration]
                );
            }
            if prechecks.contains(&iteration) {
                expected_prechecks.insert(iteration, (hits, wave2.len()));
            }
            let wave11: Vec<_> = matched.iter().map(|(_, _, bytes)| *bytes).collect();
            measured.record(&[wave1, wave2]);
            baseline.record(&[&wave11]);
            if iteration < 5 || (iteration + 1) % 50 == 0 {
                eprintln!(
                    "{} rows query {}: {} + {} GETs, {} bytes",
                    rows * copies,
                    iteration + 1,
                    wave1.len(),
                    wave2.len(),
                    trace.iter().sum::<usize>()
                );
            }
        }
        let gate = Arc::new(tokio::sync::Barrier::new(prechecks.len()));
        let concurrent = prechecks.map(|index| {
            let input: Vec<_> = tokens[index]
                .keys()
                .filter_map(|word| {
                    terms
                        .get(word)
                        .map(|(key, term, _)| (key.clone(), term.clone()))
                })
                .collect();
            assert!(input.len() >= 2);
            let (expected, second_ranges) = &expected_prechecks[&index];
            let first_ranges = input.len();
            let isolated = Arc::new(Store {
                mock: objects.mock.clone(),
                trace: std::sync::Mutex::new(Some(Vec::new())),
                query_gates: Some(WaveGates {
                    concurrent_queries: gate.clone(),
                    first_ranges,
                    first: tokio::sync::Barrier::new(first_ranges),
                    // Verification may take a second and third wave, so only the
                    // first wave is held back until its ranges overlap.
                    second: None,
                }),
                ..Store::default()
            });
            async move {
                let store = ArchiveStore::new(isolated.clone(), "s3://local/msmarco");
                let first = input.len();
                let (hits, _, gets) =
                    two_phase::search(&store, input, rows * copies, avg, 10, false)
                        .await
                        .unwrap();
                assert!(&hits == expected);
                let trace = isolated.trace.lock().unwrap().take().unwrap();
                assert_eq!(gets, trace.len());
                assert!(gets <= 64);
                let (wave1, wave2) = trace.split_at(first);
                assert_eq!(wave2.len(), *second_ranges);
                let mut concurrent = Measurements::default();
                concurrent.record(&[wave1, wave2]);
                assert!(concurrent.max_waves <= 3);
                assert!(concurrent.latency_us[0] < 306_000);
                concurrent.latency_us[0]
            }
        });
        let started = Instant::now();
        let latencies = tokio::time::timeout(
            Duration::from_secs(30),
            futures::future::join_all(concurrent),
        )
        .await
        .expect("concurrent prechecks stalled while fetching or advancing posting cursors");
        eprintln!(
            "{} rows 5 concurrent prechecks completed in {:?}, simulated us {latencies:?}",
            rows * copies,
            started.elapsed()
        );
        measured.print(&format!("v4 {} rows", rows * copies));
        baseline.print(&format!("Wave 11 {} rows", rows * copies));
        if copies == 1 {
            eprintln!("Exact top-10 parity, 200/200 queries, disable_cache=true");
        }
    }
}
